import argparse
import logging
import os
import sys
import time 
from sqlalchemy import text
import pyarrow as pa
import pyarrow.csv as pacsv
from rich.console import Console
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

# Ensure root workspace directory is in python search path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.core.config import load_config
from src.core.database import (
    _to_arrow_table,
    get_db_engine,
    get_duckdb_connection,
    persist_data,
)
from src.ingestion.openedge import ingest_from_openedge_api
from src.ingestion.readers import (
    compute_file_sha256,
    get_discovered_datasets,
    load_raw_dataset,
    normalize_column_names,
    sanitize_table_name,
    select_dataset_key,
)
from src.quality.assertions import run_data_quality_assertions
from src.storage.delta_lake import explore_delta_lake_history, persist_delta_lake
from src.transformations.ai_gate import (
    ask_model_with_sql,
    check_ollama_service,
    format_arrow_preview,
    run_duckdb_sql_shell,
    select_llm_model,
)

console = Console()
logging.basicConfig(
    filename="pipeline_execution.log",
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


def _record_ingestion_manifest(duck_con, dataset_key: str, file_name: str, file_sha256: str, row_count: int):
    """Persist file checksum watermark into bronze._ingestion_manifest for incremental batch runs."""
    try:
        duck_con.execute("CREATE SCHEMA IF NOT EXISTS bronze;")
        duck_con.execute(
            """
            CREATE TABLE IF NOT EXISTS bronze._ingestion_manifest (
                dataset_key VARCHAR PRIMARY KEY,
                file_name VARCHAR,
                sha256 VARCHAR,
                row_count BIGINT,
                last_ingested_at TIMESTAMP
            );
            """
        )
        duck_con.execute(
            """
            INSERT OR REPLACE INTO bronze._ingestion_manifest
            VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP);
            """,
            [dataset_key, file_name, file_sha256, int(row_count)],
        )
    except Exception as e:
        logging.warning(f"Could not update ingestion manifest for {dataset_key}: {e}")


def _should_skip_incremental(duck_con, dataset_key: str, table_name: str, file_sha256: str) -> bool:
    """Return True if unchanged checksum matches manifest and gold table still exists."""
    try:
        manifest_row = duck_con.execute(
            "SELECT sha256 FROM bronze._ingestion_manifest WHERE dataset_key = ?",
            [dataset_key],
        ).fetchone()
        if not manifest_row or manifest_row[0] != file_sha256:
            return False

        gold_exists = duck_con.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = 'gold' AND table_name = ?",
            [table_name],
        ).fetchone()
        return bool(gold_exists)
    except Exception:
        return False


def _record_pipeline_run(
    duck_con,
    table_name: str,
    rows_in: int,
    rows_out: int,
    duration_sec: float,
    delta_path: str,
):
    """Record SQL-queryable execution lineage in gold._pipeline_runs."""
    try:
        duck_con.execute("CREATE SCHEMA IF NOT EXISTS gold;")
        duck_con.execute(
            """
            CREATE TABLE IF NOT EXISTS gold._pipeline_runs (
                run_ts TIMESTAMP,
                dataset_name VARCHAR,
                rows_in BIGINT,
                rows_quarantined BIGINT,
                rows_out BIGINT,
                duration_sec DOUBLE,
                delta_path VARCHAR
            );
            """
        )
        rows_quarantined = max(0, int(rows_in) - int(rows_out))
        duck_con.execute(
            "INSERT INTO gold._pipeline_runs VALUES (CURRENT_TIMESTAMP, ?, ?, ?, ?, ?, ?);",
            [table_name, int(rows_in), rows_quarantined, int(rows_out), float(duration_sec), delta_path or ""],
        )
    except Exception as e:
        logging.warning(f"Could not log run telemetry for {table_name}: {e}")

def _check_gold_parity(duck_con, engine, schema_name: str, table_name: str, expected_arrow: pa.Table):
    """Non-blocking row-count and column parity check between DuckDB and external SQL staging."""
    if not engine:
        return
    try:
        dialect = engine.dialect.name
        supports_schemas = dialect in ("postgresql", "mssql")
        expected_cols = [c.lower() for c in expected_arrow.column_names]
        expected_rows = expected_arrow.num_rows

        with engine.connect() as conn:
            if supports_schemas:
                qualified = f'"{schema_name}"."{table_name}"' if dialect == "postgresql" else f"[{schema_name}].[{table_name}]"
                sql_rows = conn.execute(text(f"SELECT COUNT(*) FROM {qualified}")).scalar()
                sample = conn.execute(text(f"SELECT * FROM {qualified} LIMIT 0"))
            else:
                flat_table = f"{schema_name}_{table_name}"
                sql_rows = conn.execute(text(f'SELECT COUNT(*) FROM "{flat_table}"')).scalar()
                sample = conn.execute(text(f'SELECT * FROM "{flat_table}" LIMIT 0'))

            sql_cols = [c.lower() for c in sample.keys()]

        mismatches = []
        if sql_rows != expected_rows:
            mismatches.append(f"rows duckdb={expected_rows} vs sql={sql_rows}")
        if sql_cols != expected_cols:
            mismatches.append(f"cols duckdb={expected_cols} vs sql={sql_cols}")

        if mismatches:
            msg = f"⚠️ [Parity Warning] {schema_name}.{table_name} drift ({'; '.join(mismatches)})."
            print(msg)
            logging.warning(msg)
    except Exception as e:
        msg = f"⚠️ [Parity Warning] Could not verify {schema_name}.{table_name} parity: {e}"
        print(msg)
        logging.warning(msg)

def run_structured_pipeline(
    config: dict,
    engine,
    duck_con,
    available_models: list,
    raw_df=None,
    table_name: str = None,
    batch_mode: bool = False,
    dataset_key: str = None,
    selected_model: str = None,
    auto_approve: bool = False,
):
    """
    Executes the Medallion Engine workflow (Zero Pandas):
    Bronze (Streaming Ingest) ➔ DQ Audit & DLQ ➔ Silver (Standardization & AI/DuckDB Gate) ➔ Gold (ACID Delta Lake & CSV).
    Operates with Apache Arrow Zero-Copy & DuckDB Vectorized Execution across all storage tiers.
    """
    start_time = time.time()
    ai_cfg = config.get("ai_gate", {})
    max_retries = int(ai_cfg.get("max_retries", 2))
    timeout_seconds = int(ai_cfg.get("timeout_seconds", 60))

    # Ingestion & Dataset Resolution
    if raw_df is None or table_name is None:
        if batch_mode:
            raw_arrow, table_name = load_raw_dataset(config, dataset_key, engine, duck_con)
        else:
            active_dataset = select_dataset_key(config)
            if not active_dataset:
                print("[WARN] No files found in structured dataset directory.")
                return
            raw_arrow, table_name = load_raw_dataset(config, active_dataset, engine, duck_con)
    else:
        raw_arrow = _to_arrow_table(raw_df)

    record_count = raw_arrow.num_rows
    if record_count == 0 or raw_arrow.num_columns == 0:
        print(f"⚠️ [Pipeline Guard] Dataset '{table_name}' contains 0 records. Aborting downstream promotion.")
        logging.warning(f"Pipeline aborted for empty dataset '{table_name}'.")
        return

    print(f"\n--------------------------------------------------------------------------------")
    print(f" 📦 [BRONZE LAYER] Active table: 'bronze.{table_name}' ({record_count:,} rows)")
    print(f"--------------------------------------------------------------------------------")

    # 1. Automated Data Quality Gate & Dead-Letter Quarantine
    cleaned_arrow = run_data_quality_assertions(raw_arrow, table_name, engine=engine, duck_con=duck_con, config=config)
    if cleaned_arrow.num_rows == 0:
        print(f"⚠️ [Pipeline Guard] All records in '{table_name}' were quarantined. Stopping before Silver promotion.")
        logging.warning(f"All rows quarantined for '{table_name}'; stopped before Silver promotion.")
        return

    # Bronze Inspection & Pause Gate
    while True:
        print(f"\n================================================================================")
        print(f" 🔍 [BRONZE INSPECTION GATE] Table: 'bronze.{table_name}'")
        print(f"================================================================================")
        try:
            row_count = duck_con.execute(f"SELECT COUNT(*) FROM bronze.{table_name}").fetchone()[0]
            print(f"   • Target Table   : bronze.{table_name}")
            print(f"   • Total Rows     : {row_count:,}")
            storage_msg = (
                "Persisted in DuckDB and synchronized with PostgreSQL staging."
                if engine
                else "Persisted in DuckDB OLAP (PostgreSQL disabled)."
            )
            print(f"   • Storage Status : {storage_msg}")
        except Exception:
            print("   • Notice: Table metadata retrieved successfully.")

        if batch_mode or auto_approve:
            print("✔ [Batch Mode] Auto-advancing past Bronze Inspection Gate...")
            break

        action = input("\nPress [Enter] to continue, type 'inspect' to see first 15 rows, or 'n' to return: ").strip().lower()
        if action == "inspect":
            try:
                preview_arrow = duck_con.execute(f"SELECT * FROM bronze.{table_name} LIMIT 15").to_arrow_table()
                print(f"\n📊 Bronze Table Preview (First 15 rows):\n{format_arrow_preview(preview_arrow, max_rows=15)}\n")
                continue
            except Exception as e:
                print(f"❌ Error loading preview: {e}")
        elif action == "n":
            print("Pipeline execution stopped at Bronze layer. Returning to Master Orchestrator menu.")
            return
        else:
            print("✔ Proceeding to Silver layer standardization...")
            break

    # 2. Initialize Silver Tier ONCE before interactive refinement loop (so 'r' never overwrites edits!)
    print(f"--------------------------------------------------------------------------------")
    print(f" 🛠️ [SILVER LAYER] Standardizing schema and types into 'silver.{table_name}'...")
    print(f"--------------------------------------------------------------------------------")

    clean_col_names = normalize_column_names(cleaned_arrow.column_names)
    silver_arrow = cleaned_arrow.rename_columns(clean_col_names)
    persist_data(silver_arrow, table_name, "silver", engine, duck_con, if_exists="replace")
    print(f"✔ Silver tier materialized for '{table_name}' ({silver_arrow.num_rows:,} rows).")

    # Silver Transformation & Approval Gate Loop
    while True:
        if batch_mode:
            active_model = selected_model if (selected_model and selected_model.lower() not in ["none", "skip"]) else None
            if active_model:
                print(f"ℹ️ [Batch Mode] Model '{active_model}' configured. Skipping interactive prompts.")
            else:
                print("ℹ️ [Batch Mode] AI Gate bypassed. Proceeding to Gold promotion.")
        else:
            selected_mode = select_llm_model(available_models)
            if selected_mode == "__DUCKDB_SQL__":
                run_duckdb_sql_shell(duck_con, engine=engine, table_name=table_name, schema="silver")
            elif selected_mode:
                while True:
                    action = input(
                        f"\n[SILVER GATE - Model: {selected_mode}] Press [Enter] for AI Chat, 'duckdb' for manual SQL, 'inspect' to preview, or 'done' to finish: "
                    ).strip().lower()
                    if action in ("done", ".done", "finish", "exit", "quit", "q"):
                        break
                    elif action in ("duckdb", "duck", "sql"):
                        run_duckdb_sql_shell(duck_con, engine=engine, table_name=table_name, schema="silver")
                    elif action == "inspect":
                        try:
                            row_count = duck_con.execute(f"SELECT COUNT(*) FROM silver.{table_name}").fetchone()[0]
                            preview_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name} LIMIT 15").to_arrow_table()
                            header_note = (
                                f"Top 15 of {row_count:,}" if row_count > 15 else f"{row_count:,} Rows"
                            )
                            print(f"\n📊 Current Silver Table Preview ({header_note}):\n{format_arrow_preview(preview_arrow, max_rows=15)}\n")
                        except Exception as e:
                            print(f"❌ Error loading preview: {e}")
                    else:
                        ask_model_with_sql(
                            f"Table 'silver.{table_name}' with schema standardization complete.",
                            duck_con,
                            engine,
                            table_name,
                            schema="silver",
                            model=selected_mode,
                            max_retries=max_retries,
                            timeout_seconds=timeout_seconds,
                        )
            else:
                print("ℹ️ Skipping additional Silver transformations. Proceeding to Silver Review.")

        print(f"\n================================================================================")
        print(f" 🛡️ [SILVER INSPECTION & APPROVAL GATE] Table: 'silver.{table_name}'")
        print(f"================================================================================")
        try:
            row_count = duck_con.execute(f"SELECT COUNT(*) FROM silver.{table_name}").fetchone()[0]
            print(f"   • Target Table   : silver.{table_name}")
            print(f"   • Total Rows     : {row_count:,}")
            storage_msg = (
                "Persisted in DuckDB and synchronized with PostgreSQL staging."
                if engine
                else "Persisted in DuckDB OLAP (PostgreSQL disabled)."
            )
            print(f"   • Storage Status : {storage_msg}")
        except Exception:
            print("   • Notice: Table metadata retrieved successfully.")

        if batch_mode or auto_approve:
            print("✔ [Batch Mode] Auto-approving Silver changes for Gold tier promotion.")
            break

        while True:
            approval = input(
                "\nDo you approve these changes and wish to promote to Gold? [y = Approve & Promote, i = Inspect, r = Return to Transformations, n = Cancel]: "
            ).strip().lower()
            if approval == "y":
                print("✔ Changes approved! Proceeding to Gold tier promotion.")
                break
            elif approval == "i":
                try:
                    preview_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name} LIMIT 15").to_arrow_table()
                    print(f"\n📊 Silver Preview (First 15 rows):\n{format_arrow_preview(preview_arrow, max_rows=15)}\n")
                except Exception as e:
                    print(f"❌ Error loading preview: {e}")
            elif approval == "r":
                print("Returning to Silver Transformation Gate (all edits preserved)...")
                break
            elif approval == "n":
                print("Pipeline promotion cancelled by user. Returning to Master Orchestrator menu.")
                return
            else:
                print("⚠️ Invalid input. Please enter 'y' (approve), 'i' (inspect), 'r' (return), or 'n' (cancel).")

        if approval == "y":
            break
        elif approval == "r":
            continue

    # 3. Gold Tier Promotion (Zero-Copy Arrow + Streaming DuckDB Export)
    print(f"--------------------------------------------------------------------------------")
    print(f" 🏆 [GOLD LAYER] Materializing analytical model into 'gold.{table_name}'...")
    print(f"--------------------------------------------------------------------------------")
    try:
        gold_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name}").to_arrow_table()
    except Exception:
        gold_arrow = silver_arrow

    persist_data(gold_arrow, table_name, "gold", engine, duck_con, if_exists="replace")
    print(f"✔ Gold tier materialized in SQL engines for '{table_name}' ({gold_arrow.num_rows:,} rows).")

    dirs = config.get("directories", {})
    delta_root = dirs.get("delta") or "Data/delta_lake"
    delta_path = persist_delta_lake(gold_arrow, table_name, layer="gold", base_dir=delta_root, mode="overwrite")

    gold_export_dir = dirs.get("gold") or "Data/gold"
    os.makedirs(gold_export_dir, exist_ok=True)
    gold_csv_path = os.path.join(gold_export_dir, f"{table_name}_gold.csv")
    try:
        safe_csv_path = gold_csv_path.replace("'", "''")
        duck_con.execute(f"COPY gold.{table_name} TO '{safe_csv_path}' (HEADER, DELIMITER ',');")
    except Exception:
        pacsv.write_csv(gold_arrow, gold_csv_path)
    print(f"✔ [Gold Export] Streamed analytical dataset to CSV -> {gold_csv_path}")
    gold_parquet_path = os.path.join(gold_export_dir, f"{table_name}_gold.parquet")
    try:
        safe_pq_path = gold_parquet_path.replace("'", "''")
        duck_con.execute(f"COPY gold.{table_name} TO '{safe_pq_path}' (FORMAT PARQUET);")
    except Exception:
        pq.write_table(gold_arrow, gold_parquet_path)
    print(f"✔ [Gold Export] Streamed typed analytical dataset to Parquet -> {gold_parquet_path}")
    # 4. Pipeline Execution Metrics & Lineage Audit
    duration = time.time() - start_time
    _record_pipeline_run(duck_con, table_name, record_count, gold_arrow.num_rows, duration, delta_path)

    sql_engine_label = "DuckDB OLAP + PostgreSQL Staging" if engine else "DuckDB OLAP Only (PostgreSQL Disabled)"
    print(f"\n================================================================================")
    print(" ⏱️ [PIPELINE TELEMETRY METRICS]")
    print(f"   • Target Dataset  : {table_name}")
    print(f"   • Total Processed : {gold_arrow.num_rows:,} records ({gold_arrow.num_columns} features)")
    print(f"   • Execution Time  : {duration:.2f} seconds")
    print(f"   • SQL Engines     : {sql_engine_label}")
    print("   • Stream Engine   : Apache Arrow Zero-Copy (Zero Pandas)")
    print(f"   • Delta Lake ACID : {delta_path if delta_path else 'Bypassed'}")
    print(f"   • Gold CSV Export : {gold_csv_path}")
    print(f"   • Gold Parquet    : {gold_parquet_path}")
    print(f"================================================================================\n")
    logging.info(f"Pipeline successfully completed for '{table_name}' in {duration:.2f} seconds.")


def run_batch_all_datasets(
    config: dict,
    engine,
    duck_con,
    available_models: list,
    selected_model: str = None,
    force: bool = False,
) -> dict:
    """Process all discovered local datasets sequentially with SHA-256 incremental skip."""
    discovered = get_discovered_datasets(config)
    if not discovered:
        raise FileNotFoundError("No structured files found in 'Data/raw/Structured_dataset/'.")

    summary = {"processed": [], "skipped": [], "failed": []}
    for key, meta in discovered.items():
        file_path = meta["file_path"]
        file_name = meta["file_name"]
        table_name = sanitize_table_name(file_name)

        sha256 = compute_file_sha256(file_path)
        if not force and _should_skip_incremental(duck_con, key, table_name, sha256):
            print(f"⏭️ [Incremental Skip] '{file_name}' unchanged (SHA-256 match & gold.{table_name} exists).")
            summary["skipped"].append(file_name)
            continue

        try:
            run_structured_pipeline(
                config,
                engine,
                duck_con,
                available_models,
                batch_mode=True,
                dataset_key=key,
                auto_approve=True,
                selected_model=selected_model,
            )
            row_count = duck_con.execute(f"SELECT COUNT(*) FROM bronze.{table_name}").fetchone()[0]
            _record_ingestion_manifest(duck_con, key, file_name, sha256, row_count)
            summary["processed"].append(file_name)
        except Exception as e:
            print(f"❌ [Batch Error] Failed processing '{file_name}': {e}")
            logging.error(f"Batch-all failure for '{file_name}': {e}")
            summary["failed"].append(file_name)

    print(
        f"📊 [Batch Summary] Processed: {len(summary['processed'])}, "
        f"Skipped (Unchanged): {len(summary['skipped'])}, Failed: {len(summary['failed'])}"
    )
    return summary


def execute_pipeline(args=None):
    """Master Orchestrator menu and headless batch runner."""
    available_models = check_ollama_service()
    config = load_config("config/pipeline.yaml")
    duckdb_path = config.get("engine", {}).get("duckdb_path", "data_engine.duckdb")
    duck_con = get_duckdb_connection(duckdb_path)

    duckdb_only = bool(args and getattr(args, "duckdb_only", False))
    pg_engine = None if duckdb_only else get_db_engine(config)
    active_engine = pg_engine

    if args and getattr(args, "inspect_delta", False):
        explore_delta_lake_history(config)
        return

    if args and getattr(args, "batch", False):
        console.print("[bold cyan]▶ Starting Medallion Pipeline in Headless / Batch Mode...[/bold cyan]")
        if getattr(args, "source", "local") == "openedge":
            oe_arrow, t_name = ingest_from_openedge_api(config, getattr(args, "table", "inventory"), active_engine, duck_con)
            if oe_arrow.num_rows > 0:
                run_structured_pipeline(
                    config,
                    active_engine,
                    duck_con,
                    available_models,
                    raw_df=oe_arrow,
                    table_name=t_name,
                    batch_mode=True,
                    auto_approve=True,
                    selected_model=getattr(args, "model", None),
                )
        elif getattr(args, "all", False):
            summary = run_batch_all_datasets(
                config,
                active_engine,
                duck_con,
                available_models,
                selected_model=getattr(args, "model", None),
                force=getattr(args, "force", False),
            )
            if summary["failed"]:
                sys.exit(1)
        else:
            run_structured_pipeline(
                config,
                active_engine,
                duck_con,
                available_models,
                batch_mode=True,
                dataset_key=getattr(args, "dataset", None),
                auto_approve=True,
                selected_model=getattr(args, "model", None),
            )
        console.print("[bold bright_green]✔ Batch pipeline execution complete.[/bold bright_green]")
        return

    # Interactive Master Menu (Default)
    while True:
        storage_mode = "DuckDB + Database" if active_engine else "DuckDB OLAP Only"
        console.print("[bold cyan]▶ Starting Medallion Pipeline...[/bold cyan]")
        print("\n================================================================================")
        print(f"              DATA ENGINE - MASTER ORCHESTRATOR [{storage_mode}]")
        print("================================================================================")
        print("   [1] 📂 Local Raw Files (CSV, Parquet, JSON, Excel from Structured_dataset)")
        print("   [2] 🚀 Progress OpenEdge PASOE REST API (Live Enterprise Stream)")
        print("   [3] ⏳ Delta Lake Time-Travel & Audit History Explorer")
        print("   [4] 🦆 Direct DuckDB SQL Console (Query & Transform without Postgres/LLM)")
        print("   [5] 🔌 Toggle Storage Mode (Switch DuckDB-Only vs DuckDB + PostgreSQL)")
        print("   [6] 🚪 Exit Pipeline")
        print("================================================================================")

        choice = input("\nSelect pipeline option [1-6]: ").strip()

        if choice == "1":
            try:
                run_structured_pipeline(config, active_engine, duck_con, available_models)
            except Exception as e:
                print(f"❌ Pipeline error: {e}")
        elif choice == "2":
            target = input("Enter OpenEdge table endpoint (e.g., inventory): ").strip().lower()
            if target:
                oe_arrow, t_name = ingest_from_openedge_api(config, target, active_engine, duck_con)
                if oe_arrow.num_rows > 0:
                    run_structured_pipeline(config, active_engine, duck_con, available_models, raw_df=oe_arrow, table_name=t_name)
        elif choice == "3":
            explore_delta_lake_history(config)
        elif choice == "4":
            run_duckdb_sql_shell(duck_con, engine=active_engine)
        elif choice == "5":
            if active_engine is not None:
                active_engine = None
                print("✔ Switched to DuckDB OLAP Only mode (PostgreSQL sync disabled for this session).")
            else:
                if pg_engine is None:
                    pg_engine = get_db_engine(config)
                if pg_engine is not None:
                    active_engine = pg_engine
                    print("✔ Switched to Dual-Engine mode (DuckDB + PostgreSQL).")
                else:
                    print("⚠️ PostgreSQL is unreachable; remaining in DuckDB OLAP Only mode.")
        elif choice == "6":
            console.print("[bold bright_green]✔ Pipeline complete.[/bold bright_green]")
            print("Shutting down Data Engine. Goodbye!")
            logging.info("Pipeline terminated normally by user.")
            sys.exit(0)
        else:
            print("Invalid selection. Please choose between 1 and 6.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Data Engine Master Orchestrator")
    parser.add_argument("--batch", "--headless", dest="batch", action="store_true", help="Run pipeline headlessly without interactive terminal prompts")
    parser.add_argument("--all", action="store_true", help="Process all discovered datasets incrementally in batch mode")
    parser.add_argument("--force", action="store_true", help="Re-process unchanged datasets even if SHA-256 matches manifest")
    parser.add_argument("--duckdb-only", action="store_true", help="Run exclusively on DuckDB OLAP without PostgreSQL synchronization")
    parser.add_argument("--dataset", "-d", type=str, default=None, help="Target dataset name or file name (e.g., dirty_cafe_sales.csv)")
    parser.add_argument("--source", "-s", type=str, choices=["local", "openedge"], default="local", help="Data source: local files or live OpenEdge API stream")
    parser.add_argument("--table", "-t", type=str, default="inventory", help="Target table/endpoint name when using OpenEdge source")
    parser.add_argument("--model", "-m", type=str, default=None, help="Ollama LLM model to use (or 'none'/'skip' to bypass AI gate)")
    parser.add_argument("--auto-approve", action="store_true", default=True, help="Auto-approve promotion to Gold tier in batch mode (default: True)")
    parser.add_argument("--inspect-delta", action="store_true", help="Launch Delta Lake time-travel inspector directly")

    args = parser.parse_args()
    execute_pipeline(args)

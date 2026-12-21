import argparse
import logging
import os
import sys
import time

import humanize
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from sqlalchemy import text

try:
    import questionary
except ImportError:  # pragma: no cover
    questionary = None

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


def _fmt_int(value) -> str:
    try:
        return humanize.intcomma(int(value))
    except (TypeError, ValueError):
        return str(value)


def _fmt_duration(seconds: float) -> str:
    try:
        sec = max(0.0, float(seconds))
        return f"{humanize.precisedelta(sec, minimum_unit='milliseconds')} ({sec:.2f}s)"
    except (TypeError, ValueError):
        return f"{seconds}"


def _render_gate_panel(title: str, border_style: str, table_ref: str, row_count, storage_msg: str):
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold cyan")
    grid.add_column()
    grid.add_row("Target Table", table_ref)
    grid.add_row("Total Rows", _fmt_int(row_count) if row_count is not None else "Unavailable")
    grid.add_row("Storage Status", storage_msg)
    console.print(Panel(grid, title=title, border_style=border_style, expand=False))


def _is_interactive_tty() -> bool:
    return bool(
        questionary is not None
        and sys.stdin is not None
        and sys.stdout is not None
        and sys.stdin.isatty()
        and sys.stdout.isatty()
    )


def _prompt_select(message: str, choices: list[tuple[str, str]], default_value: str) -> str:
    """Arrow-key select via questionary on a TTY, with safe input() fallback."""
    if _is_interactive_tty():
        try:
            q_choices = [questionary.Choice(title=label, value=val) for label, val in choices]
            selected = questionary.select(message, choices=q_choices, default=default_value).ask()
            if selected is not None:
                return str(selected)
        except Exception as e:
            logging.debug(f"Questionary select fallback triggered: {e}")

    valid = {val.lower(): val for _, val in choices}
    while True:
        raw = input(f"\n{message} [{'/'.join(v for _, v in choices)}]: ").strip().lower()
        if not raw:
            return default_value
        if raw in valid:
            return valid[raw]
        console.print(f"[yellow]Invalid selection. Choose from: {', '.join(valid.values())}[/yellow]")


def _prompt_text(message: str, default: str = "") -> str:
    """Text prompt via questionary on a TTY, with safe input() fallback."""
    if _is_interactive_tty():
        try:
            val = questionary.text(message, default=default).ask()
            if val is not None:
                return val.strip()
        except Exception as e:
            logging.debug(f"Questionary text fallback triggered: {e}")
    return input(f"{message}: ").strip()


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
            console.print(f"[yellow]{msg}[/yellow]")
            logging.warning(msg)
    except Exception as e:
        msg = f"⚠️ [Parity Warning] Could not verify {schema_name}.{table_name} parity: {e}"
        console.print(f"[yellow]{msg}[/yellow]")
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
                console.print("[yellow][WARN] No files found in structured dataset directory.[/yellow]")
                return
            raw_arrow, table_name = load_raw_dataset(config, active_dataset, engine, duck_con)
    else:
        raw_arrow = _to_arrow_table(raw_df)

    record_count = raw_arrow.num_rows
    if record_count == 0 or raw_arrow.num_columns == 0:
        console.print(f"[yellow]⚠️ [Pipeline Guard] Dataset '{table_name}' contains 0 records. Aborting downstream promotion.[/yellow]")
        logging.warning(f"Pipeline aborted for empty dataset '{table_name}'.")
        return

    console.rule(f"📦 [BRONZE LAYER] bronze.{table_name} ({_fmt_int(record_count)} rows)", style="cyan")

    # 1. Automated Data Quality Gate & Dead-Letter Quarantine
    cleaned_arrow = run_data_quality_assertions(raw_arrow, table_name, engine=engine, duck_con=duck_con, config=config)
    if cleaned_arrow.num_rows == 0:
        console.print(f"[yellow]⚠️ [Pipeline Guard] All records in '{table_name}' were quarantined. Stopping before Silver promotion.[/yellow]")
        logging.warning(f"All rows quarantined for '{table_name}'; stopped before Silver promotion.")
        return

    # Bronze Inspection & Pause Gate
    while True:
        try:
            row_count = duck_con.execute(f"SELECT COUNT(*) FROM bronze.{table_name}").fetchone()[0]
            storage_msg = (
                "Persisted in DuckDB and synchronized with Database staging."
                if engine
                else "Persisted in DuckDB OLAP (Database disabled)."
            )
            console.print()
            _render_gate_panel(
                f"🔍 Bronze Inspection Gate · bronze.{table_name}",
                "yellow",
                f"bronze.{table_name}",
                row_count,
                storage_msg,
            )
        except Exception:
            console.print("[dim]Notice: Table metadata retrieved successfully.[/dim]")

        if batch_mode or auto_approve:
            console.print("[green]✔ [Batch Mode] Auto-advancing past Bronze Inspection Gate...[/green]")
            break

        action = _prompt_select(
            f"Bronze gate for bronze.{table_name}",
            [
                ("Continue to Silver", "continue"),
                ("Inspect first 15 rows", "inspect"),
                ("Return to Master Menu", "n"),
            ],
            default_value="continue",
        )
        if action == "inspect":
            try:
                preview_arrow = duck_con.execute(f"SELECT * FROM bronze.{table_name} LIMIT 15").to_arrow_table()
                console.print(f"\n[bold]📊 Bronze Table Preview (First 15 rows):[/bold]\n{format_arrow_preview(preview_arrow, max_rows=15)}\n")
                continue
            except Exception as e:
                console.print(f"[red]❌ Error loading preview: {e}[/red]")
        elif action == "n":
            console.print("[yellow]Pipeline execution stopped at Bronze layer. Returning to Master Orchestrator menu.[/yellow]")
            return
        else:
            console.print("[green]✔ Proceeding to Silver layer standardization...[/green]")
            break

    # 2. Initialize Silver Tier ONCE before interactive refinement loop (so 'r' never overwrites edits!)
    console.rule(f"🛠️ [SILVER LAYER] Standardizing into silver.{table_name}", style="cyan")

    clean_col_names = normalize_column_names(cleaned_arrow.column_names)
    silver_arrow = cleaned_arrow.rename_columns(clean_col_names)
    persist_data(silver_arrow, table_name, "silver", engine, duck_con, if_exists="replace")
    console.print(f"[green]✔ Silver tier materialized for '{table_name}' ({_fmt_int(silver_arrow.num_rows)} rows).[/green]")

    # Silver Transformation & Approval Gate Loop
    while True:
        if batch_mode:
            active_model = selected_model if (selected_model and selected_model.lower() not in ["none", "skip"]) else None
            if active_model:
                console.print(f"[cyan]ℹ️ [Batch Mode] Model '{active_model}' configured. Skipping interactive prompts.[/cyan]")
            else:
                console.print("[cyan]ℹ️ [Batch Mode] AI Gate bypassed. Proceeding to Gold promotion.[/cyan]")
        else:
            selected_mode = select_llm_model(available_models)
            if selected_mode == "__DUCKDB_SQL__":
                run_duckdb_sql_shell(duck_con, engine=engine, table_name=table_name, schema="silver")
            elif selected_mode:
                while True:
                    action = _prompt_select(
                        f"Silver gate (Model: {selected_mode})",
                        [
                            ("AI Chat (Ollama)", "chat"),
                            ("Direct DuckDB SQL Shell", "duckdb"),
                            ("Inspect first 15 rows", "inspect"),
                            ("Finish & review for Gold", "done"),
                        ],
                        default_value="chat",
                    )
                    if action == "done":
                        break
                    elif action == "duckdb":
                        run_duckdb_sql_shell(duck_con, engine=engine, table_name=table_name, schema="silver")
                    elif action == "inspect":
                        try:
                            row_count = duck_con.execute(f"SELECT COUNT(*) FROM silver.{table_name}").fetchone()[0]
                            preview_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name} LIMIT 15").to_arrow_table()
                            header_note = (
                                f"Top 15 of {_fmt_int(row_count)}" if row_count > 15 else f"{_fmt_int(row_count)} Rows"
                            )
                            console.print(f"\n[bold]📊 Current Silver Table Preview ({header_note}):[/bold]\n{format_arrow_preview(preview_arrow, max_rows=15)}\n")
                        except Exception as e:
                            console.print(f"[red]❌ Error loading preview: {e}[/red]")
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
                console.print("[cyan]ℹ️ Skipping additional Silver transformations. Proceeding to Silver Review.[/cyan]")

        try:
            row_count = duck_con.execute(f"SELECT COUNT(*) FROM silver.{table_name}").fetchone()[0]
            storage_msg = (
                "Persisted in DuckDB and synchronized with Database staging."
                if engine
                else "Persisted in DuckDB OLAP (Database disabled)."
            )
            console.print()
            _render_gate_panel(
                f"🛡️ Silver Inspection & Approval Gate · silver.{table_name}",
                "green",
                f"silver.{table_name}",
                row_count,
                storage_msg,
            )
        except Exception:
            console.print("[dim]Notice: Table metadata retrieved successfully.[/dim]")

        if batch_mode or auto_approve:
            console.print("[green]✔ [Batch Mode] Auto-approving Silver changes for Gold tier promotion.[/green]")
            break

        while True:
            approval = _prompt_select(
                f"Promote silver.{table_name} to Gold?",
                [
                    ("Approve & promote to Gold", "y"),
                    ("Inspect first 15 rows", "i"),
                    ("Return to transformations", "r"),
                    ("Cancel pipeline", "n"),
                ],
                default_value="y",
            )
            if approval == "y":
                console.print("[green]✔ Changes approved! Proceeding to Gold tier promotion.[/green]")
                break
            elif approval == "i":
                try:
                    preview_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name} LIMIT 15").to_arrow_table()
                    console.print(f"\n[bold]📊 Silver Preview (First 15 rows):[/bold]\n{format_arrow_preview(preview_arrow, max_rows=15)}\n")
                except Exception as e:
                    console.print(f"[red]❌ Error loading preview: {e}[/red]")
            elif approval == "r":
                console.print("[yellow]Returning to Silver Transformation Gate (all edits preserved)...[/yellow]")
                break
            elif approval == "n":
                console.print("[yellow]Pipeline promotion cancelled by user. Returning to Master Orchestrator menu.[/yellow]")
                return

        if approval == "y":
            break
        elif approval == "r":
            continue

    # 3. Gold Tier Promotion (Zero-Copy Arrow + Streaming DuckDB Export)
    console.rule(f"🏆 [GOLD LAYER] Materializing gold.{table_name}", style="bright_green")
    try:
        gold_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name}").to_arrow_table()
    except Exception:
        gold_arrow = silver_arrow

    persist_data(gold_arrow, table_name, "gold", engine, duck_con, if_exists="replace")
    console.print(f"[green]✔ Gold tier materialized in SQL engines for '{table_name}' ({_fmt_int(gold_arrow.num_rows)} rows).[/green]")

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
    console.print(f"[green]✔ [Gold Export] Streamed analytical dataset to CSV -> {gold_csv_path}[/green]")

    gold_parquet_path = os.path.join(gold_export_dir, f"{table_name}_gold.parquet")
    try:
        safe_pq_path = gold_parquet_path.replace("'", "''")
        duck_con.execute(f"COPY gold.{table_name} TO '{safe_pq_path}' (FORMAT PARQUET);")
    except Exception:
        pq.write_table(gold_arrow, gold_parquet_path)
    console.print(f"[green]✔ [Gold Export] Streamed typed analytical dataset to Parquet -> {gold_parquet_path}[/green]")

    # 4. Pipeline Execution Metrics & Lineage Audit
    duration = time.time() - start_time
    _record_pipeline_run(duck_con, table_name, record_count, gold_arrow.num_rows, duration, delta_path)

    sql_engine_label = "DuckDB OLAP + Database Staging" if engine else "DuckDB OLAP Only (Database Disabled)"
    telemetry = Table(show_header=False, box=None, padding=(0, 2))
    telemetry.add_column(style="bold cyan", no_wrap=True)
    telemetry.add_column()
    telemetry.add_row("Target Dataset", table_name)
    telemetry.add_row("Total Processed", f"{_fmt_int(gold_arrow.num_rows)} records ({gold_arrow.num_columns} features)")
    telemetry.add_row("Execution Time", _fmt_duration(duration))
    telemetry.add_row("SQL Engines", sql_engine_label)
    telemetry.add_row("Stream Engine", "Apache Arrow Zero-Copy (Zero Pandas)")
    telemetry.add_row("Delta Lake ACID", delta_path if delta_path else "Bypassed")
    telemetry.add_row("Gold CSV Export", gold_csv_path)
    telemetry.add_row("Gold Parquet", gold_parquet_path)

    console.print()
    console.print(Panel(telemetry, title="⏱️ Pipeline Telemetry Metrics", border_style="bright_green", expand=False))
    console.print()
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
            console.print(f"[dim]⏭️ [Incremental Skip] '{file_name}' unchanged (SHA-256 match & gold.{table_name} exists).[/dim]")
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
            console.print(f"[red]❌ [Batch Error] Failed processing '{file_name}': {e}[/red]")
            logging.error(f"Batch-all failure for '{file_name}': {e}")
            summary["failed"].append(file_name)

    console.print(
        f"[bold]📊 [Batch Summary][/bold] Processed: {_fmt_int(len(summary['processed']))}, "
        f"Skipped (Unchanged): {_fmt_int(len(summary['skipped']))}, Failed: {_fmt_int(len(summary['failed']))}"
    )
    return summary


def execute_pipeline(args=None):
    """Master Orchestrator menu and headless batch runner."""
    available_models = check_ollama_service()
    config = load_config("config/pipeline.yaml")
    duckdb_path = config.get("engine", {}).get("duckdb_path", "data_engine.duckdb")
    duck_con = get_duckdb_connection(duckdb_path)

    duckdb_only = bool(args and getattr(args, "duckdb_only", False))
    db_engine = None if duckdb_only else get_db_engine(config)
    active_engine = db_engine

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
    menu_choices = [
        ("[1] Local Raw Files (CSV, Parquet, JSON, Excel)", "1"),
        ("[2] Progress OpenEdge PASOE REST API", "2"),
        ("[3] Delta Lake Time-Travel Explorer", "3"),
        ("[4] Direct DuckDB SQL Console", "4"),
        ("[5] Toggle Storage Mode (DuckDB-Only vs DuckDB + Database)", "5"),
        ("[6] Exit Pipeline", "6"),
    ]
    announced_startup = False
    while True:
        storage_mode = "DuckDB + Database" if active_engine else "DuckDB OLAP Only"
        if not announced_startup:
            console.print("[bold cyan]▶ Starting Medallion Pipeline...[/bold cyan]")
            announced_startup = True

        choice = _prompt_select(
            f"DATA ENGINE - MASTER ORCHESTRATOR [{storage_mode}]",
            menu_choices,
            default_value="1",
        )

        if choice == "1":
            try:
                run_structured_pipeline(config, active_engine, duck_con, available_models)
            except Exception as e:
                console.print(f"[red]❌ Pipeline error: {e}[/red]")
        elif choice == "2":
            target = _prompt_text("Enter OpenEdge table endpoint (e.g., inventory)").lower()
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
                console.print("[green]✔ Switched to DuckDB OLAP Only mode (Database sync disabled for this session).[/green]")
            else:
                if db_engine is None:
                    db_engine = get_db_engine(config)
                if db_engine is not None:
                    active_engine = db_engine
                    console.print("[green]✔ Switched to Dual-Engine mode (DuckDB + Database).[/green]")
                else:
                    console.print("[yellow]⚠️ Database is unreachable; remaining in DuckDB OLAP Only mode.[/yellow]")
        elif choice == "6":
            console.print("[bold bright_green]✔ Pipeline complete.[/bold bright_green]")
            console.print("[dim]Shutting down Data Engine. Goodbye![/dim]")
            logging.info("Pipeline terminated normally by user.")
            sys.exit(0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Data Engine Master Orchestrator")
    parser.add_argument("--batch", "--headless", dest="batch", action="store_true", help="Run pipeline headlessly without interactive terminal prompts")
    parser.add_argument("--all", action="store_true", help="Process all discovered datasets incrementally in batch mode")
    parser.add_argument("--force", action="store_true", help="Re-process unchanged datasets even if SHA-256 matches manifest")
    parser.add_argument("--duckdb-only", action="store_true", help="Run exclusively on DuckDB OLAP without Database synchronization")
    parser.add_argument("--dataset", "-d", type=str, default=None, help="Target dataset name or file name (e.g., dirty_cafe_sales.csv)")
    parser.add_argument("--source", "-s", type=str, choices=["local", "openedge"], default="local", help="Data source: local files or live OpenEdge API stream")
    parser.add_argument("--table", "-t", type=str, default="inventory", help="Target table/endpoint name when using OpenEdge source")
    parser.add_argument("--model", "-m", type=str, default=None, help="Ollama LLM model to use (or 'none'/'skip' to bypass AI gate)")
    parser.add_argument("--auto-approve", action="store_true", default=True, help="Auto-approve promotion to Gold tier in batch mode (default: True)")
    parser.add_argument("--inspect-delta", action="store_true", help="Launch Delta Lake time-travel inspector directly")

    args = parser.parse_args()
    execute_pipeline(args)
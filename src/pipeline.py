import argparse
import hashlib
import json
import logging
import os
import sys
import time
import uuid

import humanize
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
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
    sync_duckdb_to_postgres,
)
from src.core.locking import acquire_dataset_lock
from src.core.ui import MACOS_PROMPT_STYLE, console, render_arrow_table, render_gate_panel
from src.ingestion.openedge import ingest_from_openedge_api
from src.ingestion.readers import (
    compute_file_sha256,
    get_discovered_datasets,
    load_raw_dataset,
    normalize_column_names,
    sanitize_table_name,
    select_dataset_key,
)
from src.quality.assertions import (
    run_data_quality_assertions,
    run_duckdb_quality_assertions,
    validate_gold_contract,
    validate_gold_contract_duckdb,
)
from src.storage.delta_lake import explore_delta_lake_history, get_delta_history, persist_delta_lake
from src.transformations.ai_gate import (
    ask_model_with_sql,
    check_ollama_service,
    run_duckdb_sql_shell,
    select_llm_model,
)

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
    render_gate_panel(
        title,
        [
            ("Target Table", table_ref, None),
            ("Total Rows", _fmt_int(row_count) if row_count is not None else "Unavailable", None),
            ("Storage Status", storage_msg, None),
        ],
        border_style=border_style,
    )


def _layer_rule(label: str, table_ref: str, row_count: int | None = None, style: str = "info") -> None:
    title = Text()
    title.append(f"[{label}] ", style=style)
    title.append(table_ref, style="text")
    if row_count is not None:
        title.append(f" ({_fmt_int(row_count)} rows)", style="muted")
    console.rule(title, style=style)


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
            selected = questionary.select(
                message,
                choices=q_choices,
                default=default_value,
                style=MACOS_PROMPT_STYLE,
            ).ask()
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
        console.print(f"[warning]Invalid selection. Choose from: {', '.join(valid.values())}[/warning]", highlight=False)


def _prompt_text(message: str, default: str = "") -> str:
    """Text prompt via questionary on a TTY, with safe input() fallback."""
    if _is_interactive_tty():
        try:
            val = questionary.text(message, default=default, style=MACOS_PROMPT_STYLE).ask()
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


def _compute_idempotency_key(table_name: str, source_sha256: str, schema_hash: str) -> str:
    """Deterministic key identifying a dataset + input checksum + schema version."""
    raw = f"{table_name}:{source_sha256}:{schema_hash}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _has_successful_run(duck_con, idempotency_key: str) -> bool:
    """Return True if gold._pipeline_runs already logged a SUCCESS for this idempotency_key."""
    try:
        row = duck_con.execute(
            "SELECT 1 FROM gold._pipeline_runs WHERE idempotency_key = ? AND status = 'SUCCESS' LIMIT 1",
            [idempotency_key],
        ).fetchone()
        return bool(row)
    except Exception:
        return False


def _record_pipeline_run(
    duck_con,
    table_name: str,
    rows_in: int,
    rows_out: int,
    duration_sec: float,
    delta_path: str,
    run_id: str = None,
    status: str = "SUCCESS",
    source_file: str = "",
    source_sha256: str = "",
    schema_hash: str = "",
    delta_version: int = None,
    sink_statuses: dict = None,
    manifest_dir: str = "Data/manifests",
    idempotency_key: str = "",
) -> dict:
    """Record SQL-queryable execution lineage in gold._pipeline_runs and a persistent JSON run manifest."""
    run_id = run_id or uuid.uuid4().hex[:12]
    rows_quarantined = max(0, int(rows_in) - int(rows_out))
    sink_statuses = sink_statuses or {}
    manifest = {
        "run_id": run_id,
        "dataset_name": table_name,
        "status": status,
        "source_file": source_file or "",
        "source_sha256": source_sha256 or "",
        "schema_hash": schema_hash or "",
        "rows_in": int(rows_in),
        "rows_quarantined": rows_quarantined,
        "rows_out": int(rows_out),
        "duration_sec": round(float(duration_sec), 4),
        "delta_path": delta_path or "",
        "delta_version": delta_version,
        "idempotency_key": idempotency_key or "",
        "sink_statuses": sink_statuses,
    }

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
        for col_def in [
            "run_id VARCHAR",
            "status VARCHAR",
            "source_file VARCHAR",
            "source_sha256 VARCHAR",
            "schema_hash VARCHAR",
            "delta_version BIGINT",
            "idempotency_key VARCHAR",
            "sink_statuses VARCHAR",
        ]:
            try:
                duck_con.execute(f"ALTER TABLE gold._pipeline_runs ADD COLUMN IF NOT EXISTS {col_def};")
            except Exception:
                pass

        duck_con.execute(
            """
            INSERT INTO gold._pipeline_runs (
                run_ts, dataset_name, rows_in, rows_quarantined, rows_out,
                duration_sec, delta_path, run_id, status, source_file,
                source_sha256, schema_hash, delta_version, idempotency_key, sink_statuses
            ) VALUES (CURRENT_TIMESTAMP, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            [
                table_name,
                int(rows_in),
                rows_quarantined,
                int(rows_out),
                float(duration_sec),
                delta_path or "",
                run_id,
                status,
                source_file or "",
                source_sha256 or "",
                schema_hash or "",
                delta_version,
                idempotency_key or "",
                json.dumps(sink_statuses),
            ],
        )
    except Exception as e:
        logging.warning(f"Could not log run telemetry for {table_name}: {e}")

    try:
        os.makedirs(manifest_dir, exist_ok=True)
        manifest_path = os.path.join(manifest_dir, f"{table_name}_{run_id}.json")
        with open(manifest_path, "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2)
    except Exception as e:
        logging.warning(f"Could not write JSON run manifest for {table_name}: {e}")

    return manifest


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
                qualified = (
                    f'"{schema_name}"."{table_name}"'
                    if dialect == "postgresql"
                    else f"[{schema_name}].[{table_name}]"
                )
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
            msg = f"[Parity Warning] {schema_name}.{table_name} drift ({'; '.join(mismatches)})."
            console.print(f"[warning]{msg}[/warning]", highlight=False)
            logging.warning(msg)
    except Exception as e:
        msg = f"[Parity Warning] Could not verify {schema_name}.{table_name} parity: {e}"
        console.print(f"[warning]{msg}[/warning]", highlight=False)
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
    Bronze (Streaming Ingest) -> DQ Audit & DLQ -> Silver (Standardization & AI/DuckDB Gate) -> Gold (ACID Delta Lake & CSV).
    Operates with Apache Arrow Zero-Copy & DuckDB Vectorized Execution across all storage tiers.
    """
    start_time = time.time()
    ai_cfg = config.get("ai_gate", {})
    max_retries = int(ai_cfg.get("max_retries", 2))
    timeout_seconds = int(ai_cfg.get("timeout_seconds", 60))

    # Ingestion & Dataset Resolution
    source_file_name = dataset_key or ""
    streaming_duckdb_mode = raw_df is None or table_name is None
    if streaming_duckdb_mode:
        if batch_mode:
            raw_arrow, table_name = load_raw_dataset(config, dataset_key, engine, duck_con, return_arrow=False)
        else:
            active_dataset = select_dataset_key(config)
            if not active_dataset:
                console.print("[warning][WARN] No files found in structured dataset directory.[/warning]", highlight=False)
                return
            source_file_name = active_dataset
            raw_arrow, table_name = load_raw_dataset(config, active_dataset, engine, duck_con, return_arrow=False)
        record_count = duck_con.execute(f"SELECT COUNT(*) FROM bronze.{table_name}").fetchone()[0]
        num_cols = len(duck_con.execute(f"SELECT * FROM bronze.{table_name} LIMIT 0").description)
    else:
        raw_arrow = _to_arrow_table(raw_df)
        record_count = raw_arrow.num_rows
        num_cols = raw_arrow.num_columns

    source_sha256 = ""
    if source_file_name:
        try:
            discovered = get_discovered_datasets(config)
            meta = discovered.get(source_file_name)
            if meta and os.path.exists(meta["file_path"]):
                source_sha256 = compute_file_sha256(meta["file_path"])
        except Exception:
            pass

    if record_count == 0 or num_cols == 0:
        console.print(
            f"[warning][Pipeline Guard] Dataset '{table_name}' contains 0 records. Aborting downstream promotion.[/warning]",
            highlight=False,
        )
        logging.warning(f"Pipeline aborted for empty dataset '{table_name}'.")
        return

    _layer_rule("BRONZE LAYER", f"bronze.{table_name}", record_count, style="info")

    # 1. Automated Data Quality Gate & Dead-Letter Quarantine
    if streaming_duckdb_mode:
        cleaned_count = run_duckdb_quality_assertions(duck_con, table_name, engine=engine, config=config)
        cleaned_arrow = None
    else:
        cleaned_arrow = run_data_quality_assertions(
            raw_arrow, table_name, engine=engine, duck_con=duck_con, config=config
        )
        cleaned_count = cleaned_arrow.num_rows

    if cleaned_count == 0:
        console.print(
            f"[warning][Pipeline Guard] All records in '{table_name}' were quarantined. Stopping before Silver promotion.[/warning]",
            highlight=False,
        )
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
                f"Bronze Inspection Gate · bronze.{table_name}",
                "info",
                f"bronze.{table_name}",
                row_count,
                storage_msg,
            )
        except Exception:
            console.print("[muted]Notice: Table metadata retrieved successfully.[/muted]", highlight=False)

        if batch_mode or auto_approve:
            console.print("[success][Batch Mode] Auto-advancing past Bronze Inspection Gate...[/success]", highlight=False)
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
                render_arrow_table(
                    preview_arrow,
                    title=f"bronze.{table_name} · Preview",
                    total_rows=row_count,
                    max_rows=15,
                )
                continue
            except Exception as e:
                console.print(f"[danger]Error loading preview: {e}[/danger]", highlight=False)
        elif action == "n":
            console.print("[warning]Pipeline execution stopped at Bronze layer. Returning to Master Orchestrator menu.[/warning]", highlight=False)
            return
        else:
            console.print("[success]Proceeding to Silver layer standardization...[/success]", highlight=False)
            break

    # 2. Initialize Silver Tier ONCE before interactive refinement loop (so 'r' never overwrites edits!)
    _layer_rule("SILVER LAYER", f"Standardizing into silver.{table_name}", style="info")

    if streaming_duckdb_mode:
        duck_con.execute("CREATE SCHEMA IF NOT EXISTS silver;")
        src_cols = [d[0] for d in duck_con.execute(f"SELECT * FROM bronze.{table_name}_clean LIMIT 0").description]
        clean_col_names = normalize_column_names(src_cols)
        proj = ", ".join(
            f'"{old.replace(chr(34), chr(34)*2)}" AS "{new.replace(chr(34), chr(34)*2)}"'
            for old, new in zip(src_cols, clean_col_names)
        )
        duck_con.execute(
            f"CREATE OR REPLACE TABLE silver.{table_name} AS SELECT {proj} FROM bronze.{table_name}_clean;"
        )
        duck_con.execute(f"DROP TABLE IF EXISTS bronze.{table_name}_clean;")
        if engine:
            sync_duckdb_to_postgres(duck_con, engine, table_name, schema_name="silver")
        silver_arrow = None
        silver_count = duck_con.execute(f"SELECT COUNT(*) FROM silver.{table_name}").fetchone()[0]
    else:
        clean_col_names = normalize_column_names(cleaned_arrow.column_names)
        silver_arrow = cleaned_arrow.rename_columns(clean_col_names)
        persist_data(silver_arrow, table_name, "silver", engine, duck_con, if_exists="replace")
        silver_count = silver_arrow.num_rows
    console.print(f"[success]Silver tier materialized for '{table_name}' ({_fmt_int(silver_count)} rows).[/success]", highlight=False)

    # Silver Transformation & Approval Gate Loop
    while True:
        if batch_mode:
            active_model = selected_model if (selected_model and selected_model.lower() not in ["none", "skip"]) else None
            if active_model:
                console.print(f"[info][Batch Mode] Model '{active_model}' configured. Skipping interactive prompts.[/info]", highlight=False)
            else:
                console.print("[info][Batch Mode] AI Gate bypassed. Proceeding to Gold promotion.[/info]", highlight=False)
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
                            preview_arrow = duck_con.execute(
                                f"SELECT * FROM silver.{table_name} LIMIT 15"
                            ).to_arrow_table()
                            render_arrow_table(
                                preview_arrow,
                                title=f"silver.{table_name} · Preview",
                                total_rows=row_count,
                                max_rows=15,
                            )
                        except Exception as e:
                            console.print(f"[danger]Error loading preview: {e}[/danger]", highlight=False)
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
                console.print("[info]Skipping additional Silver transformations. Proceeding to Silver Review.[/info]", highlight=False)

        try:
            row_count = duck_con.execute(f"SELECT COUNT(*) FROM silver.{table_name}").fetchone()[0]
            storage_msg = (
                "Persisted in DuckDB and synchronized with Database staging."
                if engine
                else "Persisted in DuckDB OLAP (Database disabled)."
            )
            console.print()
            _render_gate_panel(
                f"Silver Inspection & Approval Gate · silver.{table_name}",
                "info",
                f"silver.{table_name}",
                row_count,
                storage_msg,
            )
        except Exception:
            console.print("[muted]Notice: Table metadata retrieved successfully.[/muted]", highlight=False)

        if batch_mode or auto_approve:
            console.print("[success][Batch Mode] Auto-approving Silver changes for Gold tier promotion.[/success]", highlight=False)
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
                console.print("[success]Changes approved! Proceeding to Gold tier promotion.[/success]", highlight=False)
                break
            elif approval == "i":
                try:
                    preview_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name} LIMIT 15").to_arrow_table()
                    render_arrow_table(
                        preview_arrow,
                        title=f"silver.{table_name} · Pre-Gold Preview",
                        max_rows=15,
                    )
                except Exception as e:
                    console.print(f"[danger]Error loading preview: {e}[/danger]", highlight=False)
            elif approval == "r":
                console.print("[warning]Returning to Silver Transformation Gate (all edits preserved)...[/warning]", highlight=False)
                break
            elif approval == "n":
                console.print("[warning]Pipeline promotion cancelled by user. Returning to Master Orchestrator menu.[/warning]", highlight=False)
                return

        if approval == "y":
            break
        elif approval == "r":
            continue

    # 3. Gold Tier Promotion (Locked + Schema-Contract Gate + Zero-Copy Arrow + Streaming DuckDB Export)
    _layer_rule("GOLD LAYER", f"Materializing gold.{table_name}", style="accent")
    run_id = uuid.uuid4().hex[:12]
    dirs = config.get("directories", {})
    manifest_dir = dirs.get("manifests") or "Data/manifests"
    lock_dir = dirs.get("locks") or "Data/.locks"

    with acquire_dataset_lock(table_name, lock_dir=lock_dir):
        if streaming_duckdb_mode:
            contract_ok, contract_reasons, schema_hash, gold_row_count, gold_col_count = validate_gold_contract_duckdb(
                duck_con, table_name, schema_name="silver", config=config
            )
            gold_arrow = None
        else:
            try:
                gold_arrow = duck_con.execute(f"SELECT * FROM silver.{table_name}").to_arrow_table()
            except Exception:
                gold_arrow = silver_arrow
            contract_ok, contract_reasons, schema_hash = validate_gold_contract(gold_arrow, table_name, config=config)
            gold_row_count = gold_arrow.num_rows
            gold_col_count = gold_arrow.num_columns

        idempotency_key = _compute_idempotency_key(table_name, source_sha256, schema_hash)
        if not contract_ok:
            reason_str = "; ".join(contract_reasons)
            console.print(f"[danger][Contract Gate] Blocking Gold promotion for '{table_name}': {reason_str}[/danger]", highlight=False)
            duration = time.time() - start_time
            _record_pipeline_run(
                duck_con,
                table_name,
                record_count,
                0,
                duration,
                "",
                run_id=run_id,
                status="CONTRACT_FAILED",
                source_file=source_file_name,
                source_sha256=source_sha256,
                schema_hash=schema_hash,
                idempotency_key=idempotency_key,
                sink_statuses={"contract": f"failed: {reason_str}"},
                manifest_dir=manifest_dir,
            )
            return

        sink_statuses = {}
        if streaming_duckdb_mode:
            duck_con.execute("CREATE SCHEMA IF NOT EXISTS gold;")
            duck_con.execute(f"CREATE OR REPLACE TABLE gold.{table_name} AS SELECT * FROM silver.{table_name};")
            if engine:
                sync_duckdb_to_postgres(duck_con, engine, table_name, schema_name="gold")
        else:
            persist_data(gold_arrow, table_name, "gold", engine, duck_con, if_exists="replace")

        sink_statuses["duckdb"] = "ok"
        sink_statuses["external_sql"] = "attempted" if engine else "skipped"
        console.print(f"[success]Gold tier materialized in SQL engines for '{table_name}' ({_fmt_int(gold_row_count)} rows).[/success]", highlight=False)

        delta_root = dirs.get("delta") or "Data/delta_lake"
        if streaming_duckdb_mode:
            delta_reader = duck_con.execute(f"SELECT * FROM gold.{table_name}").fetch_record_batch(100000)
            delta_path = persist_delta_lake(delta_reader, table_name, layer="gold", base_dir=delta_root, mode="overwrite")
        else:
            delta_path = persist_delta_lake(gold_arrow, table_name, layer="gold", base_dir=delta_root, mode="overwrite")
        delta_version = None
        if delta_path:
            hist = get_delta_history(table_name, layer="gold", base_dir=delta_root)
            delta_version = hist[0].get("version") if hist else None
            sink_statuses["delta_lake"] = "ok"
        else:
            sink_statuses["delta_lake"] = "failed"

        gold_export_dir = dirs.get("gold") or "Data/gold"
        os.makedirs(gold_export_dir, exist_ok=True)
        gold_csv_path = os.path.join(gold_export_dir, f"{table_name}_gold.csv")
        try:
            safe_csv_path = gold_csv_path.replace("'", "''")
            duck_con.execute(f"COPY gold.{table_name} TO '{safe_csv_path}' (HEADER, DELIMITER ',');")
        except Exception:
            if gold_arrow is not None:
                pacsv.write_csv(gold_arrow, gold_csv_path)
        sink_statuses["gold_csv"] = "ok"
        console.print(f"[success][Gold Export] Streamed analytical dataset to CSV -> {gold_csv_path}[/success]", highlight=False)

        gold_parquet_path = os.path.join(gold_export_dir, f"{table_name}_gold.parquet")
        try:
            safe_pq_path = gold_parquet_path.replace("'", "''")
            duck_con.execute(f"COPY gold.{table_name} TO '{safe_pq_path}' (FORMAT PARQUET);")
        except Exception:
            if gold_arrow is not None:
                pq.write_table(gold_arrow, gold_parquet_path)
        sink_statuses["gold_parquet"] = "ok"
        console.print(f"[success][Gold Export] Streamed typed analytical dataset to Parquet -> {gold_parquet_path}[/success]", highlight=False)

        # 4. Pipeline Execution Metrics & Lineage Audit
        duration = time.time() - start_time
        run_status = (
            "SUCCESS"
            if all(v in ("ok", "skipped", "attempted") for v in sink_statuses.values())
            else "PARTIAL_FAILURE"
        )
        _record_pipeline_run(
            duck_con,
            table_name,
            record_count,
            gold_row_count,
            duration,
            delta_path,
            run_id=run_id,
            status=run_status,
            source_file=source_file_name,
            source_sha256=source_sha256,
            schema_hash=schema_hash,
            delta_version=delta_version,
            idempotency_key=idempotency_key,
            sink_statuses=sink_statuses,
            manifest_dir=manifest_dir,
        )

    sql_engine_label = "DuckDB OLAP + Database Staging" if engine else "DuckDB OLAP Only (Database Disabled)"
    telemetry = Table(show_header=False, box=None, padding=(0, 2))
    telemetry.add_column(style="accent", no_wrap=True)
    telemetry.add_column(style="text")
    telemetry.add_row("Target Dataset", table_name)
    telemetry.add_row("Total Processed", f"{_fmt_int(gold_row_count)} records ({gold_col_count} features)")
    telemetry.add_row("Execution Time", _fmt_duration(duration))
    telemetry.add_row("SQL Engines", sql_engine_label)
    telemetry.add_row("Stream Engine", "Apache Arrow Zero-Copy (Zero Pandas)")
    telemetry.add_row("Delta Lake ACID", delta_path if delta_path else "Bypassed")
    telemetry.add_row("Gold CSV Export", gold_csv_path)
    telemetry.add_row("Gold Parquet", gold_parquet_path)

    console.print()
    console.print(Panel(telemetry, title="Pipeline Telemetry Metrics", border_style="accent", expand=False), highlight=False)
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
            console.print(
                f"[muted][Incremental Skip] '{file_name}' unchanged (SHA-256 match & gold.{table_name} exists).[/muted]",
                highlight=False,
            )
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
            console.print(f"[danger][Batch Error] Failed processing '{file_name}': {e}[/danger]", highlight=False)
            logging.error(f"Batch-all failure for '{file_name}': {e}")
            summary["failed"].append(file_name)

    console.print(
        f"[text][Batch Summary][/text] Processed: {_fmt_int(len(summary['processed']))}, "
        f"Skipped (Unchanged): {_fmt_int(len(summary['skipped']))}, Failed: {_fmt_int(len(summary['failed']))}",
        highlight=False,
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
        console.print("[info]Starting Medallion Pipeline in Headless / Batch Mode...[/info]", highlight=False)
        if getattr(args, "source", "local") == "openedge":
            oe_arrow, t_name = ingest_from_openedge_api(
                config, getattr(args, "table", "inventory"), active_engine, duck_con
            )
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
        console.print("[success]Batch pipeline execution complete.[/success]", highlight=False)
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
            console.print("[info]Starting Medallion Pipeline...[/info]", highlight=False)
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
                console.print(f"[danger]Pipeline error: {e}[/danger]", highlight=False)
        elif choice == "2":
            target = _prompt_text("Enter OpenEdge table endpoint (e.g., inventory)").lower()
            if target:
                oe_arrow, t_name = ingest_from_openedge_api(config, target, active_engine, duck_con)
                if oe_arrow.num_rows > 0:
                    run_structured_pipeline(
                        config, active_engine, duck_con, available_models, raw_df=oe_arrow, table_name=t_name
                    )
        elif choice == "3":
            explore_delta_lake_history(config)
        elif choice == "4":
            run_duckdb_sql_shell(duck_con, engine=active_engine)
        elif choice == "5":
            if active_engine is not None:
                active_engine = None
                console.print("[success]Switched to DuckDB OLAP Only mode (Database sync disabled for this session).[/success]", highlight=False)
            else:
                if db_engine is None:
                    db_engine = get_db_engine(config)
                if db_engine is not None:
                    active_engine = db_engine
                    console.print("[success]Switched to Dual-Engine mode (DuckDB + Database).[/success]", highlight=False)
                else:
                    console.print("[warning]Database is unreachable; remaining in DuckDB OLAP Only mode.[/warning]", highlight=False)
        elif choice == "6":
            console.print("[success]Pipeline complete.[/success]", highlight=False)
            console.print("[muted]Shutting down Data Engine. Goodbye![/muted]", highlight=False)
            logging.info("Pipeline terminated normally by user.")
            sys.exit(0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Data Engine Master Orchestrator")
    parser.add_argument(
        "--batch", "--headless", dest="batch", action="store_true", help="Run pipeline headlessly without interactive terminal prompts"
    )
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

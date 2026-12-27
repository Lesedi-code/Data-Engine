import hashlib
import logging
import os
import re
import time
import openpyxl
import pyarrow as pa
import pyarrow.csv as pacsv

from src.core.database import sync_duckdb_to_postgres


def sanitize_table_name(filename: str) -> str:
    """Sanitize a filename into a valid, unquoted SQL-compatible identifier."""
    base = os.path.splitext(filename)[0].strip().lower()
    cleaned = re.sub(r"[^a-z0-9]+", "_", base).strip("_")
    if not cleaned:
        return "dataset"
    if cleaned[0].isdigit():
        cleaned = f"t_{cleaned}"
    return cleaned


def normalize_column_names(columns: list[str]) -> list[str]:
    """Normalize and deduplicate column identifiers for DuckDB, Postgres, and Delta Lake."""
    seen = {}
    normalized = []
    for raw_col in columns:
        col = re.sub(r"[^a-z0-9]+", "_", str(raw_col).strip().lower()).strip("_")
        if not col:
            col = "col"
        elif col[0].isdigit():
            col = f"c_{col}"

        count = seen.get(col, 0) + 1
        seen[col] = count
        normalized.append(col if count == 1 else f"{col}_{count}")
    return normalized


def _escape_sql_literal(value: str) -> str:
    """Escape single quotes for SQL string literals."""
    return value.replace("'", "''")


def compute_file_sha256(file_path: str, chunk_size: int = 1024 * 1024) -> str:
    """Compute SHA-256 checksum of a file using fixed-size streaming reads."""
    digest = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def _read_excel_to_arrow(file_path: str) -> pa.Table:
    """Stream Excel workbook rows into a PyArrow Table using openpyxl (zero Pandas)."""
    wb = openpyxl.load_workbook(file_path, read_only=True, data_only=True)
    try:
        ws = wb.active
        rows_iter = ws.iter_rows(values_only=True)
        header_row = next(rows_iter, None)
        if not header_row:
            return pa.table({})

        headers = normalize_column_names(
            [str(h) if h is not None else f"col_{idx + 1}" for idx, h in enumerate(header_row)]
        )
        records = []
        num_cols = len(headers)
        for row in rows_iter:
            if row is None or all(cell is None for cell in row):
                continue
            padded = list(row[:num_cols]) + [None] * max(0, num_cols - len(row))
            records.append(dict(zip(headers, padded)))

        return pa.Table.from_pylist(records) if records else pa.table({h: [] for h in headers})
    finally:
        wb.close()


def _capture_csv_rejects(duck_con, table_name: str, config: dict, engine=None) -> int:
    """Persist DuckDB CSV parse rejects into the Bronze quarantine layer if any occurred."""
    try:
        rejects = duck_con.execute("SELECT line, csv_line, error_type, error_message FROM reject_errors").to_arrow_table()
    except Exception:
        return 0

    if rejects.num_rows == 0:
        return 0

    dirs = (config or {}).get("directories", {})
    quarantine_dir = dirs.get("quarantine") or "Data/quarantine"
    os.makedirs(quarantine_dir, exist_ok=True)
    reject_csv = os.path.join(quarantine_dir, f"{table_name}_ingest_rejects.csv")
    pacsv.write_csv(rejects, reject_csv)

    try:
        reject_tbl = f"{table_name}_ingest_rejects"
        duck_con.execute("CREATE SCHEMA IF NOT EXISTS bronze;")
        duck_con.register("temp_ingest_rejects", rejects)
        duck_con.execute(f"CREATE OR REPLACE TABLE bronze.{reject_tbl} AS SELECT * FROM temp_ingest_rejects;")
        duck_con.unregister("temp_ingest_rejects")
        if engine:
            sync_duckdb_to_postgres(duck_con, engine, reject_tbl, schema_name="bronze")
    except Exception as e:
        logging.warning(f"Could not persist CSV ingest rejects for {table_name}: {e}")

    print(f"⚠️ [Bronze CSV Rejects] Captured {rejects.num_rows:,} malformed CSV rows -> {reject_csv}")
    logging.warning(f"Captured {rejects.num_rows:,} malformed CSV rows for {table_name} -> {reject_csv}")
    return rejects.num_rows


def get_discovered_datasets(config: dict) -> dict:
    """Dynamically discovers all structured files in the configured raw dataset folder."""
    dirs = config.get("directories", {})
    raw_root = dirs.get("raw") or "Data/raw"
    struct_dir = os.path.join(raw_root, "Structured_dataset")

    discovered = {}
    if not os.path.exists(struct_dir):
        os.makedirs(struct_dir, exist_ok=True)
        return discovered

    ext_map = {".csv": "CSV", ".json": "JSON", ".parquet": "PARQUET", ".xlsx": "EXCEL", ".xls": "EXCEL"}
    for item in sorted(os.listdir(struct_dir)):
        item_path = os.path.join(struct_dir, item)
        if os.path.isfile(item_path) and not item.startswith("."):
            ext = os.path.splitext(item)[1].lower()
            if ext in ext_map:
                base_key = sanitize_table_name(item)
                key = f"{base_key}_{ext.strip('.')}"
                discovered[key] = {"file_name": item, "file_path": item_path, "format": ext_map[ext]}
    return discovered


def resolve_dataset_key(discovered: dict, dataset_key: str = None) -> str:
    """Resolve a dataset key or filename strictly without silently falling back on mismatches."""
    if not discovered:
        raise FileNotFoundError("No structured files found in 'Data/raw/Structured_dataset/'.")

    if not dataset_key:
        return next(iter(discovered))

    clean_target = dataset_key.strip().lower()
    for k, v in discovered.items():
        fn = v.get("file_name", "").lower()
        sanitized = sanitize_table_name(fn).lower()
        if clean_target in (k.lower(), fn, sanitized):
            return k

    partial_matches = [
        k for k, v in discovered.items()
        if clean_target in k.lower() or clean_target in v.get("file_name", "").lower()
    ]
    if len(partial_matches) == 1:
        return partial_matches[0]
    if len(partial_matches) > 1:
        names = ", ".join(discovered[k]["file_name"] for k in partial_matches)
        raise ValueError(f"Ambiguous dataset selector '{dataset_key}'. Matches: {names}")

    available = ", ".join(v["file_name"] for v in discovered.values())
    raise FileNotFoundError(f"Dataset '{dataset_key}' not found. Available datasets: {available}")


def select_dataset_key(config: dict) -> str:
    """Interactive CLI menu to choose from discovered local datasets."""
    discovered = get_discovered_datasets(config)
    available = list(discovered.keys())
    if not available:
        return None
    if len(available) == 1:
        return available[0]

    print("\n📂 [Structured Dataset] Discovered local files:")
    for idx, key in enumerate(available, 1):
        print(f"   [{idx}] 📄 {discovered[key].get('file_name')} ({discovered[key].get('format')})")

    while True:
        choice = input(f"\nSelect dataset [1-{len(available)}]: ").strip()
        if choice.isdigit() and 1 <= int(choice) <= len(available):
            return available[int(choice) - 1]
        print("Invalid selection. Please try again.")


def load_raw_dataset(config: dict, dataset_key: str, engine, duck_con, return_arrow: bool = True) -> tuple[pa.Table | None, str]:
    """
    High-Performance Out-of-Core Vectorized Ingestion Engine.
    Uses DuckDB C++ streaming readers (Parquet, CSV, JSON) and openpyxl streaming (Excel)
    to extract directly into zero-copy PyArrow buffers with zero Pandas overhead.
    """
    discovered = get_discovered_datasets(config)
    selected_key = resolve_dataset_key(discovered, dataset_key)

    dataset_cfg = discovered[selected_key]
    file_name = dataset_cfg.get("file_name")
    file_path = dataset_cfg.get("file_path")
    file_format = dataset_cfg.get("format")
    table_name = sanitize_table_name(file_name)

    ingestion_cfg = config.get("ingestion", {})
    sample_size = int(ingestion_cfg.get("auto_sniff_sample_size", 100000))
    safe_path = _escape_sql_literal(file_path)

    start_ingest = time.time()
    file_size_mb = os.path.getsize(file_path) / (1024 * 1024) if os.path.exists(file_path) else 0.0

    print(f"\n📦 [BRONZE STREAM] Ingesting '{file_name}' ({file_format.upper()}, {file_size_mb:.2f} MB)...")

    try:
        duck_con.execute("CREATE SCHEMA IF NOT EXISTS bronze;")

        if file_format == "PARQUET":
            duck_con.execute(f"CREATE OR REPLACE TABLE bronze.{table_name} AS SELECT * FROM read_parquet('{safe_path}');")
        elif file_format == "CSV":
            duck_con.execute(
                f"CREATE OR REPLACE TABLE bronze.{table_name} AS "
                f"SELECT * FROM read_csv_auto('{safe_path}', header=True, sample_size={sample_size}, store_rejects=True);"
            )
            _capture_csv_rejects(duck_con, table_name, config, engine=engine)
        elif file_format == "JSON":
            duck_con.execute(f"CREATE OR REPLACE TABLE bronze.{table_name} AS SELECT * FROM read_json_auto('{safe_path}');")
        elif file_format in ["EXCEL", "XLSX", "XLS"]:
            excel_arrow = _read_excel_to_arrow(file_path)
            duck_con.register("temp_excel_arrow", excel_arrow)
            duck_con.execute(f"CREATE OR REPLACE TABLE bronze.{table_name} AS SELECT * FROM temp_excel_arrow;")
            duck_con.unregister("temp_excel_arrow")
        else:
            raise ValueError(f"Unsupported file format: {file_format}")

        total_records = duck_con.execute(f"SELECT COUNT(*) FROM bronze.{table_name}").fetchone()[0]
        ingest_duration = time.time() - start_ingest

        print(f"✔ [DuckDB Bronze] Streamed {total_records:,} records into bronze.{table_name} in {ingest_duration:.2f}s")
        logging.info(f"[DuckDB Bronze] Ingested {total_records:,} records from '{file_name}' in {ingest_duration:.2f}s")

        if engine:
            try:
                sync_duckdb_to_postgres(duck_con, engine, table_name, schema_name="bronze")
            except Exception as e:
                logging.warning(f"PostgreSQL sync failed for bronze.{table_name}: {e}")

        if not return_arrow:
            return None, table_name

        arrow_table = duck_con.execute(f"SELECT * FROM bronze.{table_name}").to_arrow_table()
        return arrow_table, table_name

    except Exception as e:
        print(f"❌ [Ingestion Error] Failed to ingest {file_name}: {e}")
        logging.error(f"Ingestion error for {file_name}: {e}")
        raise

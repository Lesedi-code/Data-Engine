import hashlib
import logging
import os
import re
import duckdb
import humanize
import pyarrow as pa
import pyarrow.csv as pacsv

from src.core.database import _to_arrow_table, persist_data
from src.core.ui import render_gate_panel


def _quote_ident(name: str) -> str:
    """Double-quote a SQL identifier safely for DuckDB."""
    return '"' + str(name).replace('"', '""') + '"'


def _fmt_int(value) -> str:
    try:
        return humanize.intcomma(int(value))
    except (TypeError, ValueError):
        return str(value)


def _render_dq_gate_panel(
    table_name: str,
    initial_count: int,
    null_lines: list[str],
    quarantine_status: str,
    quarantine_count: int,
    applied_cols: list[str],
    final_count: int,
) -> None:
    quarantine_style = "warning" if quarantine_count > 0 else "success"
    result_text = (
        f"✔ Ready for Silver ({_fmt_int(final_count)} rows)"
        if final_count > 0
        else "⚠ All rows quarantined"
    )
    result_style = "success" if final_count > 0 else "warning"

    render_gate_panel(
    f"Data Quality & Audit Gate · {table_name}",
    [
        ("Gate", "Audit & Quarantine", "muted"),
        ("Total Input Records", _fmt_int(initial_count), None),
        ("Null Distribution", "\n".join(null_lines) if null_lines else "None", None),
        ("Quarantine Status", quarantine_status, quarantine_style),
        (
            "Declarative Imputation",
            f"Applied to {', '.join(applied_cols)}" if applied_cols else "None",
            None,
        ),
        ("Gate Result", result_text, result_style),
    ],
    border_style="info" if final_count > 0 else "warning",
)



def run_data_quality_assertions(
    data,
    table_name: str,
    engine=None,
    duck_con=None,
    config: dict = None,
) -> pa.Table:
    """
    Enterprise Data Quality & Dead-Letter Quarantine Gate (Zero Pandas).
    Operates directly on PyArrow buffers and DuckDB vectorized SQL:
- O(1) Arrow bitmap null profiling
- Vectorized empty-row and duplicate detection (exact or primary-key based)
- Declarative YAML imputation rules (if configured)
- Auditable DLQ export to CSV + bronze.<table_name>_quarantine
    """
    logging.info(f"Running Enterprise Data Quality Assertion Gate for '{table_name}'...")

    arrow_table = _to_arrow_table(data)
    initial_count = arrow_table.num_rows
    if initial_count == 0 or arrow_table.num_columns == 0:
        logging.warning(f"DQ Alert: Table '{table_name}' received an empty dataset.")
        return arrow_table

    # 1. Instant Arrow bitmap null profiling
    null_counts = {col_name: arrow_table[col_name].null_count for col_name in arrow_table.column_names}
    null_lines = []
    for col, count in null_counts.items():
        if count > 0:
            pct = (count / initial_count) * 100
            null_lines.append(f"• '{col}': {_fmt_int(count)} nulls ({pct:.1f}%)")
            logging.warning(f"DQ Alert: Column '{col}' contains {count} null values ({pct:.1f}%).")

    dataset_cfg = (config or {}).get("datasets", {}).get(table_name, {})
    quarantine_enabled = dataset_cfg.get("quarantine_enabled", True)
    deduplicate = dataset_cfg.get("deduplicate", True)
    drop_empty = dataset_cfg.get("drop_empty", True)
    primary_key = dataset_cfg.get("primary_key")

    cols = arrow_table.column_names
    quoted_cols = [_quote_ident(c) for c in cols]
    select_cols = ", ".join(quoted_cols)
    all_null_expr = " AND ".join(f"{qc} IS NULL" for qc in quoted_cols) if drop_empty else "FALSE"

    # Use primary_key partition when configured & present (supports raw or normalized names)
    norm_col_map = {
        re.sub(r"[^a-z0-9]+", "_", str(c).strip().lower()).strip("_"): c
        for c in cols
    }
    resolved_pk = (
        primary_key
        if (primary_key and primary_key in cols)
        else (
            norm_col_map.get(re.sub(r"[^a-z0-9]+", "_", str(primary_key).strip().lower()).strip("_"))
            if primary_key
            else None
        )
    )
    if resolved_pk:
        partition_expr = _quote_ident(resolved_pk)
    else:
        partition_expr = select_cols

    dup_condition = (
        f"row_number() OVER (PARTITION BY {partition_expr} ORDER BY __dq_row_id) > 1"
        if deduplicate
        else "FALSE"
    )

    local_con = duck_con if duck_con is not None else duckdb.connect(":memory:")
    owns_con = duck_con is None

    try:
        local_con.register("temp_dq_input", arrow_table)
        try:
            numbered_cte = f"""
                WITH numbered AS (
                    SELECT *, row_number() OVER () AS __dq_row_id
                    FROM temp_dq_input
                ),
                classified AS (
                    SELECT
                        {select_cols},
                        __dq_row_id,
                        CASE
                            WHEN ({all_null_expr}) THEN 'EMPTY_RECORD'
                            WHEN ({dup_condition}) THEN 'DUPLICATE_ROW'
                            ELSE NULL
                        END AS __dq_reason
                    FROM numbered
                )
            """

            cleaned_arrow = local_con.execute(
                numbered_cte
                + f" SELECT {select_cols} FROM classified WHERE __dq_reason IS NULL ORDER BY __dq_row_id"
            ).to_arrow_table()

            quarantine_arrow = local_con.execute(
                numbered_cte
                + f" SELECT {select_cols}, __dq_reason AS quarantine_reason, CURRENT_TIMESTAMP AS quarantined_at "
                + "FROM classified WHERE __dq_reason IS NOT NULL ORDER BY __dq_row_id"
            ).to_arrow_table()
        finally:
            local_con.unregister("temp_dq_input")

        final_count = cleaned_arrow.num_rows
        quarantine_count = quarantine_arrow.num_rows

        # 2. Persist Dead-Letter Queue if anomalies exist
        if quarantine_count > 0 and quarantine_enabled:
            quarantine_table = f"{table_name}_quarantine"
            dirs = (config or {}).get("directories", {})
            quarantine_dir = dirs.get("quarantine") or "Data/quarantine"
            os.makedirs(quarantine_dir, exist_ok=True)
            quarantine_csv = os.path.join(quarantine_dir, f"{quarantine_table}.csv")

            pacsv.write_csv(quarantine_arrow, quarantine_csv)

            if duck_con is not None:
                persist_data(quarantine_arrow, quarantine_table, "bronze", engine, duck_con, if_exists="append")

            quarantine_status = f"{_fmt_int(quarantine_count)} rows diverted to DLQ ({quarantine_csv})"
        elif quarantine_count > 0:
            quarantine_status = f"{_fmt_int(quarantine_count)} filtered (DLQ persistence disabled in config)"
        else:
            quarantine_status = "0 anomalies detected. All records intact."

        # 3. Apply declarative config-driven imputation rules if configured
        imputation_rules = dataset_cfg.get("imputation", {})
        applied_cols = []
        if imputation_rules and final_count > 0:
            normalized_rules = {
                re.sub(r"[^a-z0-9]+", "_", str(k).strip().lower()).strip("_"): v
                for k, v in imputation_rules.items()
            }
            select_exprs = []
            for col in cleaned_arrow.column_names:
                norm_col = re.sub(r"[^a-z0-9]+", "_", str(col).strip().lower()).strip("_")
                rule_val = imputation_rules.get(col, normalized_rules.get(norm_col))
                if rule_val is not None:
                    qcol = _quote_ident(col)
                    if isinstance(rule_val, (int, float)) and not isinstance(rule_val, bool):
                        select_exprs.append(f"COALESCE({qcol}, {rule_val}) AS {qcol}")
                    else:
                        escaped = str(rule_val).replace("'", "''")
                        select_exprs.append(f"COALESCE(CAST({qcol} AS VARCHAR), '{escaped}') AS {qcol}")
                    applied_cols.append(col)
                else:
                    select_exprs.append(_quote_ident(col))

            if applied_cols:
                local_con.register("temp_impute_input", cleaned_arrow)
                try:
                    cleaned_arrow = local_con.execute(
                        f"SELECT {', '.join(select_exprs)} FROM temp_impute_input"
                    ).to_arrow_table()
                finally:
                    local_con.unregister("temp_impute_input")
                logging.info(f"Applied config imputation rules on {table_name}: {applied_cols}")

        _render_dq_gate_panel(
            table_name=table_name,
            initial_count=initial_count,
            null_lines=null_lines,
            quarantine_status=quarantine_status,
            quarantine_count=quarantine_count,
            applied_cols=applied_cols,
            final_count=final_count,
        )

        logging.info(
            f"DQ Gate completed. Initial: {initial_count}, Cleaned: {final_count}, Quarantined: {quarantine_count}"
        )
        return cleaned_arrow
    finally:
        if owns_con:
            local_con.close()


def compute_schema_hash(arrow_table: pa.Table) -> str:
    """Return a deterministic SHA-256 hash of column names and Arrow types for lineage/drift tracking."""
    sig = "|".join(f"{field.name}:{field.type}" for field in arrow_table.schema)
    return hashlib.sha256(sig.encode("utf-8")).hexdigest()[:16]


def validate_gold_contract(
    arrow_table: pa.Table,
    table_name: str,
    config: dict = None,
) -> tuple[bool, list[str], str]:
    """
    Schema-Contract Gate before Gold promotion (Zero Pandas).
    Checks config-driven contract rules (`datasets.<name>.contract`):
      - required_columns: list of column names that must exist
      - non_null_columns: list of column names that must have 0 nulls
      - min_rows: minimum row count required (default 1)
    Returns (passed, reasons, schema_hash).
    """
    schema_hash = compute_schema_hash(arrow_table)
    dataset_cfg = (config or {}).get("datasets", {}).get(table_name, {})
    contract = dataset_cfg.get("contract") or {}

    reasons = []
    min_rows = int(contract.get("min_rows", 1))
    if arrow_table.num_rows < min_rows:
        reasons.append(f"row count {arrow_table.num_rows} < min_rows {min_rows}")

    col_set = set(arrow_table.column_names)
    required_cols = contract.get("required_columns") or []
    missing_cols = [c for c in required_cols if c not in col_set]
    if missing_cols:
        reasons.append(f"missing required columns: {missing_cols}")

    non_null_cols = contract.get("non_null_columns") or []
    for col in non_null_cols:
        if col in col_set and arrow_table[col].null_count > 0:
            reasons.append(f"non-null column '{col}' contains {arrow_table[col].null_count} nulls")

    passed = len(reasons) == 0
    if passed:
        logging.info(f"[Contract Gate] Passed for '{table_name}' (schema_hash={schema_hash}, rows={arrow_table.num_rows})")
    else:
        logging.error(f"[Contract Gate] FAILED for '{table_name}': {'; '.join(reasons)}")

    return passed, reasons, schema_hash


def validate_gold_contract_duckdb(
    duck_con,
    table_name: str,
    schema_name: str = "silver",
    config: dict = None,
) -> tuple[bool, list[str], str, int, int]:
    """
    Out-of-core Schema-Contract Gate evaluated directly in DuckDB SQL (zero full-table RAM).
    Returns (passed, reasons, schema_hash, row_count, col_count).
    """
    empty_arrow = duck_con.execute(f"SELECT * FROM {schema_name}.{table_name} LIMIT 0").to_arrow_table()
    schema_hash = compute_schema_hash(empty_arrow)
    col_names = empty_arrow.column_names
    col_set = set(col_names)
    row_count = duck_con.execute(f"SELECT COUNT(*) FROM {schema_name}.{table_name}").fetchone()[0]

    dataset_cfg = (config or {}).get("datasets", {}).get(table_name, {})
    contract = dataset_cfg.get("contract") or {}

    reasons = []
    min_rows = int(contract.get("min_rows", 1))
    if row_count < min_rows:
        reasons.append(f"row count {row_count} < min_rows {min_rows}")

    required_cols = contract.get("required_columns") or []
    missing_cols = [c for c in required_cols if c not in col_set]
    if missing_cols:
        reasons.append(f"missing required columns: {missing_cols}")

    non_null_cols = [c for c in (contract.get("non_null_columns") or []) if c in col_set]
    if non_null_cols:
        null_checks = ", ".join(
            f"SUM(CASE WHEN {_quote_ident(c)} IS NULL THEN 1 ELSE 0 END)" for c in non_null_cols
        )
        null_counts = duck_con.execute(f"SELECT {null_checks} FROM {schema_name}.{table_name}").fetchone()
        for col, n_cnt in zip(non_null_cols, null_counts):
            if n_cnt and n_cnt > 0:
                reasons.append(f"non-null column '{col}' contains {n_cnt} nulls")

    passed = len(reasons) == 0
    if passed:
        logging.info(f"[Contract Gate] Passed for '{table_name}' (schema_hash={schema_hash}, rows={row_count})")
    else:
        logging.error(f"[Contract Gate] FAILED for '{table_name}': {'; '.join(reasons)}")
    return passed, reasons, schema_hash, row_count, len(col_names)


def run_duckdb_quality_assertions(
    duck_con,
    table_name: str,
    engine=None,
    config: dict = None,
) -> int:
    """
    Out-of-core DuckDB-native Data Quality & Quarantine Gate for large datasets.
    Runs null profiling, empty/duplicate quarantine, and YAML imputation directly in DuckDB
    into `bronze.<table_name>_clean` without materializing the dataset into Python RAM.
    Returns the cleaned row count.
    """
    logging.info(f"Running Out-of-Core DuckDB DQ Gate for 'bronze.{table_name}'...")
    schema_arrow = duck_con.execute(f"SELECT * FROM bronze.{table_name} LIMIT 0").to_arrow_table()
    cols = schema_arrow.column_names
    initial_count = duck_con.execute(f"SELECT COUNT(*) FROM bronze.{table_name}").fetchone()[0]
    if initial_count == 0 or not cols:
        return 0

    quoted_cols = [_quote_ident(c) for c in cols]
    null_exprs = ", ".join(f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END)" for qc in quoted_cols)
    null_row = duck_con.execute(f"SELECT {null_exprs} FROM bronze.{table_name}").fetchone()
    null_lines = []
    for col, count in zip(cols, null_row):
        if count and count > 0:
            pct = (count / initial_count) * 100
            null_lines.append(f"• '{col}': {_fmt_int(count)} nulls ({pct:.1f}%)")

    dataset_cfg = (config or {}).get("datasets", {}).get(table_name, {})
    quarantine_enabled = dataset_cfg.get("quarantine_enabled", True)
    deduplicate = dataset_cfg.get("deduplicate", True)
    drop_empty = dataset_cfg.get("drop_empty", True)
    primary_key = dataset_cfg.get("primary_key")

    select_cols = ", ".join(quoted_cols)
    all_null_expr = " AND ".join(f"{qc} IS NULL" for qc in quoted_cols) if drop_empty else "FALSE"

    norm_col_map = {
        re.sub(r"[^a-z0-9]+", "_", str(c).strip().lower()).strip("_"): c
        for c in cols
    }
    resolved_pk = (
        primary_key
        if (primary_key and primary_key in cols)
        else (
            norm_col_map.get(re.sub(r"[^a-z0-9]+", "_", str(primary_key).strip().lower()).strip("_"))
            if primary_key
            else None
        )
    )
    partition_expr = _quote_ident(resolved_pk) if resolved_pk else select_cols
    dup_condition = f"row_number() OVER (PARTITION BY {partition_expr}) > 1" if deduplicate else "FALSE"

    classified_sql = f"""
        SELECT
            {select_cols},
            CASE
                WHEN ({all_null_expr}) THEN 'EMPTY_RECORD'
                WHEN ({dup_condition}) THEN 'DUPLICATE_ROW'
                ELSE NULL
            END AS __dq_reason
        FROM bronze.{table_name}
    """

    imputation_rules = dataset_cfg.get("imputation", {})
    applied_cols = []
    if imputation_rules:
        normalized_rules = {
            re.sub(r"[^a-z0-9]+", "_", str(k).strip().lower()).strip("_"): v
            for k, v in imputation_rules.items()
        }
        clean_select_exprs = []
        for col in cols:
            norm_col = re.sub(r"[^a-z0-9]+", "_", str(col).strip().lower()).strip("_")
            rule_val = imputation_rules.get(col, normalized_rules.get(norm_col))
            qcol = _quote_ident(col)
            if rule_val is not None:
                if isinstance(rule_val, (int, float)) and not isinstance(rule_val, bool):
                    clean_select_exprs.append(f"COALESCE({qcol}, {rule_val}) AS {qcol}")
                else:
                    escaped = str(rule_val).replace("'", "''")
                    clean_select_exprs.append(f"COALESCE(CAST({qcol} AS VARCHAR), '{escaped}') AS {qcol}")
                applied_cols.append(col)
            else:
                clean_select_exprs.append(qcol)
        clean_proj = ", ".join(clean_select_exprs)
    else:
        clean_proj = select_cols

    duck_con.execute(
        f"CREATE OR REPLACE TABLE bronze.{table_name}_clean AS "
        f"SELECT {clean_proj} FROM ({classified_sql}) WHERE __dq_reason IS NULL;"
    )
    final_count = duck_con.execute(f"SELECT COUNT(*) FROM bronze.{table_name}_clean").fetchone()[0]
    quarantine_count = max(0, initial_count - final_count)

    if quarantine_count > 0 and quarantine_enabled:
        quarantine_table = f"{table_name}_quarantine"
        dirs = (config or {}).get("directories", {})
        quarantine_dir = dirs.get("quarantine") or "Data/quarantine"
        os.makedirs(quarantine_dir, exist_ok=True)
        quarantine_csv = os.path.join(quarantine_dir, f"{quarantine_table}.csv").replace("'", "''")
        duck_con.execute(
            f"CREATE OR REPLACE TABLE bronze.{quarantine_table} AS "
            f"SELECT {select_cols}, __dq_reason AS quarantine_reason, CURRENT_TIMESTAMP AS quarantined_at "
            f"FROM ({classified_sql}) WHERE __dq_reason IS NOT NULL;"
        )
        duck_con.execute(f"COPY bronze.{quarantine_table} TO '{quarantine_csv}' (HEADER, DELIMITER ',');")
        quarantine_status = f"{_fmt_int(quarantine_count)} rows diverted to DLQ ({quarantine_csv})"
    elif quarantine_count > 0:
        quarantine_status = f"{_fmt_int(quarantine_count)} filtered (DLQ persistence disabled in config)"
    else:
        quarantine_status = "0 anomalies detected. All records intact."

    _render_dq_gate_panel(
        table_name=table_name,
        initial_count=initial_count,
        null_lines=null_lines,
        quarantine_status=quarantine_status,
        quarantine_count=quarantine_count,
        applied_cols=applied_cols,
        final_count=final_count,
    )
    return final_count

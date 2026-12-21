import logging
import os
import re
import duckdb
import humanize
import pyarrow as pa
import pyarrow.csv as pacsv
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from src.core.database import _to_arrow_table, persist_data

console = Console()


def _quote_ident(name: str) -> str:
    """Double-quote a SQL identifier safely for DuckDB."""
    return '"' + str(name).replace('"', '""') + '"'


def _fmt_int(value) -> str:
    try:
        return humanize.intcomma(int(value))
    except (TypeError, ValueError):
        return str(value)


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
        else (norm_col_map.get(re.sub(r"[^a-z0-9]+", "_", str(primary_key).strip().lower()).strip("_")) if primary_key else None)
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
        quarantine_csv = None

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

        grid = Table.grid(padding=(0, 2))
        grid.add_column(style="bold cyan", no_wrap=True)
        grid.add_column()
        grid.add_row("Total Input Records", _fmt_int(initial_count))
        grid.add_row("Null Distribution", "\n".join(null_lines) if null_lines else "None")
        grid.add_row("Quarantine Status", quarantine_status)
        grid.add_row(
            "Declarative Imputation",
            f"Applied to {', '.join(applied_cols)}" if applied_cols else "None",
        )
        grid.add_row(
            "Gate Result",
            f"[green]✔ Ready for Silver ({_fmt_int(final_count)} rows)[/green]"
            if final_count > 0
            else "[yellow]⚠ All rows quarantined[/yellow]",
        )

        console.print()
        console.print(
            Panel(
                grid,
                title=f"🛡️ Data Quality & Audit Gate · {table_name}",
                border_style="cyan" if final_count > 0 else "yellow",
                expand=False,
            )
        )
        console.print()

        logging.info(
            f"DQ Gate completed. Initial: {initial_count}, Cleaned: {final_count}, Quarantined: {quarantine_count}"
        )
        return cleaned_arrow
    finally:
        if owns_con:
            local_con.close()
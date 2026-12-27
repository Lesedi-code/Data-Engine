import re
import requests
import pyarrow as pa
from tabulate import tabulate
from src.core.ui import console

from src.core.database import sync_duckdb_to_postgres
from src.transformations.safety import _strip_sql_comments, validate_ai_sql_safety
from src.transformations.self_healing import _is_read_query, execute_sql_with_self_healing

_DIRTY_TOKENS_UPPER = ("''", "'ERROR'", "'UNKNOWN'", "'N/A'", "'NA'", "'NONE'", "'NULL'")


def format_arrow_preview(arrow_table: pa.Table, max_rows: int = 15) -> str:
    """Format a bounded PyArrow slice for terminal display without loading full tables into Pandas."""
    if arrow_table.num_rows == 0 or arrow_table.num_columns == 0:
        return "(empty)"
    sliced = arrow_table.slice(0, max_rows)
    return tabulate(sliced.to_pylist(), headers="keys", tablefmt="plain")


def _build_distinct_value_hints(duck_con, schema: str, table_name: str, schema_rows: list) -> str:
    """Collect up to 10 distinct values per text column so LLMs see exact casing/tokens."""
    hints = []
    for row in schema_rows:
        col_name = row["column_name"]
        col_type = str(row["column_type"]).upper()
        if any(t in col_type for t in ("VARCHAR", "TEXT", "STRING")):
            qcol = '"' + col_name.replace('"', '""') + '"'
            try:
                vals = duck_con.execute(
                    f"SELECT DISTINCT {qcol} FROM {schema}.{table_name} LIMIT 10"
                ).fetchall()
                sample_vals = [repr(v[0]) for v in vals]
                hints.append(f"- {col_name}: [{', '.join(sample_vals)}]")
            except Exception:
                pass
    return "\n".join(hints) if hints else "No text value hints available."


def build_silver_clean_sql(duck_con, schema: str, table_name: str) -> str:
    """Generate a DuckDB SQL statement that trims strings and nullifies dirty placeholders across text columns."""
    schema_rows = duck_con.execute(f"DESCRIBE {schema}.{table_name}").to_arrow_table().to_pylist()
    projections = []
    tokens = ", ".join(_DIRTY_TOKENS_UPPER)
    for row in schema_rows:
        col = row["column_name"]
        qcol = '"' + col.replace('"', '""') + '"'
        col_type = str(row["column_type"]).upper()
        if any(t in col_type for t in ("VARCHAR", "TEXT", "STRING")):
            projections.append(
                f"CASE WHEN UPPER(TRIM({qcol})) IN ({tokens}) THEN NULL ELSE TRIM({qcol}) END AS {qcol}"
            )
        else:
            projections.append(qcol)
    return f"CREATE OR REPLACE TABLE {schema}.{table_name} AS SELECT {', '.join(projections)} FROM {schema}.{table_name};"


def build_silver_dedup_sql(schema: str, table_name: str, key_col: str = None) -> str:
    """Generate a DuckDB SQL statement that deduplicates the active table by key column or full row."""
    if key_col:
        qkey = '"' + key_col.strip().replace('"', '""') + '"'
        return (
            f"CREATE OR REPLACE TABLE {schema}.{table_name} AS "
            f"SELECT * EXCLUDE (__rn) FROM ("
            f"SELECT *, ROW_NUMBER() OVER (PARTITION BY {qkey}) AS __rn FROM {schema}.{table_name} WHERE {qkey} IS NOT NULL"
            f") WHERE __rn = 1;"
        )
    return f"CREATE OR REPLACE TABLE {schema}.{table_name} AS SELECT DISTINCT * FROM {schema}.{table_name};"


def execute_direct_duckdb_sql(
    sql_query: str,
    duck_con,
    engine=None,
    table_name: str = None,
    schema: str = "silver",
) -> tuple[pa.Table, bool, str]:
    """
    Execute user-authored DuckDB SQL with Bronze immutability guardrails.
    When `table_name` is set (Silver gate), applies full target confinement via validate_ai_sql_safety.
    When `table_name` is None (global Explorer), allows reads across all schemas and writes outside Bronze.
    """
    clean = _strip_sql_comments(sql_query)
    if not clean:
        return pa.table({}), True, "Comment/empty input ignored."

    if table_name:
        is_safe, reason = validate_ai_sql_safety(sql_query, table_name, target_schema=schema)
        if not is_safe:
            return pa.table({}), False, f"Safety Shield Blocked: {reason}"
    else:
        upper = clean.upper()
        without_literals = re.sub(r"'[^']*'", "''", upper).rstrip().rstrip(";")
        if ";" in without_literals:
            return pa.table({}), False, "Multi-statement SQL is prohibited."
        if re.search(
            r"\b(DROP|DELETE|UPDATE|ALTER|INSERT|TRUNCATE|CREATE|MERGE)\s+(?:OR\s+REPLACE\s+)?(?:TABLE\s+)?(?:SCHEMA\s+)?(?:FROM\s+)?(?:INTO\s+)?BRONZE\b",
            upper,
        ):
            return pa.table({}), False, "Security Violation: Bronze schema is immutable."

    try:
        is_read = _is_read_query(sql_query)
        result_arrow = duck_con.execute(clean).to_arrow_table()
        if not is_read and table_name:
            sync_duckdb_to_postgres(duck_con, engine, table_name, schema_name=schema)
            result_arrow = duck_con.execute(f"SELECT * FROM {schema}.{table_name} LIMIT 15").to_arrow_table()
        return result_arrow, True, "OK"
    except Exception as e:
        return pa.table({}), False, str(e)


def _print_active_columns(duck_con, schema: str, table_name: str):
    """Display exact column names and types for the active table."""
    try:
        desc = duck_con.execute(f"DESCRIBE {schema}.{table_name}").to_arrow_table()
        cols = [f"{r['column_name']} ({r['column_type']})" for r in desc.to_pylist()]
        print(f"📋 Active columns in {schema}.{table_name}: {', '.join(cols)}")
    except Exception:
        pass


def run_duckdb_sql_shell(duck_con, engine=None, table_name: str = None, schema: str = "silver"):
    """Interactive DuckDB SQL shell with multi-line buffering and quick Silver helpers (works without Ollama/Postgres)."""
    scope_label = f"{schema}.{table_name}" if table_name else "bronze / silver / gold"
    print(f"\n🦆 [Direct DuckDB SQL Shell — Scope: {scope_label}]")
    if table_name:
        _print_active_columns(duck_con, schema, table_name)
        print("Shortcuts: '.preview' | '.profile' | '.columns' | '.clean' (nullify ERROR/UNKNOWN/'') | '.dedup [col]' | '.done'")
    else:
        print("Shortcuts: '.tables' | '.preview' | '.done' (or write any SQL ending with ';')")
    print("Tip: Multi-line SQL is supported — end your query with ';' (or press Enter on a blank line to run).\n")

    sql_starters = ("SELECT", "WITH", "CREATE", "UPDATE", "DELETE", "INSERT", "ALTER", "SUMMARIZE", "DESCRIBE", "SHOW")

    while True:
        try:
            raw_input = input(f"[DuckDB | {scope_label}] > ").strip()
        except (KeyboardInterrupt, EOFError):
            print("\nExiting DuckDB SQL Shell...")
            break

        if not raw_input or raw_input.startswith("--"):
            continue

        cmd = raw_input.lower()
        if cmd in (".done", "done", "exit", "quit", "back", ".exit", ".quit"):
            print("Exiting DuckDB SQL Shell...")
            break
        if cmd == ".tables":
            tbls = duck_con.execute(
                """
                SELECT table_schema AS schema, table_name
                FROM information_schema.tables
                WHERE table_schema IN ('bronze', 'silver', 'gold', 'main')
                ORDER BY table_schema, table_name
                """
            ).to_arrow_table()
            print(f"\n{format_arrow_preview(tbls, max_rows=50)}\n")
            continue
        if cmd in (".schema", ".describe", ".columns"):
            if not table_name:
                print("ℹ️ Specify a table, e.g.: DESCRIBE gold.dirty_cafe_sales;")
                continue
            desc = duck_con.execute(f"DESCRIBE {schema}.{table_name}").to_arrow_table()
            print(f"\n{format_arrow_preview(desc, max_rows=100)}\n")
            continue
        if cmd == ".preview":
            if not table_name:
                print("ℹ️ Specify a query, e.g.: SELECT * FROM bronze.dirty_cafe_sales LIMIT 15;")
                continue
            prev = duck_con.execute(f"SELECT * FROM {schema}.{table_name} LIMIT 15").to_arrow_table()
            print(f"\n{format_arrow_preview(prev, max_rows=15)}\n")
            continue
        if cmd == ".profile":
            if not table_name:
                print("ℹ️ Specify a table, e.g.: SUMMARIZE SELECT * FROM gold.dirty_cafe_sales;")
                continue
            prof = duck_con.execute(f"SUMMARIZE SELECT * FROM {schema}.{table_name}").to_arrow_table()
            print(f"\n📊 Column Profile ({schema}.{table_name}):\n{format_arrow_preview(prof, max_rows=100)}\n")
            continue
        if cmd == ".clean":
            if not table_name:
                print("ℹ️ '.clean' is available inside the Silver Transformation Gate.")
                continue
            sql_buf = build_silver_clean_sql(duck_con, schema, table_name)
            print(f"⚙️ [Auto-Clean SQL]:\n{sql_buf}")
            result_arrow, ok, msg = execute_direct_duckdb_sql(
                sql_buf, duck_con, engine=engine, table_name=table_name, schema=schema
            )
            if ok:
                print(f"\n📊 Updated Table Preview (Top 15):\n{format_arrow_preview(result_arrow, max_rows=15)}\n")
            else:
                print(f"❌ [DuckDB Error] {msg}\n")
            continue
        if cmd.startswith(".dedup"):
            if not table_name:
                print("ℹ️ '.dedup' is available inside the Silver Transformation Gate.")
                continue
            parts = raw_input.split(maxsplit=1)
            key_col = parts[1].strip() if len(parts) > 1 else None
            sql_buf = build_silver_dedup_sql(schema, table_name, key_col=key_col)
            print(f"⚙️ [Auto-Dedup SQL]:\n{sql_buf}")
            result_arrow, ok, msg = execute_direct_duckdb_sql(
                sql_buf, duck_con, engine=engine, table_name=table_name, schema=schema
            )
            if ok:
                print(f"\n📊 Updated Table Preview (Top 15):\n{format_arrow_preview(result_arrow, max_rows=15)}\n")
            else:
                print(f"❌ [DuckDB Error] {msg}\n")
            continue

        # Multi-line SQL buffering: collect lines until ';' or blank Enter line
        lines = [raw_input]
        stripped_start = _strip_sql_comments(raw_input).upper()
        if not raw_input.endswith(";") and any(stripped_start.startswith(k) for k in sql_starters):
            while True:
                try:
                    cont = input("... ").strip()
                except (KeyboardInterrupt, EOFError):
                    break
                if not cont:
                    break
                if cont.startswith("--"):
                    continue
                lines.append(cont)
                if cont.endswith(";"):
                    break

        sql_buf = "\n".join(lines)
        result_arrow, ok, msg = execute_direct_duckdb_sql(
            sql_buf, duck_con, engine=engine, table_name=table_name, schema=schema
        )
        if not ok:
            print(f"❌ [DuckDB Error] {msg}\n")
            continue

        total_rows = result_arrow.num_rows
        if total_rows > 0:
            note = (
                "Updated Table Preview (Top 15)"
                if (not _is_read_query(sql_buf) and table_name)
                else f"Query Results ({total_rows:,} rows)"
            )
            print(f"\n📊 {note}:\n{format_arrow_preview(result_arrow, max_rows=15)}\n")
        elif msg == "OK":
            print("✔ Query executed (0 rows returned).\n")


def get_available_ollama_models() -> list:
    """Queries Ollama HTTP API endpoint to discover installed local LLMs."""
    try:
        response = requests.get("http://localhost:11434/api/tags", timeout=2)
        if response.status_code == 200:
            models_data = response.json().get("models", [])
            return [m["name"] for m in models_data]
    except Exception:
        return []
    return []


def check_ollama_service() -> list:
    """Verifies whether the local Ollama LLM service daemon is active."""
    console.print("[muted][Ollama] Checking local AI service availability...[/muted]", highlight=False)
    models = get_available_ollama_models()
    if models:
        model_list = ", ".join(models)
        console.print(
            f"[success]✔ [Ollama] Local AI Service Active.[/success] Found {len(models)} model(s): {model_list}",
            highlight=False,
        )
    else:
        console.print(
            "[warning]⚠ [Ollama] Warning: Service is not active. AI transformation gates will be disabled.[/warning]",
            highlight=False,
        )
    return models

def select_llm_model(available_models: list) -> str:
    """Interactive prompt for user to choose Ollama LLM, Direct DuckDB SQL Shell, or Skip."""
    print("\n🛠️ [Silver Transformation Mode]")
    for idx, model_name in enumerate(available_models, 1):
        print(f"   [{idx}] 🧠 Ollama AI Chat ({model_name})")

    duck_idx = len(available_models) + 1
    skip_idx = len(available_models) + 2
    print(f"   [{duck_idx}] 🦆 Direct DuckDB SQL Shell (Manual SQL & Quick Helpers — No LLM required)")
    print(f"   [{skip_idx}] ⏭️ Skip Transformations (Proceed to Silver Review / Gold)")

    while True:
        choice = input(f"\nSelect option [1-{skip_idx}]: ").strip()
        if choice.isdigit():
            val = int(choice)
            if 1 <= val <= len(available_models):
                selected = available_models[val - 1]
                print(f"✔ Selected model: {selected}")
                return selected
            elif val == duck_idx:
                print("✔ Entering Direct DuckDB SQL Shell.")
                return "__DUCKDB_SQL__"
            elif val == skip_idx:
                print("✔ Skipping transformations.")
                return None
        elif choice.lower() in ["duck", "duckdb", "sql"]:
            print("✔ Entering Direct DuckDB SQL Shell.")
            return "__DUCKDB_SQL__"
        elif choice.lower() in ["exit", "skip", "done", ".done", "none"]:
            print("✔ Skipping transformations.")
            return None
        print(f"Invalid selection. Please choose a number between 1 and {skip_idx}.")


def ask_model_with_sql(
    prompt_context: str,
    duck_con,
    engine,
    table_name: str,
    schema: str = "silver",
    model: str = "gemma4:e4b",
    max_retries: int = 2,
    timeout_seconds: int = 60,
):
    """Maintains an interactive conversational chat loop with Ollama for SQL transformations (zero Pandas)."""
    try:
        schema_rows = duck_con.execute(f"DESCRIBE {schema}.{table_name}").to_arrow_table().to_pylist()
        sample_arrow = duck_con.execute(f"SELECT * FROM {schema}.{table_name} LIMIT 5").to_arrow_table()
        columns_info = "\n".join(f"- {row['column_name']} ({row['column_type']})" for row in schema_rows)
        sample_str = format_arrow_preview(sample_arrow, max_rows=5)
        distinct_hints = _build_distinct_value_hints(duck_con, schema, table_name, schema_rows)
    except Exception as e:
        columns_info = f"Error retrieving schema: {e}"
        sample_str = "No sample available."
        distinct_hints = ""

    system_prompt = (
        f"You are an expert DuckDB data engineer operating on table '{schema}.{table_name}'.\n\n"
        f"AVAILABLE SCHEMA (Use ONLY these exact column names):\n{columns_info}\n\n"
        f"SAMPLE RECORDS (First 5 rows):\n{sample_str}\n\n"
        f"DISTINCT SAMPLE VALUES IN TEXT COLUMNS (Watch exact casing like 'UNKNOWN', 'Unknown', 'ERROR', ''):\n{distinct_hints}\n\n"
        f"STRICT EXECUTION RULES:\n"
        f"1. PHYSICAL TARGET: Always output a physical table mutation: `CREATE OR REPLACE TABLE {schema}.{table_name} AS ...`\n"
        f"2. PRESERVE ALL COLUMNS: Keep all columns unless explicitly asked to drop one.\n"
        f"3. CASE-INSENSITIVE MATCHING FOR DIRTY STRINGS: When replacing 'Unknown'/missing/blank values, match `UPPER(TRIM(CAST(col AS VARCHAR))) IN ('UNKNOWN', 'ERROR', 'N/A', '')` or `col IS NULL` as appropriate, based on the distinct values above.\n"
        f"4. SAFE TYPE CASTING: Use `TRY_CAST(...)` and preserve exact column names.\n\n"
        f"Return your response in this exact format:\n"
        f"SQL: <your sql query here>\n"
        f"EXPLANATION: <brief explanation>\n"
    )

    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": f"Table Context: {prompt_context}. Let's begin."},
    ]

    print(f"\n💬 [Interactive Chat Mode Activated with {model}]")
    print("Type your transformation requests, '.preview' to inspect current table, or 'done' / '.done' to finish.\n")

    while True:
        user_query = input(f"[{schema} | {model}] 👤 You: ").strip()
        if not user_query:
            continue
        if user_query.lower() in ["done", ".done", "exit", ".exit", "quit", ".quit", "back", ".back"]:
            print("Exiting AI Chat session...")
            break
        if user_query.lower() in [".preview", "inspect"]:
            prev = duck_con.execute(f"SELECT * FROM {schema}.{table_name} LIMIT 15").to_arrow_table()
            print(f"\n📊 Current {schema}.{table_name} Preview:\n{format_arrow_preview(prev, max_rows=15)}\n")
            continue

        messages.append({"role": "user", "content": user_query})
        print("\n🤖 [AI ASSISTANT] Thinking...", flush=True)
        try:
            response = requests.post(
                "http://localhost:11434/api/chat",
                json={"model": model, "messages": messages, "stream": False},
                timeout=timeout_seconds,
            )
            ai_message = (
                response.json().get("message", {}).get("content", "No response received.")
                if response.status_code == 200
                else f"[ERROR] Ollama status code {response.status_code}"
            )
        except Exception as e:
            ai_message = f"[ERROR] Could not reach local Ollama server: {e}"

        # Strip leaked model control/channel tokens (e.g. Gemma '<channel|>' artifacts)
        ai_message = re.split(r"<\|?channel\|?>", ai_message, maxsplit=1)[0].strip()

        print(f"\n--- AI Response ({model}) ---\n{ai_message}\n----------------------")
        messages.append({"role": "assistant", "content": ai_message})

        if "SQL:" in ai_message:
            sql_match = re.search(r"SQL:\s*(.*?)(?=\nEXPLANATION:|$)", ai_message, re.DOTALL | re.IGNORECASE)
            sql_query = sql_match.group(1).replace("```sql", "").replace("```", "").strip() if sql_match else ""

            if sql_query and not sql_query.upper().startswith("SELECT 1"):
                result_arrow, success, _ = execute_sql_with_self_healing(
                    sql_query,
                    duck_con,
                    engine,
                    table_name,
                    schema,
                    model,
                    messages,
                    max_retries=max_retries,
                    timeout_seconds=timeout_seconds,
                )
                if success:
                    total_rows = duck_con.execute(f"SELECT COUNT(*) FROM {schema}.{table_name}").fetchone()[0]
                    if result_arrow.num_rows > 0:
                        preview_str = format_arrow_preview(result_arrow, max_rows=15)
                        print(f"\n📊 Updated '{schema}.{table_name}' Preview (15 of {total_rows:,} rows):\n{preview_str}\n")
                        messages.append(
                            {
                                "role": "system",
                                "content": f"Table updated ({total_rows:,} rows).\nPreview:\n{preview_str}",
                            }
                        )
                    else:
                        print(f"\n✔ Query executed successfully ({total_rows:,} rows in {schema}.{table_name}).")
                        messages.append({"role": "system", "content": "Mutation successful. Table updated."})
                else:
                    error_notice = "Failed to execute or repair AI query. Please rephrase your instructions."
                    print(f"⚠️ {error_notice}")
                    messages.append({"role": "system", "content": error_notice})

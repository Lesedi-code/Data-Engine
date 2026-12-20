import logging
import re
import requests
import pyarrow as pa

from src.core.database import sync_duckdb_to_postgres
from src.transformations.safety import _strip_sql_comments, validate_ai_sql_safety


def _is_read_query(sql: str) -> bool:
    stripped = _strip_sql_comments(sql).upper()
    return bool(re.match(r"^(SELECT|WITH|DESCRIBE|SHOW|SUMMARIZE)\b", stripped))


def execute_sql_with_self_healing(
    initial_sql: str,
    duck_con,
    engine,
    table_name: str,
    schema: str,
    model: str,
    messages: list,
    max_retries: int = 2,
    timeout_seconds: int = 60,
) -> tuple[pa.Table, bool, str]:
    """
    Self-Healing SQL Execution Loop (Zero Pandas):
    Executes AI SQL against DuckDB returning a PyArrow Table. On compilation/runtime error,
    feeds the DuckDB error trace back to Ollama for automated repair.
    For table mutations, returns a preview slice of the updated target table rather than DuckDB's Count(1) row.
    """
    current_sql = initial_sql
    attempts = 0

    while attempts <= max_retries:
        is_safe, reason = validate_ai_sql_safety(current_sql, table_name, target_schema=schema)
        if not is_safe:
            print(f"🛑 [AI Safety Shield Blocked Query]: {reason}")
            logging.warning(f"[AI Safety Block] Query: {current_sql} | Reason: {reason}")
            return pa.table({}), False, current_sql

        try:
            print(f"🔍 [AI-SQL] Executing query (Attempt {attempts + 1}):\n{current_sql}")
            is_read = _is_read_query(current_sql)
            result_arrow = duck_con.execute(current_sql).to_arrow_table()

            if not is_read:
                sync_duckdb_to_postgres(duck_con, engine, table_name, schema_name=schema)
                # Fetch updated target table preview so user immediately verifies the mutation
                result_arrow = duck_con.execute(f"SELECT * FROM {schema}.{table_name} LIMIT 15").to_arrow_table()

            if attempts > 0:
                print(f"✨ [Self-Healing Success] Ollama auto-corrected the SQL query on attempt {attempts + 1}!")
                logging.info(f"Self-healing succeeded for {table_name} on attempt {attempts + 1}")

            return result_arrow, True, current_sql

        except Exception as err:
            duckdb_error = str(err).strip()
            print(f"⚠️ [DuckDB Error on Attempt {attempts + 1}]: {duckdb_error}")
            logging.warning(f"AI SQL Execution failed: {duckdb_error}")

            attempts += 1
            if attempts > max_retries:
                print(f"❌ [Self-Healing Exhausted] Could not automatically repair SQL after {max_retries} retries.")
                return pa.table({}), False, current_sql

            repair_prompt = (
                f"EXECUTION ERROR in DuckDB:\n{duckdb_error}\n\n"
                f"Your query failed. Please inspect the original schema column names and types, "
                f"fix the syntax/column error, and output the corrected query in the exact format:\n"
                f"SQL: <repaired SQL query>\n"
                f"EXPLANATION: <what was fixed>\n"
            )
            print(f"🔄 [Self-Healing] Passing compiler error back to {model} for auto-repair...")
            messages.append({"role": "user", "content": repair_prompt})

            try:
                resp = requests.post(
                    "http://localhost:11434/api/chat",
                    json={"model": model, "messages": messages, "stream": False},
                    timeout=timeout_seconds,
                )
                if resp.status_code == 200:
                    repair_msg = resp.json().get("message", {}).get("content", "")
                    messages.append({"role": "assistant", "content": repair_msg})
                    sql_match = re.search(r"SQL:\s*(.*?)(?=\nEXPLANATION:|$)", repair_msg, re.DOTALL | re.IGNORECASE)
                    if sql_match:
                        current_sql = sql_match.group(1).replace("```sql", "").replace("```", "").strip()
                    else:
                        print("❌ Could not extract SQL from repair response.")
                        break
                else:
                    break
            except Exception as e:
                print(f"❌ Failed to reach Ollama during self-healing: {e}")
                break

    return pa.table({}), False, current_sql

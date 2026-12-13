import re
import requests
import pyarrow as pa
from rich.console import Console
from tabulate import tabulate

from src.transformations.self_healing import execute_sql_with_self_healing

console = Console()


def format_arrow_preview(arrow_table: pa.Table, max_rows: int = 15) -> str:
    """Format a bounded PyArrow slice for terminal display without loading full tables into Pandas."""
    if arrow_table.num_rows == 0 or arrow_table.num_columns == 0:
        return "(empty)"
    sliced = arrow_table.slice(0, max_rows)
    return tabulate(sliced.to_pylist(), headers="keys", tablefmt="plain")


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
    console.print("[dim]🔍 [Ollama] Checking local AI service availability...[/dim]")
    models = get_available_ollama_models()
    if models:
        console.print(f"[bold green]✔ [Ollama] Local AI Service Active.[/bold green] Found {len(models)} model(s): {', '.join(models)}")
    else:
        console.print("[bold yellow]⚠️ [Ollama] Warning: Service is not active. AI transformation gates will be disabled.[/bold yellow]")
    return models


def select_llm_model(available_models: list) -> str:
    """Interactive prompt for user to select active local LLM model or skip."""
    if not available_models:
        return None

    print("\n🤖 [AI Gate] Select Local LLM Model:")
    for idx, model_name in enumerate(available_models, 1):
        print(f"   [{idx}] 🧠 {model_name}")

    skip_idx = len(available_models) + 1
    print(f"   [{skip_idx}] ⏭️ Skip AI Gate (Proceed directly to Approval)")

    while True:
        choice = input(f"\nSelect option [1-{skip_idx}]: ").strip()
        if choice.isdigit():
            val = int(choice)
            if 1 <= val <= len(available_models):
                selected = available_models[val - 1]
                print(f"✔ Selected model: {selected}")
                return selected
            elif val == skip_idx:
                print("✔ Skipping AI Gate.")
                return None
        elif choice.lower() in ["exit", "skip", "done", "none"]:
            print("✔ Skipping AI Gate.")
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
        sample_arrow = duck_con.execute(f"SELECT * FROM {schema}.{table_name} LIMIT 3").to_arrow_table()
        columns_info = "\n".join(f"- {row['column_name']} ({row['column_type']})" for row in schema_rows)
        sample_str = format_arrow_preview(sample_arrow, max_rows=3)
    except Exception as e:
        columns_info = f"Error retrieving schema: {e}"
        sample_str = "No sample available."

    system_prompt = (
        f"You are an expert data engineer assisting Lesedi Motleleng for a data science competition.\n"
        f"You are operating on DuckDB table '{schema}.{table_name}'.\n\n"
        f"AVAILABLE SCHEMA (Use ONLY these exact column names):\n{columns_info}\n\n"
        f"SAMPLE RECORDS (First 3 rows):\n{sample_str}\n\n"
        f"STRICT AGNOSTIC EXECUTION RULES:\n"
        f"1. PHYSICAL TARGET: Always output a direct physical table mutation: `CREATE OR REPLACE TABLE {schema}.{table_name} AS ...`\n"
        f"2. PRESERVE COLUMN HEADERS: Never alter, rename, or wrap original column names in functions unless explicitly requested.\n"
        f"3. STRICT COLUMN BOUNDARY: Use ONLY the exact column names listed in the schema above.\n"
        f"4. SAFE TYPE CASTING & ALIASING: Explicitly alias calculated columns matching exact names (e.g. `TRY_CAST(total_spent AS DOUBLE) AS total_spent`).\n"
        f"5. EXPLICIT PROJECTION: Prefer `SELECT *, ...` or explicitly list all columns so headers are never lost.\n\n"
        f"Return your response in this exact format:\n"
        f"SQL: <your sql query here>\n"
        f"EXPLANATION: <brief explanation>\n"
    )

    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": f"Table Context: {prompt_context}. Let's begin."},
    ]

    print(f"\n💬 [Interactive Chat Mode Activated with {model}]")
    print("Type your data requests, correct spelling errors conversationally, or type 'done' to finish chatting and review data.\n")

    while True:
        user_query = input(f"[{schema} | {model}] 👤 You: ").strip()
        if not user_query:
            continue
        if user_query.lower() in ["done", "exit", "quit", "back"]:
            print("Exiting AI Chat session...")
            break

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
                    total_rows = result_arrow.num_rows
                    if total_rows > 0:
                        preview_str = format_arrow_preview(result_arrow, max_rows=15 if total_rows > 1000 else total_rows)
                        print(f"\n📊 Query Results ({total_rows:,} rows):\n{preview_str}")
                        messages.append(
                            {
                                "role": "system",
                                "content": f"Query successful. Rows: {total_rows:,}.\nPreview:\n{preview_str}",
                            }
                        )
                    else:
                        print("\n✔ Query executed successfully (Physical table updated in Silver tier).")
                        messages.append({"role": "system", "content": "Mutation successful. Table updated."})
                else:
                    error_notice = "Failed to execute or repair AI query. Please rephrase your instructions."
                    print(f"⚠️ {error_notice}")
                    messages.append({"role": "system", "content": error_notice})

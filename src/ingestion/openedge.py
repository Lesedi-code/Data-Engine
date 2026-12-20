import requests
import pyarrow as pa
from src.core.database import persist_data
from src.ingestion.readers import normalize_column_names, sanitize_table_name


def _flatten_record(record: dict, parent_key: str = "", sep: str = "_") -> dict:
    """Flatten nested JSON dictionaries without Pandas."""
    items = {}
    for key, value in record.items():
        new_key = f"{parent_key}{sep}{key}" if parent_key else str(key)
        if isinstance(value, dict):
            items.update(_flatten_record(value, new_key, sep=sep))
        else:
            items[new_key] = value
    return items


def ingest_from_openedge_api(config: dict, table_name: str, engine, duck_con) -> tuple[pa.Table, str]:
    """Connects to Progress OpenEdge PASOE REST API and ingests records into Bronze tier (zero Pandas)."""
    oe_cfg = config.get("sources", {}).get("openedge", {})
    base_url = oe_cfg.get("base_url", "http://localhost:8080/api/v1/records")
    clean_table_name = sanitize_table_name(table_name)
    print(f"\n🚀 [OpenEdge Connector] Connecting to PASOE endpoint -> {base_url}")

    try:
        response = requests.get(base_url, timeout=10)
        if response.status_code != 200:
            print(f"❌ [OpenEdge Error] API returned status code {response.status_code}.")
            return pa.table({}), clean_table_name

        payload = response.json()
        if isinstance(payload, dict) and "data" in payload:
            raw_records = payload["data"]
        elif isinstance(payload, list):
            raw_records = payload
        elif isinstance(payload, dict):
            raw_records = [_flatten_record(payload)]
        else:
            raw_records = []

        if not raw_records:
            print("⚠️ [OpenEdge Notice] Endpoint returned 0 records.")
            return pa.table({}), clean_table_name

        flattened = [_flatten_record(r) if isinstance(r, dict) else {"value": r} for r in raw_records]
        arrow_table = pa.Table.from_pylist(flattened)
        arrow_table = arrow_table.rename_columns(normalize_column_names(arrow_table.column_names))

        persist_data(arrow_table, clean_table_name, "bronze", engine, duck_con, if_exists="replace")
        print(f"✔ [OpenEdge Ingestion] Successfully synced records into 'bronze.{clean_table_name}' ({arrow_table.num_rows:,} records)")
        return arrow_table, clean_table_name

    except requests.ConnectionError:
        print(f"🔌 [OpenEdge Notice] Could not connect to live PASOE server at {base_url}. Make sure mock_openedge_server.py is running.")
        return pa.table({}), clean_table_name
    except Exception as e:
        print(f"❌ [OpenEdge Error] Failed to ingest from OpenEdge API: {e}")
        return pa.table({}), clean_table_name

import logging
import os
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from tabulate import tabulate


def persist_delta_lake(data, table_name: str, layer: str = "gold", base_dir: str = "Data/delta_lake", mode: str = "overwrite") -> str:
    """
    Arrow Zero-Copy Delta Lake Materialization Engine:
    Persists PyArrow Tables into an ACID-compliant Delta Lake table with transaction history and time-travel.
    """
    target_path = os.path.join(base_dir, layer, table_name)
    os.makedirs(os.path.dirname(target_path), exist_ok=True)

    try:
        write_deltalake(target_path, data, mode=mode, schema_mode="merge" if mode == "append" else "overwrite")

        dt = DeltaTable(target_path)
        current_version = dt.version()
        record_count = data.num_rows if hasattr(data, "num_rows") else (len(data) if hasattr(data, "__len__") else None)

        print(f"✔ [Delta Lake] Materialized ACID table -> {target_path} (Snapshot Version: {current_version})")
        count_label = f"{record_count:,}" if record_count is not None else "streamed"
        logging.info(f"[Delta Lake] Persisted {count_label} records into {target_path} (Version: {current_version})")
        return target_path

    except Exception as e:
        print(f"⚠️ [Delta Lake Warning] Failed to write Delta table for {table_name}: {e}")
        logging.warning(f"[Delta Lake Warning] Write failed for {table_name}: {e}")
        return ""


def get_delta_history(table_name: str, layer: str = "gold", base_dir: str = "Data/delta_lake") -> list:
    """Retrieves the complete audit and commit history for a Delta Lake table."""
    target_path = os.path.join(base_dir, layer, table_name)
    if not os.path.exists(target_path):
        return []
    try:
        dt = DeltaTable(target_path)
        return dt.history()
    except Exception as e:
        logging.warning(f"Could not read Delta history for {table_name}: {e}")
        return []


def explore_delta_lake_history(config: dict):
    """
    Interactive Delta Lake Time-Travel and Audit Explorer (Zero Pandas).
    Allows inspection of commit logs, snapshots, and rollback comparisons.
    """
    dirs = config.get("directories", {})
    delta_root = dirs.get("delta") or "Data/delta_lake"
    gold_delta_dir = os.path.join(delta_root, "gold")

    if not os.path.exists(gold_delta_dir):
        print("⚠️ No Delta Lake tables found in Data/delta_lake/gold/. Run the pipeline to promote a dataset first.")
        return

    tables = [t for t in os.listdir(gold_delta_dir) if not t.startswith(".") and os.path.isdir(os.path.join(gold_delta_dir, t))]
    if not tables:
        print("⚠️ No Delta tables available yet.")
        return

    print("\n================================================================================")
    print(" ⏳ [DELTA LAKE TIME-TRAVEL & AUDIT EXPLORER]")
    print("================================================================================")
    for idx, tbl in enumerate(tables, 1):
        print(f"   [{idx}] 📊 {tbl}")
    print("   [0] 🚪 Return to Master Menu")

    choice = input(f"\nSelect table to inspect [1-{len(tables)}, 0]: ").strip()
    if not choice.isdigit() or int(choice) == 0 or int(choice) > len(tables):
        return

    selected_table = tables[int(choice) - 1]
    table_path = os.path.join(gold_delta_dir, selected_table)

    try:
        dt = DeltaTable(table_path)
        current_version = dt.version()
        history = dt.history()

        print(f"\n--- Delta Audit History for '{selected_table}' ---")
        print(f"Current Snapshot Version: {current_version}")
        print(f"Total Transactions Logged: {len(history)}")
        print("--------------------------------------------------------------------------------")
        for commit in history:
            v = commit.get("version", "?")
            ts = commit.get("timestamp", "?")
            op = commit.get("operation", "UNKNOWN")
            mode = commit.get("operationParameters", {}).get("mode", "")
            print(f" • Version {v:2d} | Timestamp: {ts} | Operation: {op} (Mode: {mode})")
        print("--------------------------------------------------------------------------------")

        action = input("\nType a version number to preview past data, or press [Enter] to return: ").strip()
        if action.isdigit():
            target_v = int(action)
            if target_v <= current_version:
                dt.load_as_version(target_v)
                v_arrow = pa.table(dt.to_pyarrow_table())
                print(f"\n📊 Snapshot Version {target_v} Preview ({v_arrow.num_rows:,} records):\n")
                print(tabulate(v_arrow.slice(0, 10).to_pylist(), headers="keys", tablefmt="plain"))
            else:
                print(f"❌ Version {target_v} does not exist. Latest is {current_version}.")
    except Exception as e:
        print(f"❌ Error reading Delta table: {e}")

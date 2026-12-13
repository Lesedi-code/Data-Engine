import argparse
import os
import shutil
import sys
import duckdb
from sqlalchemy import text

# Ensure root workspace directory is in python search path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.core.config import load_config
from src.core.database import get_db_engine

_UNSET = object()


def _resolve_path(path: str, base_dir: str = PROJECT_ROOT) -> str:
    """Resolve relative paths against the project root."""
    if os.path.isabs(path):
        return path
    return os.path.join(base_dir, path)


def _clear_directory(path: str, recreate: bool = False) -> bool:
    """Remove a directory if it exists, optionally recreating it empty."""
    if not path:
        return False
    resolved = _resolve_path(path)
    if not os.path.exists(resolved):
        return False
    shutil.rmtree(resolved)
    if recreate:
        os.makedirs(resolved, exist_ok=True)
    print(f"✔ Cleared local directory: {path}")
    return True


def reset_medallion_environment(
    layer: str = "all",
    config_path: str = "config/pipeline.yaml",
    db_path: str = None,
    config: dict = None,
    engine=_UNSET,
):
    """Reset Silver and/or Gold Medallion layers across DuckDB, PostgreSQL, Delta Lake, and exports while preserving Bronze."""
    normalized_layer = (layer or "all").strip().lower()
    if normalized_layer not in {"all", "full", "silver", "gold", "bronze"}:
        raise ValueError(f"Invalid layer '{layer}'. Choose from: silver, gold, all.")

    if normalized_layer == "bronze":
        print("\nℹ [Notice] Bronze schema is protected and will NOT be wiped.")
        return

    target_layers = ["silver", "gold"] if normalized_layer in {"all", "full"} else [normalized_layer]

    if config is None:
        config = load_config(_resolve_path(config_path))

    print("\n================================================================================")
    print("                      DATA ENGINE - RESET (SILVER & GOLD)                       ")
    print("================================================================================")
    print("ℹ [Notice] Bronze schema and raw/quarantine data are preserved.")

    # 1. Reset DuckDB OLAP schemas
    configured_db = db_path or config.get("engine", {}).get("duckdb_path", "data_engine.duckdb")
    resolved_db = _resolve_path(configured_db)
    if os.path.exists(resolved_db):
        try:
            con = duckdb.connect(resolved_db)
            try:
                for target in reversed(target_layers):
                    con.execute(f"DROP SCHEMA IF EXISTS {target} CASCADE;")
                    con.execute(f"CREATE SCHEMA {target};")
                    print(f"✔ [DuckDB] Reset schema -> {target}")
            finally:
                con.close()
        except Exception as e:
            print(f"[WARN] Could not reset DuckDB schemas: {e}")

    # 2. Reset PostgreSQL staging schemas (if reachable)
    pg_engine = get_db_engine(config) if engine is _UNSET else engine
    if pg_engine:
        try:
            with pg_engine.begin() as conn:
                for target in reversed(target_layers):
                    conn.execute(text(f'DROP SCHEMA IF EXISTS "{target}" CASCADE;'))
                    conn.execute(text(f'CREATE SCHEMA "{target}";'))
                    print(f"✔ [PostgreSQL] Reset schema -> staging_db.{target}")
        except Exception as e:
            print(f"[WARN] PostgreSQL reset skipped or failed: {e}")

    # 3. Clean local staging, Gold CSV exports, and Delta Lake layer directories
    dirs = config.get("directories", {})
    delta_root = dirs.get("delta") or "Data/delta_lake"

    layer_dirs = {
        "silver": [
            (dirs.get("silver"), False),
            (dirs.get("silver_staging") or "Data/silver_staging", False),
            (os.path.join(delta_root, "silver"), False),
        ],
        "gold": [
            (dirs.get("gold") or "Data/gold", True),
            (dirs.get("gold_exports"), False),
            (os.path.join(delta_root, "gold"), False),
        ],
    }

    seen_paths = set()
    for target in target_layers:
        for dir_path, recreate in layer_dirs.get(target, []):
            if not dir_path:
                continue
            norm = os.path.normpath(_resolve_path(dir_path))
            if norm in seen_paths:
                continue
            seen_paths.add(norm)
            _clear_directory(dir_path, recreate=recreate)

    print("================================================================================")
    print(f"✔ Reset complete for: {', '.join(target_layers)} (Bronze raw data preserved).\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Data Engine Layer Reset Utility (Silver & Gold)")
    parser.add_argument(
        "--layer",
        type=str,
        default="all",
        choices=["silver", "gold", "all", "full"],
        help="Target layer to reset (silver, gold, or all).",
    )
    args = parser.parse_args()

    reset_medallion_environment(layer=args.layer)

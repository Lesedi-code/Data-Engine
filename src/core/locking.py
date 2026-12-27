import fcntl
import os
from contextlib import contextmanager


@contextmanager
def acquire_dataset_lock(table_name: str, lock_dir: str = "Data/.locks"):
    """
    Non-blocking advisory file lock per dataset to prevent concurrent worker races
    across DuckDB, SQL staging, and Delta Lake writes.
    """
    os.makedirs(lock_dir, exist_ok=True)
    lock_path = os.path.join(lock_dir, f"{table_name}.lock")
    fh = open(lock_path, "a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"Dataset '{table_name}' is already locked by another running worker ({lock_path})."
            ) from exc
        fh.seek(0)
        fh.truncate()
        fh.write(str(os.getpid()))
        fh.flush()
        yield lock_path
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()

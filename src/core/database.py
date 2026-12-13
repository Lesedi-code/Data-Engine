import os
import logging
import duckdb
import pyarrow as pa
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    MetaData,
    Table,
    Text,
    create_engine,
    text,
)
from sqlalchemy.engine import make_url


def _to_arrow_table(data) -> pa.Table:
    """Normalize supported tabular inputs to a PyArrow Table without requiring Pandas."""
    if isinstance(data, pa.Table):
        return data
    if isinstance(data, pa.RecordBatchReader):
        return data.read_all()
    if isinstance(data, list):
        return pa.Table.from_pylist(data)
    if isinstance(data, dict):
        return pa.table(data)
    if hasattr(data, "to_arrow_table"):
        return data.to_arrow_table()
    if hasattr(data, "to_dict"):
        return pa.Table.from_pandas(data)
    return pa.Table.from_pylist(list(data))


def _arrow_type_to_sqlalchemy(arrow_type: pa.DataType):
    """Map PyArrow column data types to portable SQLAlchemy column types."""
    if pa.types.is_boolean(arrow_type):
        return Boolean
    if pa.types.is_integer(arrow_type):
        return BigInteger
    if pa.types.is_floating(arrow_type) or pa.types.is_decimal(arrow_type):
        return Float(precision=53)
    if pa.types.is_timestamp(arrow_type):
        return DateTime
    if pa.types.is_date(arrow_type):
        return Date
    return Text


def _write_arrow_to_postgres(
    arrow_table: pa.Table,
    table_name: str,
    schema_name: str,
    engine,
    if_exists: str = "replace",
    batch_size: int = 10000,
):
    """Stream a PyArrow Table into PostgreSQL in bounded batches with zero Pandas overhead."""
    metadata = MetaData(schema=schema_name)
    columns = [
        Column(field.name, _arrow_type_to_sqlalchemy(field.type), nullable=True)
        for field in arrow_table.schema
    ]
    sa_table = Table(table_name, metadata, *columns)

    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"'))
        if if_exists == "replace":
            conn.execute(text(f'DROP TABLE IF EXISTS "{schema_name}"."{table_name}" CASCADE'))
            sa_table.create(conn)
        else:
            sa_table.create(conn, checkfirst=True)

        if arrow_table.num_rows > 0:
            for batch in arrow_table.to_batches(max_chunksize=batch_size):
                conn.execute(sa_table.insert(), batch.to_pylist())


def get_db_engine(config: dict):
    """Establishes fault-tolerant connection to PostgreSQL staging database with graceful fallback."""
    uri = (
        config.get("targets", {})
        .get("local_postgres", {})
        .get("connection_uri", "postgresql://engine_user:engine_password_123@localhost:5432/staging_db")
    )

    if "postgres_db:5432" in uri and not os.path.exists("/.dockerenv"):
        uri = uri.replace("postgres_db:5432", "localhost:5432")

    try:
        url_obj = make_url(uri)
        root_url = url_obj.set(database="postgres")
        root_engine = create_engine(root_url, isolation_level="AUTOCOMMIT")

        with root_engine.connect() as conn:
            check_db = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :dbname"),
                {"dbname": url_obj.database},
            ).scalar()
            if not check_db:
                conn.execute(text(f'CREATE DATABASE "{url_obj.database}"'))
                logging.info(f"Database '{url_obj.database}' provisioned successfully.")

        target_engine = create_engine(uri)
        with target_engine.begin() as conn:
            for schema in ["bronze", "silver", "gold"]:
                conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))

        logging.info("PostgreSQL database schemas initialized successfully.")
        return target_engine

    except Exception as e:
        logging.warning(f"PostgreSQL not reachable ({e}). Operating via DuckDB OLAP engine.")
        return None


def get_duckdb_connection(db_path: str = "data_engine.duckdb"):
    """Establishes vectorized analytical connection to embedded DuckDB OLAP warehouse."""
    try:
        con = duckdb.connect(db_path)
        for schema in ["bronze", "silver", "gold"]:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
        logging.info(f"DuckDB connection established successfully ({db_path}).")
        return con
    except Exception as e:
        logging.error(f"Failed to connect to DuckDB: {e}")
        raise


def persist_data(data, table_name: str, schema_name: str, engine, duck_con, if_exists: str = "replace"):
    """
    Dual-Engine Storage Persistence (Zero Pandas):
    Persists PyArrow buffers zero-copy into DuckDB OLAP and streams batches to PostgreSQL staging.
    """
    arrow_table = _to_arrow_table(data)

    # 1. DuckDB OLAP Persistence (Zero-Copy Arrow Registration)
    try:
        duck_con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name};")
        duck_con.register("temp_arrow_view", arrow_table)
        try:
            if if_exists == "replace":
                duck_con.execute(
                    f"CREATE OR REPLACE TABLE {schema_name}.{table_name} AS SELECT * FROM temp_arrow_view;"
                )
            else:
                duck_con.execute(
                    f"CREATE TABLE IF NOT EXISTS {schema_name}.{table_name} AS SELECT * FROM temp_arrow_view LIMIT 0;"
                )
                duck_con.execute(
                    f"INSERT INTO {schema_name}.{table_name} SELECT * FROM temp_arrow_view;"
                )
        finally:
            duck_con.unregister("temp_arrow_view")

        print(f"✔ [DuckDB] Persisted {arrow_table.num_rows:,} records into {schema_name}.{table_name}")
        logging.info(f"[DuckDB] Persisted {arrow_table.num_rows:,} records into {schema_name}.{table_name}")
    except Exception as e:
        print(f"❌ [DuckDB Error] Failed to write {schema_name}.{table_name}: {e}", flush=True)
        logging.error(f"[DuckDB Error] Failed to write {schema_name}.{table_name}: {e}")

    # 2. PostgreSQL Staging Synchronization (Bounded Arrow Batch Streaming)
    if engine:
        try:
            _write_arrow_to_postgres(arrow_table, table_name, schema_name, engine, if_exists=if_exists)
            logging.info(
                f"[PostgreSQL] Persisted {arrow_table.num_rows:,} records into staging_db.{schema_name}.{table_name}"
            )
        except Exception as e:
            logging.warning(f"[PostgreSQL Sync Warning] {e}")


def sync_duckdb_to_postgres(duck_con, engine, table_name: str, schema_name: str = "silver"):
    """Reads current state from DuckDB via Arrow zero-copy and streams batches to PostgreSQL."""
    if not engine:
        return
    try:
        arrow_table = duck_con.execute(f"SELECT * FROM {schema_name}.{table_name}").to_arrow_table()
        _write_arrow_to_postgres(arrow_table, table_name, schema_name, engine, if_exists="replace")
        print(
            f"✔ [PostgreSQL Sync] Updated staging_db.{schema_name}.{table_name} with {arrow_table.num_rows:,} records.",
            flush=True,
        )
    except Exception as e:
        print(f"⚠️ [PostgreSQL Sync Warning] Could not sync table to Postgres: {e}", flush=True)

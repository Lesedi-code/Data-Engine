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


def _write_arrow_to_sql(
    arrow_table: pa.Table,
    table_name: str,
    schema_name: str,
    engine,
    if_exists: str = "replace",
    batch_size: int = 10000,
):
    """Stream a PyArrow Table into any SQLAlchemy SQL database in bounded batches (zero Pandas)."""
    dialect = engine.dialect.name
    supports_schemas = dialect in ("postgresql", "mssql")
    target_schema = schema_name if supports_schemas else None
    target_table = table_name if supports_schemas else f"{schema_name}_{table_name}"

    metadata = MetaData(schema=target_schema)
    columns = [
        Column(field.name, _arrow_type_to_sqlalchemy(field.type), nullable=True)
        for field in arrow_table.schema
    ]
    sa_table = Table(target_table, metadata, *columns)

    with engine.begin() as conn:
        if dialect == "postgresql":
            conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"'))
            if if_exists == "replace":
                conn.execute(text(f'DROP TABLE IF EXISTS "{schema_name}"."{target_table}" CASCADE'))
                sa_table.create(conn)
            else:
                sa_table.create(conn, checkfirst=True)
        else:
            if if_exists == "replace":
                sa_table.drop(conn, checkfirst=True)
                sa_table.create(conn)
            else:
                sa_table.create(conn, checkfirst=True)

        if arrow_table.num_rows > 0:
            for batch in arrow_table.to_batches(max_chunksize=batch_size):
                conn.execute(sa_table.insert(), batch.to_pylist())


# Backward-compatible alias
_write_arrow_to_postgres = _write_arrow_to_sql


def get_db_engine(config: dict):
    """Establishes fault-tolerant connection to PostgreSQL, MySQL, or SQL Server with DuckDB fallback."""
    targets = config.get("targets", {})
    uri = (
        targets.get("local_db", {}).get("connection_uri")
        or targets.get("local_postgres", {}).get("connection_uri")
        or "postgresql://engine_user:change_me@localhost:5432/staging_db"
    )

    if "postgres_db:5432" in uri and not os.path.exists("/.dockerenv"):
        uri = uri.replace("postgres_db:5432", "localhost:5432")

    try:
        url_obj = make_url(uri)
        driver = (url_obj.drivername or "").lower()

        if driver.startswith("postgresql"):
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

                # Attempt ownership transfer for silver and gold (bronze already owned by engine_user)
                pg_user = url_obj.username or conn.execute(text("SELECT current_user")).scalar()
                for schema in ("silver", "gold"):
                    try:
                        conn.execute(text(f'ALTER SCHEMA "{schema}" OWNER TO "{pg_user}"'))
                    except Exception:
                        pass

                # Verify schema CREATE privileges and emit one actionable notice if missing
                missing_privs = []
                for schema in ["bronze", "silver", "gold"]:
                    can_create = conn.execute(
                        text("SELECT has_schema_privilege(current_user, :s, 'CREATE')"),
                        {"s": schema},
                    ).scalar()
                    if not can_create:
                        missing_privs.append(schema)
                if missing_privs:
                    pg_user = conn.execute(text("SELECT current_user")).scalar()
                    grants = " ".join(f"ALTER SCHEMA {s} OWNER TO {pg_user};" for s in missing_privs)
                    print(
                        f"⚠️ [PostgreSQL Notice] User '{pg_user}' lacks CREATE privilege on schema(s): "
                        f"{', '.join(missing_privs)}. Run once as Postgres superuser: {grants}"
                    )
        else:
            target_engine = create_engine(uri)
            with target_engine.begin() as conn:
                conn.execute(text("SELECT 1"))
                if driver.startswith("mssql"):
                    for schema in ["bronze", "silver", "gold"]:
                        conn.execute(
                            text(
                                f"IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{schema}') "
                                f"EXEC('CREATE SCHEMA [{schema}]')"
                            )
                        )

        logging.info(f"External SQL engine initialized successfully ({driver}).")
        return target_engine

    except Exception as e:
        logging.warning(f"External SQL database not reachable ({e}). Operating via DuckDB OLAP engine.")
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
    Persists PyArrow buffers zero-copy into DuckDB OLAP and streams batches to external SQL staging.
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

    # 2. External SQL Staging Synchronization (Bounded Arrow Batch Streaming)
    if engine:
        try:
            _write_arrow_to_sql(arrow_table, table_name, schema_name, engine, if_exists=if_exists)
            logging.info(
                f"[SQL Staging] Persisted {arrow_table.num_rows:,} records into {schema_name}.{table_name}"
            )
        except Exception as e:
            err_msg = str(e)
            if "InsufficientPrivilege" in err_msg or "permission denied" in err_msg.lower():
                print(
                    f"⚠️ [PostgreSQL Permission] No write access to schema '{schema_name}' (continuing in DuckDB).",
                    flush=True,
                )
            logging.warning(f"[SQL Sync Warning] {err_msg}")


def sync_duckdb_to_postgres(duck_con, engine, table_name: str, schema_name: str = "silver", batch_size: int = 10000):
    """Streams current state from DuckDB via Arrow RecordBatchReader in bounded batches (zero full-table RAM)."""
    if not engine:
        return
    try:
        reader = duck_con.execute(f"SELECT * FROM {schema_name}.{table_name}").fetch_record_batch(batch_size)
        dialect = engine.dialect.name
        supports_schemas = dialect in ("postgresql", "mssql")
        target_schema = schema_name if supports_schemas else None
        target_table = table_name if supports_schemas else f"{schema_name}_{table_name}"

        metadata = MetaData(schema=target_schema)
        columns = [
            Column(field.name, _arrow_type_to_sqlalchemy(field.type), nullable=True)
            for field in reader.schema
        ]
        sa_table = Table(target_table, metadata, *columns)

        total_rows = 0
        with engine.begin() as conn:
            if dialect == "postgresql":
                conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"'))
                conn.execute(text(f'DROP TABLE IF EXISTS "{schema_name}"."{target_table}" CASCADE'))
                sa_table.create(conn)
            else:
                sa_table.drop(conn, checkfirst=True)
                sa_table.create(conn)

            for batch in reader:
                if batch.num_rows > 0:
                    conn.execute(sa_table.insert(), batch.to_pylist())
                    total_rows += batch.num_rows

        print(
            f"✔ [SQL Staging Sync] Streamed {schema_name}.{table_name} with {total_rows:,} records.",
            flush=True,
        )
    except Exception as e:
        err_msg = str(e)
        if "InsufficientPrivilege" in err_msg or "permission denied" in err_msg.lower():
            print(
                f"⚠️ [PostgreSQL Sync Skipped] Permission denied on schema '{schema_name}' "
                f"(DuckDB table '{schema_name}.{table_name}' is updated and safe).",
                flush=True,
            )
        else:
            print(f"⚠️ [SQL Sync Warning] Could not sync table: {err_msg}", flush=True)

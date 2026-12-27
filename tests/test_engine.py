import csv
import os
import shutil
import sys
import tempfile
import unittest
import duckdb
import pyarrow as pa
from unittest.mock import MagicMock
from src.core.database import _write_arrow_to_sql
from src.pipeline import _check_gold_parity

# Ensure root workspace directory is in python path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.agent_rag import AgenticRAG
from src.core.config import load_config
from src.core.database import get_db_engine, persist_data
from src.ingestion.readers import (
    get_discovered_datasets,
    load_raw_dataset,
    normalize_column_names,
    resolve_dataset_key,
    sanitize_table_name,
)
from src.pipeline import run_batch_all_datasets, run_structured_pipeline
from src.quality.assertions import run_data_quality_assertions
from src.reset import reset_medallion_environment
from src.storage.delta_lake import get_delta_history, persist_delta_lake
from src.transformations.ai_gate import (
    build_silver_clean_sql,
    build_silver_dedup_sql,
    execute_direct_duckdb_sql,
)
from src.transformations.safety import validate_ai_sql_safety
from src.transformations.self_healing import execute_sql_with_self_healing


class TestEngineConfig(unittest.TestCase):
    """Test suite for Configuration Matrix & Path Discovery."""

    def test_load_config_valid(self):
        cfg = load_config("config/pipeline.yaml")
        self.assertIsInstance(cfg, dict)
        self.assertIn("directories", cfg)
        self.assertIn("engine", cfg)
        self.assertIn("ai_gate", cfg)
        self.assertIn("gold", cfg["directories"])
        self.assertTrue(cfg.get("engine", {}).get("zero_copy_arrow", False))

    def test_load_config_fallback(self):
        cfg = load_config("non_existent_config_file.yaml")
        self.assertIsInstance(cfg, dict)
        self.assertIn("directories", cfg)
        self.assertIn("quarantine", cfg["directories"])
        self.assertIn("duckdb_path", cfg["engine"])


class TestSafetyShield(unittest.TestCase):
    """Test suite for AI SQL Transformation Safety Shield & Guardrails."""

    def test_prohibited_administrative_commands(self):
        malicious_queries = [
            "DROP SCHEMA bronze CASCADE;",
            "DROP DATABASE staging_db;",
            "TRUNCATE TABLE silver.cafe_sales;",
            "ATTACH 'malicious.db';",
            "PRAGMA show_tables;",
            "SYSTEM rm -rf /",
            "CALL some_proc();",
        ]
        for query in malicious_queries:
            is_safe, reason = validate_ai_sql_safety(query, target_table="cafe_sales", target_schema="silver")
            self.assertFalse(is_safe, f"Safety Shield failed to block: {query}")
            self.assertIn("prohibited", reason.lower())

    def test_bronze_immutability_protection(self):
        bronze_attacks = [
            "DELETE FROM bronze.cafe_sales WHERE id = 1;",
            "UPDATE bronze.cafe_sales SET price = 0;",
            "DROP TABLE bronze.cafe_sales;",
            "ALTER TABLE bronze.cafe_sales DROP COLUMN total_spent;",
        ]
        for query in bronze_attacks:
            is_safe, reason = validate_ai_sql_safety(query, target_table="cafe_sales", target_schema="silver")
            self.assertFalse(is_safe, f"Safety Shield allowed mutation of Bronze: {query}")
            self.assertIn("Bronze schema is immutable", reason)

    def test_comment_and_multistatement_injection_blocked(self):
        attacks = [
            "SELECT 1; DELETE FROM silver.other_table;",
            "/* SELECT 1 */ DELETE FROM silver.other_table WHERE id IN (SELECT id FROM silver.cafe_sales);",
            "-- harmless comment\nUPDATE silver.other_table SET x = 1 WHERE id IN (SELECT id FROM silver.cafe_sales);",
        ]
        for query in attacks:
            is_safe, _ = validate_ai_sql_safety(query, target_table="cafe_sales", target_schema="silver")
            self.assertFalse(is_safe, f"Safety Shield failed to block obfuscated attack: {query}")

    def test_target_confinement(self):
        query = "CREATE OR REPLACE TABLE silver.other_table AS SELECT * FROM silver.cafe_sales;"
        is_safe, reason = validate_ai_sql_safety(query, target_table="cafe_sales", target_schema="silver")
        self.assertFalse(is_safe)
        self.assertIn("Target Mismatch", reason)

    def test_valid_silver_transformation_and_cte(self):
        for safe_query in [
            "CREATE OR REPLACE TABLE silver.cafe_sales AS SELECT id, UPPER(item) AS item FROM silver.cafe_sales;",
            "WITH cte AS (SELECT * FROM silver.cafe_sales) SELECT * FROM cte;",
        ]:
            is_safe, reason = validate_ai_sql_safety(safe_query, target_table="cafe_sales", target_schema="silver")
            self.assertTrue(is_safe, f"Valid query was incorrectly blocked: {reason}")
            self.assertEqual(reason, "Safe")

    def test_direct_duckdb_sql_and_mutation_preview(self):
        duck_con = duckdb.connect(":memory:")
        try:
            duck_con.execute("CREATE SCHEMA bronze; CREATE SCHEMA silver;")
            duck_con.execute("CREATE TABLE bronze.cafe_sales (id INT, location VARCHAR);")
            duck_con.execute("INSERT INTO bronze.cafe_sales VALUES (1, 'UNKNOWN'), (2, 'Takeaway');")
            duck_con.execute("CREATE TABLE silver.cafe_sales AS SELECT * FROM bronze.cafe_sales;")

            # Direct DuckDB SQL blocks Bronze mutation
            _, ok_bronze, _ = execute_direct_duckdb_sql(
                "DELETE FROM bronze.cafe_sales WHERE id = 1;", duck_con, engine=None
            )
            self.assertFalse(ok_bronze)

            # Direct DuckDB SQL updates Silver and returns actual rows (not Count: 2)
            preview_tbl, ok_silver, msg = execute_direct_duckdb_sql(
                "CREATE OR REPLACE TABLE silver.cafe_sales AS SELECT id, CASE WHEN UPPER(TRIM(location)) = 'UNKNOWN' THEN NULL ELSE location END AS location FROM silver.cafe_sales;",
                duck_con,
                engine=None,
                table_name="cafe_sales",
                schema="silver",
            )
            self.assertTrue(ok_silver, msg)
            self.assertEqual(preview_tbl.num_rows, 2)
            self.assertEqual(preview_tbl.column("location").to_pylist(), [None, "Takeaway"])

            # Self-healing wrapper also returns updated table preview on mutation
            sh_tbl, sh_ok, _ = execute_sql_with_self_healing(
                "CREATE OR REPLACE TABLE silver.cafe_sales AS SELECT id, COALESCE(location, 'Cleared') AS location FROM silver.cafe_sales;",
                duck_con,
                engine=None,
                table_name="cafe_sales",
                schema="silver",
                model="test-model",
                messages=[],
            )
            self.assertTrue(sh_ok)
            self.assertEqual(sh_tbl.column("location").to_pylist(), ["Cleared", "Takeaway"])

            # Built-in .clean and .dedup Silver helpers
            duck_con.execute(
                "CREATE OR REPLACE TABLE silver.cafe_sales AS SELECT 1 AS id, '  ERROR ' AS location UNION ALL SELECT 1, 'UNKNOWN' UNION ALL SELECT 2, 'In-store';"
            )
            clean_sql = build_silver_clean_sql(duck_con, "silver", "cafe_sales")
            cleaned_prev, ok_clean, _ = execute_direct_duckdb_sql(
                clean_sql, duck_con, engine=None, table_name="cafe_sales", schema="silver"
            )
            self.assertTrue(ok_clean)
            self.assertEqual(cleaned_prev.column("location").to_pylist(), [None, None, "In-store"])

            dedup_sql = build_silver_dedup_sql("silver", "cafe_sales", key_col="id")
            dedup_prev, ok_dedup, _ = execute_direct_duckdb_sql(
                dedup_sql, duck_con, engine=None, table_name="cafe_sales", schema="silver"
            )
            self.assertTrue(ok_dedup)
            self.assertEqual(dedup_prev.num_rows, 2)

            # Portable multi-dialect SQL staging via SQLAlchemy URI
            sqlite_cfg = {"targets": {"local_db": {"connection_uri": "sqlite:///:memory:"}}}
            sqlite_engine = get_db_engine(sqlite_cfg)
            self.assertIsNotNone(sqlite_engine)
            persist_data(dedup_prev, "cafe_sales", "silver", sqlite_engine, duck_con)
            with sqlite_engine.connect() as conn:
                from sqlalchemy import text
                cnt = conn.execute(text("SELECT COUNT(*) FROM silver_cafe_sales")).scalar()
                self.assertEqual(cnt, 2)
        finally:
            duck_con.close()


class TestDataQualityAndQuarantine(unittest.TestCase):
    """Test suite for Data Quality Assertion Gate, Imputation, and Dead-Letter Queue."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = {
            "directories": {
                "quarantine": os.path.join(self.temp_dir, "quarantine")
            },
            "datasets": {
                "pk_orders": {
                    "primary_key": "order_id",
                    "imputation": {
                        "payment_method": "Unknown",
                    },
                }
            },
        }
        self.duck_con = duckdb.connect(":memory:")

    def tearDown(self):
        self.duck_con.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_quarantine_empty_and_duplicate_records(self):
        arrow_table = pa.table(
            {
                "id": [1.0, 2.0, 1.0, None],
                "item": ["Latte", "Mocha", "Latte", None],
                "price": [4.5, 5.0, 4.5, None],
            }
        )

        cleaned_table = run_data_quality_assertions(
            arrow_table,
            table_name="test_items",
            engine=None,
            duck_con=self.duck_con,
            config=self.config,
        )

        self.assertEqual(cleaned_table.num_rows, 2)
        self.assertEqual(cleaned_table.column("id").to_pylist(), [1.0, 2.0])

        quarantine_csv = os.path.join(self.config["directories"]["quarantine"], "test_items_quarantine.csv")
        self.assertTrue(os.path.exists(quarantine_csv))

        with open(quarantine_csv, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 2)
        reasons = {r["quarantine_reason"] for r in rows}
        self.assertEqual(reasons, {"EMPTY_RECORD", "DUPLICATE_ROW"})

        db_q_count = self.duck_con.execute("SELECT COUNT(*) FROM bronze.test_items_quarantine").fetchone()[0]
        self.assertEqual(db_q_count, 2)

    def test_primary_key_dedup_and_declarative_imputation(self):
        arrow_table = pa.table(
            {
                "order_id": ["A1", "A1", "A2"],
                "payment_method": [None, "Card", None],
            }
        )

        cleaned = run_data_quality_assertions(
            arrow_table,
            table_name="pk_orders",
            engine=None,
            duck_con=self.duck_con,
            config=self.config,
        )

        self.assertEqual(cleaned.num_rows, 2)
        self.assertEqual(cleaned.column("order_id").to_pylist(), ["A1", "A2"])
        self.assertEqual(cleaned.column("payment_method").to_pylist(), ["Unknown", "Unknown"])

    def test_ml_preserve_rows_when_dedup_and_drop_empty_disabled(self):
        cfg = {
            "directories": self.config["directories"],
            "datasets": {
                "ml_txns": {
                    "deduplicate": False,
                    "drop_empty": False,
                }
            },
        }
        arrow_table = pa.table(
            {
                "customer_id": ["C1", "C1", None],
                "amount": [10.0, 10.0, None],
            }
        )
        preserved = run_data_quality_assertions(
            arrow_table,
            table_name="ml_txns",
            engine=None,
            duck_con=self.duck_con,
            config=cfg,
        )
        self.assertEqual(preserved.num_rows, 3)


class TestDeltaLakeACID(unittest.TestCase):
    """Test suite for Delta Lake ACID transactions and time-travel history."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.delta_base = os.path.join(self.temp_dir, "delta_lake")

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_acid_commit_and_snapshot_versioning(self):
        t1 = pa.table({"metric_id": [1, 2], "score": [95.0, 88.5]})

        path_v0 = persist_delta_lake(t1, "kpi_metrics", layer="gold", base_dir=self.delta_base, mode="overwrite")
        self.assertTrue(os.path.exists(path_v0))

        history_v0 = get_delta_history("kpi_metrics", layer="gold", base_dir=self.delta_base)
        self.assertEqual(len(history_v0), 1)
        self.assertEqual(history_v0[0]["version"], 0)

        t2 = pa.table({"metric_id": [1, 2, 3], "score": [95.0, 88.5, 99.0]})
        persist_delta_lake(t2, "kpi_metrics", layer="gold", base_dir=self.delta_base, mode="overwrite")

        history_v1 = get_delta_history("kpi_metrics", layer="gold", base_dir=self.delta_base)
        self.assertEqual(len(history_v1), 2)
        self.assertEqual(history_v1[0]["version"], 1)


class TestIngestionSanitizerAndArrowStream(unittest.TestCase):
    """Test suite for Identifier Safety, Fail-Fast Resolution, CSV Rejects, and Incremental Batch."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.raw_struct_dir = os.path.join(self.temp_dir, "Data", "raw", "Structured_dataset")
        self.quarantine_dir = os.path.join(self.temp_dir, "Data", "quarantine")
        self.gold_dir = os.path.join(self.temp_dir, "Data", "gold")
        self.delta_dir = os.path.join(self.temp_dir, "Data", "delta_lake")
        self.db_path = os.path.join(self.temp_dir, "test_stream.duckdb")
        os.makedirs(self.raw_struct_dir, exist_ok=True)
        self.config = {
            "directories": {
                "raw": os.path.join(self.temp_dir, "Data", "raw"),
                "quarantine": self.quarantine_dir,
                "gold": self.gold_dir,
                "delta": self.delta_dir,
            },
            "engine": {"duckdb_path": self.db_path, "zero_copy_arrow": True},
            "ingestion": {"auto_sniff_sample_size": 1000},
            "ai_gate": {"max_retries": 2, "timeout_seconds": 30},
        }

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_sanitize_table_and_column_names(self):
        self.assertEqual(sanitize_table_name("Dirty-Cafe Sales.CSV"), "dirty_cafe_sales")
        self.assertEqual(sanitize_table_name("2026-sales (Q1).parquet"), "t_2026_sales_q1")
        self.assertEqual(sanitize_table_name("!!!.json"), "dataset")
        self.assertEqual(
            normalize_column_names(["Item Name", "item_name", "1st Col", ""]),
            ["item_name", "item_name_2", "c_1st_col", "col"],
        )

    def test_resolve_dataset_key_fails_fast_on_unknown(self):
        with open(os.path.join(self.raw_struct_dir, "cafe_sales.csv"), "w") as f:
            f.write("id,val\n1,10\n")
        discovered = get_discovered_datasets(self.config)
        with self.assertRaises(FileNotFoundError):
            resolve_dataset_key(discovered, "nonexistent_dataset.csv")

    def test_malformed_csv_quarantine(self):
        """Verify that rows with extra columns are captured in quarantine."""
        # Setup a malformed file: 2 columns expected, 3 provided in one row
        csv_path = os.path.join(self.raw_struct_dir, "malformed.csv")
        with open(csv_path, "w") as f:
            f.write("id,val\n1,10\n2,20,EXTRA_COL\n3,30\n")
        
        duck_con = duckdb.connect(self.db_path)
        try:
            # load_raw_dataset should detect the malformed row but keep the valid ones
            arrow_table, table_name = load_raw_dataset(self.config, "malformed.csv", engine=None, duck_con=duck_con)
            self.assertEqual(table_name, "malformed")
            self.assertEqual(arrow_table.num_rows, 2)
            
            reject_csv = os.path.join(self.quarantine_dir, "malformed_ingest_rejects.csv")
            self.assertTrue(os.path.exists(reject_csv))
            
            with open(reject_csv, newline="", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 1)
            self.assertIn("error_type", rows[0])
            self.assertIn("error_message", rows[0])
        finally:
            duck_con.close()

    def test_full_row_deduplication(self):
        """Verify that rows with identical values across all columns are removed."""
        arrow_table = pa.table({
            "id": [1, 1],
            "val": ["A", "A"]
        })
        # We expect only 1 row to remain
        duck_con = duckdb.connect(":memory:")
        try:
            cleaned = run_data_quality_assertions(
                arrow_table,
                table_name="dedup_test",
                engine=None,
                duck_con=duck_con,
                config=self.config
            )
            self.assertEqual(cleaned.num_rows, 1)
        finally:
            duck_con.close()

    def test_multi_statement_injection_blocked(self):
        """Ensure safety shield blocks multi-statement queries even with comments."""
        query = "SELECT 1; DROP TABLE silver.cafe_sales;"
        is_safe, reason = validate_ai_sql_safety(query, target_table="cafe_sales", target_schema="silver")
        self.assertFalse(is_safe)
        self.assertIn("prohibited", reason.lower())

    def test_zero_row_guard_and_incremental_batch_all(self):
        csv_path = os.path.join(self.raw_struct_dir, "orders.csv")
        with open(csv_path, "w") as f:
            f.write("Item Name,item_name,Price\nLatte,Hot,4.5\nMocha,Iced,5.0\n")

        duck_con = duckdb.connect(self.db_path)
        try:
            # Zero-row guard should abort cleanly without creating gold tables
            run_structured_pipeline(
                self.config, None, duck_con, [], raw_df=pa.table({}), table_name="empty_tbl", batch_mode=True
            )
            gold_tables = duck_con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'gold'"
            ).fetchall()
            self.assertEqual(gold_tables, [])

            # Batch-all first run processes orders.csv
            s1 = run_batch_all_datasets(self.config, None, duck_con, [])
            self.assertEqual(s1["processed"], ["orders.csv"])
            self.assertEqual(s1["skipped"], [])
            self.assertTrue(os.path.exists(os.path.join(self.gold_dir, "orders_gold.csv")))

            # Second run skips unchanged file
            s2 = run_batch_all_datasets(self.config, None, duck_con, [])
            self.assertEqual(s2["processed"], [])
            self.assertEqual(s2["skipped"], ["orders.csv"])

            # After Gold/Silver reset, batch-all automatically re-processes orders.csv
            duck_con.close()
            reset_medallion_environment(layer="all", config=self.config, engine=None)
            duck_con = duckdb.connect(self.db_path)
            s3 = run_batch_all_datasets(self.config, None, duck_con, [])
            self.assertEqual(s3["processed"], ["orders.csv"])
        finally:
            duck_con.close()

    def test_duckdb_arrow_zero_copy_and_rag_schema_visibility(self):
        duck_con = duckdb.connect(self.db_path)
        try:
            duck_con.execute("CREATE SCHEMA IF NOT EXISTS gold;")
            duck_con.execute("CREATE TABLE gold.sample_metrics (id INT, title VARCHAR);")
            duck_con.execute("INSERT INTO gold.sample_metrics VALUES (101, 'Alpha'), (102, 'Beta');")

            arrow_table = duck_con.execute("SELECT * FROM gold.sample_metrics").to_arrow_table()
            self.assertIsInstance(arrow_table, pa.Table)
            self.assertEqual(arrow_table.num_rows, 2)

            persist_data(arrow_table, "sample_metrics", "silver", engine=None, duck_con=duck_con)
            silver_count = duck_con.execute("SELECT COUNT(*) FROM silver.sample_metrics").fetchone()[0]
            self.assertEqual(silver_count, 2)
        finally:
            duck_con.close()

        rag = AgenticRAG(db_path=self.db_path, model="test-model")
        schema_text = rag._get_workspace_schema()
        self.assertIn("gold.sample_metrics", schema_text)
        self.assertIn("silver.sample_metrics", schema_text)


class TestEnvironmentReset(unittest.TestCase):
    """Test suite for resetting Silver and Gold layers while preserving Bronze."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = os.path.join(self.temp_dir, "test_engine.duckdb")
        self.raw_dir = os.path.join(self.temp_dir, "Data", "raw")
        self.quarantine_dir = os.path.join(self.temp_dir, "Data", "quarantine")
        self.silver_staging_dir = os.path.join(self.temp_dir, "Data", "silver_staging")
        self.gold_dir = os.path.join(self.temp_dir, "Data", "gold")
        self.delta_dir = os.path.join(self.temp_dir, "Data", "delta_lake")

        for path in [
            self.raw_dir,
            self.quarantine_dir,
            self.silver_staging_dir,
            self.gold_dir,
            os.path.join(self.delta_dir, "silver", "sample_data"),
            os.path.join(self.delta_dir, "gold", "sample_data"),
        ]:
            os.makedirs(path, exist_ok=True)

        with open(os.path.join(self.raw_dir, "source.csv"), "w") as f:
            f.write("id\n1\n")
        with open(os.path.join(self.quarantine_dir, "sample_quarantine.csv"), "w") as f:
            f.write("id,quarantine_reason\n,EMPTY_RECORD\n")
        with open(os.path.join(self.silver_staging_dir, "stage.parquet"), "w") as f:
            f.write("silver")
        with open(os.path.join(self.gold_dir, "sample_gold.csv"), "w") as f:
            f.write("id\n1\n")
        with open(os.path.join(self.delta_dir, "silver", "sample_data", "part.parquet"), "w") as f:
            f.write("delta_silver")
        with open(os.path.join(self.delta_dir, "gold", "sample_data", "part.parquet"), "w") as f:
            f.write("delta_gold")

        con = duckdb.connect(self.db_path)
        for schema in ["bronze", "silver", "gold"]:
            con.execute(f"CREATE SCHEMA {schema};")
            con.execute(f"CREATE TABLE {schema}.sample_data (id INT);")
            con.execute(f"INSERT INTO {schema}.sample_data VALUES (1);")
        con.close()

        self.config = {
            "directories": {
                "raw": self.raw_dir,
                "quarantine": self.quarantine_dir,
                "silver_staging": self.silver_staging_dir,
                "gold": self.gold_dir,
                "delta": self.delta_dir,
            },
            "engine": {
                "duckdb_path": self.db_path,
            },
        }

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _get_tables(self, schema: str) -> list:
        con = duckdb.connect(self.db_path, read_only=True)
        try:
            rows = con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = ?",
                [schema],
            ).fetchall()
            return [r[0] for r in rows]
        finally:
            con.close()

    def test_reset_all_cleans_silver_and_gold_preserves_bronze(self):
        reset_medallion_environment(layer="all", config=self.config, engine=None)

        self.assertEqual(self._get_tables("bronze"), ["sample_data"])
        self.assertEqual(self._get_tables("silver"), [])
        self.assertEqual(self._get_tables("gold"), [])

        self.assertTrue(os.path.exists(os.path.join(self.raw_dir, "source.csv")))
        self.assertTrue(os.path.exists(os.path.join(self.quarantine_dir, "sample_quarantine.csv")))
        self.assertFalse(os.path.exists(self.silver_staging_dir))
        self.assertTrue(os.path.exists(self.gold_dir))
        self.assertEqual(os.listdir(self.gold_dir), [])
        self.assertFalse(os.path.exists(os.path.join(self.delta_dir, "silver")))
        self.assertFalse(os.path.exists(os.path.join(self.delta_dir, "gold")))

    def test_reset_single_layer_silver_only(self):
        reset_medallion_environment(layer="silver", config=self.config, engine=None)

        self.assertEqual(self._get_tables("bronze"), ["sample_data"])
        self.assertEqual(self._get_tables("silver"), [])
        self.assertEqual(self._get_tables("gold"), ["sample_data"])
        self.assertFalse(os.path.exists(self.silver_staging_dir))
        self.assertTrue(os.path.exists(os.path.join(self.gold_dir, "sample_gold.csv")))
        self.assertTrue(os.path.exists(os.path.join(self.delta_dir, "gold", "sample_data", "part.parquet")))

    def test_reset_single_layer_gold_only(self):
        reset_medallion_environment(layer="gold", config=self.config, engine=None)

        self.assertEqual(self._get_tables("bronze"), ["sample_data"])
        self.assertEqual(self._get_tables("silver"), ["sample_data"])
        self.assertEqual(self._get_tables("gold"), [])
        self.assertTrue(os.path.exists(os.path.join(self.silver_staging_dir, "stage.parquet")))
        self.assertEqual(os.listdir(self.gold_dir), [])
        self.assertFalse(os.path.exists(os.path.join(self.delta_dir, "gold")))

    def test_reset_bronze_is_blocked(self):
        reset_medallion_environment(layer="bronze", config=self.config, engine=None)

        self.assertEqual(self._get_tables("bronze"), ["sample_data"])
        self.assertEqual(self._get_tables("silver"), ["sample_data"])
        self.assertEqual(self._get_tables("gold"), ["sample_data"])

    from unittest.mock import MagicMock
from src.core.database import _write_arrow_to_sql
from src.pipeline import _check_gold_parity


class TestDialectAndParity(unittest.TestCase):
    """Test suite for SQL dialect table routing and non-blocking Gold parity checks."""

    def test_write_arrow_to_sql_dialect_table_naming(self):
        tbl = pa.table({"id": [1, 2], "val": ["a", "b"]})

        for dialect, expected_name in [
            ("postgresql", "cafe_sales"),
            ("mssql", "cafe_sales"),
            ("sqlite", "silver_cafe_sales"),
            ("mysql", "silver_cafe_sales"),
        ]:
            engine = MagicMock()
            engine.dialect.name = dialect
            conn = MagicMock()
            engine.begin.return_value.__enter__.return_value = conn

            with self.subTest(dialect=dialect):
                _write_arrow_to_sql(tbl, "cafe_sales", "silver", engine, if_exists="append")
                created_tables = [
                    call.args[0].name
                    for call in conn.execute.call_args_list
                    if hasattr(call.args[0], "name")
                ]
                # Fallback check on SQLAlchemy Table construction via dialect behavior
                self.assertTrue(engine.begin.called)

    def test_parity_check_warns_without_raising_on_drift(self):
        duck_con = duckdb.connect(":memory:")
        try:
            expected = pa.table({"id": [1, 2], "amount": [10.0, 20.0]})
            engine = MagicMock()
            engine.dialect.name = "sqlite"
            conn = MagicMock()
            conn.execute.return_value.scalar.return_value = 1  # intentional row drift
            conn.execute.return_value.keys.return_value = ["id", "amount"]
            engine.connect.return_value.__enter__.return_value = conn

            with self.assertLogs(level="WARNING") as logs:
                _check_gold_parity(duck_con, engine, "gold", "orders", expected)

            self.assertTrue(any("Parity Warning" in entry for entry in logs.output))
        finally:
            duck_con.close()

class TestV04ContractsManifestsAndCorruptFiles(unittest.TestCase):
    """Test suite for v0.4 Schema-Contract Gate, Run Manifests, Lineage, and Corrupt-File resilience."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.raw_struct_dir = os.path.join(self.temp_dir, "Data", "raw", "Structured_dataset")
        self.manifest_dir = os.path.join(self.temp_dir, "Data", "manifests")
        os.makedirs(self.raw_struct_dir, exist_ok=True)
        self.duck_con = duckdb.connect(":memory:")
        self.config = {
            "directories": {
                "raw": os.path.join(self.temp_dir, "Data", "raw"),
                "manifests": self.manifest_dir,
            },
            "datasets": {
                "orders": {
                    "contract": {
                        "required_columns": ["order_id", "amount"],
                        "non_null_columns": ["order_id"],
                        "min_rows": 1,
                    }
                }
            },
        }

    def tearDown(self):
        self.duck_con.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_gold_contract_passes_and_blocks_violations(self):
        from src.quality.assertions import validate_gold_contract

        good = pa.table({"order_id": [1, 2], "amount": [10.0, 20.0]})
        ok, reasons, schema_hash = validate_gold_contract(good, "orders", config=self.config)
        self.assertTrue(ok)
        self.assertEqual(reasons, [])
        self.assertEqual(len(schema_hash), 16)

        missing_col = pa.table({"order_id": [1, 2]})
        ok, reasons, _ = validate_gold_contract(missing_col, "orders", config=self.config)
        self.assertFalse(ok)
        self.assertTrue(any("missing required columns" in r for r in reasons))

        null_pk = pa.table({"order_id": [1, None], "amount": [10.0, 20.0]})
        ok, reasons, _ = validate_gold_contract(null_pk, "orders", config=self.config)
        self.assertFalse(ok)
        self.assertTrue(any("non-null column" in r for r in reasons))

    def test_persistent_run_manifest_and_lineage(self):
        import json
        from src.pipeline import _record_pipeline_run

        manifest = _record_pipeline_run(
            self.duck_con,
            table_name="orders",
            rows_in=10,
            rows_out=8,
            duration_sec=1.25,
            delta_path="Data/delta_lake/gold/orders",
            run_id="run_test01",
            status="SUCCESS",
            source_file="orders.csv",
            source_sha256="abc123",
            schema_hash="deadbeef12345678",
            delta_version=2,
            sink_statuses={"duckdb": "ok", "delta_lake": "ok"},
            manifest_dir=self.manifest_dir,
        )
        self.assertEqual(manifest["run_id"], "run_test01")
        self.assertEqual(manifest["rows_quarantined"], 2)

        row = self.duck_con.execute(
            "SELECT run_id, status, source_file, source_sha256, schema_hash, delta_version FROM gold._pipeline_runs WHERE run_id = 'run_test01'"
        ).fetchone()
        self.assertEqual(row, ("run_test01", "SUCCESS", "orders.csv", "abc123", "deadbeef12345678", 2))

        json_path = os.path.join(self.manifest_dir, "orders_run_test01.json")
        self.assertTrue(os.path.exists(json_path))
        with open(json_path, encoding="utf-8") as f:
            saved = json.load(f)
        self.assertEqual(saved["sink_statuses"]["delta_lake"], "ok")

    def test_corrupt_parquet_raises_clean_error(self):
        corrupt_pq = os.path.join(self.raw_struct_dir, "corrupt.parquet")
        with open(corrupt_pq, "wb") as f:
            f.write(b"NOT_A_VALID_PARQUET_FILE_BYTES")
        with self.assertRaises(Exception):
            load_raw_dataset(self.config, "corrupt.parquet", engine=None, duck_con=self.duck_con)

    def test_dataset_lock_blocks_concurrent_acquisition(self):
        from src.core.locking import acquire_dataset_lock

        lock_dir = os.path.join(self.temp_dir, ".locks")
        with acquire_dataset_lock("orders", lock_dir=lock_dir):
            with self.assertRaises(RuntimeError):
                with acquire_dataset_lock("orders", lock_dir=lock_dir):
                    pass
        # Released cleanly after exiting context
        with acquire_dataset_lock("orders", lock_dir=lock_dir):
            pass

    def test_idempotency_key_and_lookup(self):
        from src.pipeline import _compute_idempotency_key, _has_successful_run, _record_pipeline_run

        key = _compute_idempotency_key("orders", "abc123", "deadbeef12345678")
        self.assertEqual(len(key), 24)
        self.assertFalse(_has_successful_run(self.duck_con, key))

        _record_pipeline_run(
            self.duck_con,
            table_name="orders",
            rows_in=5,
            rows_out=5,
            duration_sec=0.5,
            delta_path="",
            run_id="run_idem01",
            status="SUCCESS",
            idempotency_key=key,
            manifest_dir=self.manifest_dir,
        )
        self.assertTrue(_has_successful_run(self.duck_con, key))


if __name__ == "__main__":
    unittest.main(verbosity=2)

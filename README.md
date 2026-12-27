# Data Engine: A Configuration-Driven Local Lakehouse & ETL Pipeline (v0.4)

## 🚀 Architectural Vision

This engine is built to enforce a **strict separation of infrastructure and configuration**. Instead of hardcoding transformation logic for every new dataset, pipeline behavior is controlled by a single declarative YAML matrix (`config/pipeline.yaml`), while local credentials live strictly in `.env` (gitignored, templated by `.env.example`). This keeps execution code lean, fast, and scalable across data streams without cloud lock-in.

At its core, this project solves a high-friction problem in data science and data engineering: **eliminating the 80% data wrangling tax** (null distributions, duplicate records, malformed CSV rows, schema inconsistencies, and manual deduplication) so data scientists and analytics practitioners can spend 100% of their focus on the **20% high-value modeling, predictive features, and business insights**.

### Target Audience & Use Case
- **Data Scientists & Analytics Practitioners:** Clean, versioned Gold data (DuckDB OLAP, Delta Lake Parquet, and CSV) ready for ML training or BI tools without mechanical data hygiene chores.
- **Data & Analytics Engineers:** Multi-format pipelines backed by automated Data Quality (DQ) assertion gates, Dead-Letter Queues (DLQ), ACID snapshots, and dual-engine persistence.
- **Enterprise Operations & IT:** Organizations running legacy backend systems (such as Progress OpenEdge PASOE REST APIs) that need modern, local-first extraction routes without production database locks.

### Key Capabilities
- **Zero-Pandas Core Engine (DuckDB C++ + Apache Arrow Zero-Copy):** All ingestion, DQ deduplication, imputation, schema normalization, SQL AI transforms, Delta Lake writes, and Gold CSV/Parquet exports execute out-of-core on DuckDB SQL and bounded Apache Arrow `RecordBatchReader` streams (`run_duckdb_quality_assertions()`, `validate_gold_contract_duckdb()`, `fetch_record_batch()`).
- **Polished Terminal Workbench UX (`src/core/ui.py`):** Unified macOS-dark `Rich` theme, interactive TTY-aware `Questionary` menus (with safe `input()` fallback), crisp aligned Arrow tables, and `Humanize` runtime telemetry.
- **Medallion Data Architecture (`bronze` ➔ `silver` ➔ `gold`):**
  - **Bronze Layer (Immutable Raw Landing & Reject Capture):** Multi-format imports (`.csv`, `.json`, `.parquet`, `.xlsx`) and live OpenEdge REST streams persisted to DuckDB + external SQL staging (`PostgreSQL`, `MySQL`, or `SQL Server`). CSV parse errors (`store_rejects=True`) are captured in `Data/quarantine/` rather than silently dropped.
  - **Bronze DQ Gate & Dead-Letter Quarantine:** O(1) Arrow bitmap null profiling, empty-row and duplicate detection (supporting config-driven `primary_key`), declarative YAML `imputation` rules, `Rich` gate panels, and auditable quarantine artifacts.
  - **Silver Layer (Standardization & AI Gate):** Deterministic SQL-safe column normalization and deduplication, plus an interactive local Ollama SQL gate guarded by a multi-statement/immutability Safety Shield and automated compiler self-healing.
  - **Gold Layer (Schema-Contract Gate, ACID Delta Lake & Exports):** Validates config-driven schema contracts (`required_columns`, `non_null_columns`, `min_rows`) before overwriting Gold, then materializes analytical tables into DuckDB `gold.*`, external SQL staging, ACID versioned Delta Lake tables (`Data/delta_lake/gold/`) with time-travel inspection, and streaming CSV/Parquet exports (`Data/gold/`).
- **Incremental Batch Processing, Manifests & Lineage (`--batch --all`):** SHA-256 checksum watermarking in `bronze._ingestion_manifest` skips unchanged files automatically, while every run logs `run_id`, `status`, `source_file`, `source_sha256`, `schema_hash`, `delta_version`, `idempotency_key`, and per-sink `sink_statuses` to both `gold._pipeline_runs` and `Data/manifests/*.json`.
- **Per-Dataset Run Locking:** Non-blocking advisory file locks (`Data/.locks/<table_name>.lock`) prevent concurrent local workers from overwriting the same dataset mid-run.
- **Dual-LLM Local AI Strategy (via Ollama):**
  - **Gemma / Llama:** Deterministic SQL transformations with `TRY_CAST` guardrails and compiler-trace self-healing retries at the Silver gate.
  - **DeepSeek-R1:** Chain-of-thought RAG exploration across all Medallion schemas (`gold`, `silver`, `bronze`) via `src/agent_rag.py`.

## 🎥 Project Demos & Walkthroughs
You can view the full video walkthroughs for this data engine project here:
- [Watch Data Engine & RAG Demo Recordings (Google Drive)](https://drive.google.com/drive/folders/1e2bHdWj3m2JS6KJWUOHKyqvh39ctSbOn)

---

## 📐 System Architecture Diagrams

### 1. High-Level Data Flow Topology

```text
  [ Raw Data Sources / OpenEdge Stream ]
  ├── .csv     (DuckDB C++ read_csv_auto + store_rejects DLQ)
  ├── .parquet (DuckDB C++ read_parquet)
  ├── .json    (DuckDB C++ read_json_auto)
  ├── .xlsx    (openpyxl read-only stream ➔ PyArrow)
  └── OpenEdge (PASOE REST API ➔ PyArrow)
           │
           ▼
┌─────────────────────────────────────────────────────────────────┐
│    MODULAR MEDALLION ORCHESTRATOR (Rich + Questionary + Humanize) │
│        src/pipeline.py (Interactive CLI & --batch/--all)        │
└────────┬────────────────────────────────────────────────────────┘
         │  Apache Arrow Zero-Copy Buffers (Zero Pandas)
         ▼
┌─────────────────────────────────────────────────────────────────┐
│                  DUAL-ENGINE PERSISTENCE LAYER                  │
│             (DuckDB OLAP + External SQL Staging Sync)           │
│                                                                 │
│   ┌────────────────┐     ┌────────────────┐     ┌───────────┐   │
│   │  BRONZE SCHEMA │ ──► │  SILVER SCHEMA │ ──► │GOLD SCHEMA│   │
│   │  (+ DLQ/Manifest)    │ (Cleaned/AI)   │     │(Curated)  │   │
│   └────────────────┘     └───────┬────────┘     └─────┬─────┘   │
└──────────────────────────────────┼────────────────────┼─────────┘
                                   │                    │
                                   ▼                    ├──────────────────┐
                           ┌───────────────┐            ▼                  ▼
                           │ Local AI Gate │    ┌───────────────┐  ┌───────────────┐
                           │ (Safety Shield│    │ Delta Lake    │  │ Gold CSV &    │
                           │ + Self-Heal)  │    │ (ACID + Time  │  │ Parquet (COPY)│
                           └───────────────┘    │  Travel)      │  └───────────────┘
                                                └───────────────┘
                                                        │
                                                        ▼
                           ┌─────────────────────────────────────┐
                           │ Interactive Agentic RAG Chatbot     │
                           │ (`src/agent_rag.py` via DeepSeek-R1)│
                           └─────────────────────────────────────┘
```

### 2. Modular Package Layout

```text
Data Factory/
├── .env.example                   # Tracked credential template (MYSQL_*, POSTGRES_*, MSSQL_*)
├── config/
│   └── pipeline.yaml              # Declarative paths, local_db URI template, AI limits, contracts & rules
├── src/
│   ├── core/
│   │   ├── config.py              # YAML loader with path resolution & safe defaults
│   │   ├── database.py            # DuckDB zero-copy + bounded RecordBatchReader SQL staging sync
│   │   ├── locking.py             # Per-dataset advisory file locking (fcntl.flock)
│   │   └── ui.py                  # Shared macOS-dark Rich theme, gate panels & Arrow table renderer
│   ├── ingestion/
│   │   ├── readers.py             # DuckDB C++ & openpyxl readers, identifier sanitizer, rejects
│   │   └── openedge.py            # Progress OpenEdge PASOE REST connector
│   ├── quality/
│   │   └── assertions.py          # In-memory & out-of-core DuckDB DQ, DLQ, imputation & Gold contracts
│   ├── transformations/
│   │   ├── safety.py              # SQL Safety Shield (comment/multi-stmt/Bronze guard)
│   │   ├── self_healing.py        # Ollama compiler-trace retry loop
│   │   └── ai_gate.py             # Interactive LLM SQL transformation gate & Direct DuckDB SQL Shell
│   ├── storage/
│   │   └── delta_lake.py          # ACID Delta Lake writer & time-travel explorer
│   ├── pipeline.py                # Master Orchestrator CLI (--batch, --all, --duckdb-only, --inspect-delta)
│   ├── agent_rag.py               # Medallion-aware DuckDB RAG assistant
│   └── reset.py                   # Safe Silver & Gold reset utility (preserves Bronze)
└── tests/
    └── test_engine.py             # Automated unittest verification suite (make test — 30 tests)
```

---

# 🛠️ Step-by-Step Installation & Execution Guide

### Prerequisites
- **Git**
- **Python 3.10+**
- **Ollama** installed locally with desired models pulled (e.g., `ollama pull gemma4:e4b`).
- **Docker & Docker Compose** (optional, for containerized external SQL staging infrastructure).

### 🚀 Quick Start (1-Command Workflow)

If you have `make` installed on your machine, you can run:

```bash
make setup   # Install dependencies & start local DB container (if configured)
make mock    # Start the Progress OpenEdge mock server
make run     # Launch the Master Orchestrator Pipeline (Interactive)
make batch   # Run the Master Orchestrator in Headless Batch Mode
make test    # Run Automated Verification & Regression Suite
make rag     # Launch the Agentic RAG Knowledge Layer
make reset   # Reset Silver & Gold layers (preserves Bronze raw/quarantine data)
make clean   # Stop Docker containers and clean local database/log state
```

Useful CLI flags on `src/pipeline.py`:
```bash
python -u src/pipeline.py --batch --dataset dirty_cafe_sales.csv   # Process one dataset headlessly
python -u src/pipeline.py --batch --all                            # Incrementally process all changed datasets
python -u src/pipeline.py --batch --all --force                    # Force re-processing ignoring SHA-256 manifest
python -u src/pipeline.py --duckdb-only                            # Run on embedded DuckDB only (no external SQL sync)
python -u src/pipeline.py --inspect-delta                          # Open Delta Lake snapshot time-travel explorer
python -u src/reset.py --layer gold                                   # Reset only Gold (or silver / all)
```

### Interactive Silver Modes & Direct DuckDB SQL Shell
At the Silver gate (or via Master Menu option `[4] Direct DuckDB SQL Console`), you can work **with or without Ollama and an external database**:
- **Ollama AI Chat:** Includes column distinct-value hints (preserving exact tokens like `'UNKNOWN'` / `'ERROR'`), automatic 15-row previews after SQL mutations, self-healing retries, and `done` / `.done` exit.
- **Direct DuckDB SQL Shell (Zero LLM / Zero External DB):** Supports multi-line queries ending with `;`, `--` comments, Bronze immutability protection, and quick Silver shortcuts:
  - `.preview` — preview top 15 rows
  - `.profile` — run DuckDB `SUMMARIZE` profiling
  - `.columns` — list exact column names & types
  - `.clean` — trim strings and nullify `'ERROR'`, `'UNKNOWN'`, `'N/A'`, `''` across text columns
  - `.dedup [col]` — deduplicate by primary key (or full row)
  - `.done` — exit back to Silver review / Gold promotion
- **Storage Mode Toggle (`[5]` on Master Menu):** Switch dynamically between `DuckDB + Database` and `DuckDB OLAP Only`.

### Step-by-Step Terminal Setup (macOS / Linux)

1. **Clone & activate virtual environment:**
   ```bash
   git clone https://github.com/Lesedi-code/Data-Engine.git
   cd "Data-Engine"
   python3 -m venv venv
   source venv/bin/activate
   ```
2. **Install dependencies & configure local credentials:**
   ```bash
   pip install -r requirements.txt
   cp .env.example .env       # Fill in local passwords (never committed; .env is gitignored)
   ```
3. **Start optional services:**
   ```bash
   docker-compose up -d       # Optional external SQL staging container
   ollama serve               # Optional local LLM service
   ```
4. **Verify installation & run:**
   ```bash
   make test
   make run
   ```

> **Note:** External SQL staging (`PostgreSQL`, `MySQL`, `SQL Server`) and Ollama are both optional. If the configured `local_db` is offline, the engine runs natively on DuckDB (`data_engine.duckdb`). If Ollama is offline, the AI transformation gate is safely skipped.

### For Windows (PowerShell / Command Prompt)

```powershell
git clone https://github.com/Lesedi-code/Data-Engine.git
cd "Data-Engine"
python -m venv venv
# PowerShell: .\venv\Scripts\Activate.ps1
# CMD:        venv\Scripts\activate.bat

pip install --upgrade pip
pip install -r requirements.txt
docker-compose up -d
ollama serve
python src/mock_openedge_server.py
python -u src/pipeline.py
```

---

# 🧠 Engineering Design & Architecture Decisions (The "Why")

### 1. Why We Eliminated Pandas From the Core Engine (DuckDB + Apache Arrow Zero-Copy)
- **The Problem:** Early versions of Python pipelines materialize full tables as Pandas DataFrames (`df = table.to_pandas()`, `df.to_csv()`) for null checks, deduplication, and exports. That duplicates memory buffers across Python and C, blows up RAM on large datasets (OOM crashes), and breaks out-of-core execution.
- **The Solution:** Every core module (`ingestion`, `quality`, `transformations`, `storage`, `database`, `pipeline`, `agent_rag`) now operates exclusively on **Apache Arrow tables** and **DuckDB vectorized SQL**:
  - Null profiling reads Arrow validity bitmaps in $O(1)$ without scanning cells.
  - Empty-row detection, `primary_key` deduplication, and YAML `imputation` run inside DuckDB SQL (`ROW_NUMBER() OVER (...)`, `COALESCE`).
  - Gold CSV exports stream straight from C++ via `COPY gold.<table> TO ... (HEADER, DELIMITER ',')`.
  - External SQL staging synchronization streams Arrow RecordBatches in bounded 10,000-row chunks via SQLAlchemy instead of loading whole tables into Python memory.
- **The Why:** Memory stays flat and predictable on consumer hardware while maintaining C++ throughput — eliminating the exact bottleneck that kills Pandas ETL scripts in production.

### 2. Why CLI-First Over a Custom Web GUI
- **The Problem:** Building and maintaining a custom web GUI introduces frontend build chains, backend server state, CORS/auth boilerplate, and slower iteration cycles for something meant to run at terminal speed.
- **The Solution:** Keep the engine 100% CLI-driven (`make run`, `make batch`, `make test`, `make reset`) with `Rich` panels/tables, `Questionary` menus, `Humanize` telemetry, and bounded previews (`tabulate` over 15-row Arrow slices). When visual table exploration is helpful, practitioners already have native DuckDB UI (`duckdb -ui data_engine.duckdb`), IDE database explorers (DBeaver, pgAdmin, MySQL Workbench), or downstream BI tools connected directly to Gold artifacts.
- **The Why:** Maximum execution speed, zero UI maintenance overhead, and clean decoupling between the data engine and downstream consumers.

### 3. Why Fail-Fast Resolution, Reject Capture & Hardened SQL Guardrails
- **The Problem:** Silent failures destroy trust in data platforms — e.g., silently picking a default dataset when a CLI filename has a typo, silently dropping malformed CSV lines (`ignore_errors=True`), or allowing LLM-generated SQL comments (`/* ... */`) and multi-statement `;` injections to bypass regex guards.
- **The Solution:**
  - `resolve_dataset_key()` fails fast with a clear `FileNotFoundError` on unknown `--dataset` names.
  - DuckDB `read_csv_auto(..., store_rejects=True)` routes malformed CSV rows to `Data/quarantine/*_ingest_rejects.csv` instead of discarding them.
  - `validate_ai_sql_safety()` strips comments, blocks multi-statement `;` injections, enforces Bronze immutability, and verifies target confinement across `CREATE`, `INSERT`, `UPDATE`, `DELETE`, `ALTER`, `DROP`, and `MERGE`.
- **The Why:** Every bad row is auditable, every mistyped batch job fails loudly, and AI-generated SQL cannot mutate upstream Bronze raw data or unintended tables.

### 4. Why Incremental SHA-256 Manifests & ACID Delta Lake
- **The Problem:** Re-ingesting unchanged multi-hundred-MB raw files wastes compute, while plain CSV overwrites leave zero audit trail if upstream data corrupts a Gold output.
- **The Solution:** `--batch --all` hashes raw files (`SHA-256`), skips unchanged files whose `gold.*` target already exists, logs every execution to `gold._pipeline_runs`, and commits Gold tables to **Delta Lake** (`Data/delta_lake/gold/`) with snapshot time-travel.
- **The Why:** Gives local workflows the reliability guarantees of Databricks Auto Loader + Delta Lake at zero cloud cost.

### 5. Configuration-Driven, Secrets Separation & Multi-Dialect Connections
- **Secrets Separation (`.env` vs `.env.example` vs `config/pipeline.yaml`):**
  - **`.env` (gitignored):** Holds live local credentials (`MYSQL_*`, `POSTGRES_*`, `MSSQL_*`). Never committed.
  - **`.env.example` (tracked):** Documents required environment variables using `change_me` placeholders.
  - **`config/pipeline.yaml` (tracked):** Reserved strictly for non-secret topology, paths, contracts, dataset rules, and placeholder URI templates (`change_me`).
  - **External SQL Staging (`targets.local_db.connection_uri`, with fallback to `targets.local_postgres.connection_uri`):** Supports PostgreSQL (`psycopg2-binary`), MySQL (`mysql-connector-python`), and Microsoft SQL Server (`pymssql` or optional `pyodbc`). Startup probes verify schema `CREATE` privileges and emit clear remediation SQL if restricted.
  - **OpenEdge Endpoint (`sources.openedge.base_url`):** Configurable REST endpoint for live PASOE streams.
  - **Pipeline Rules:** Paths (`raw`, `quarantine`, `gold`, `delta`, `manifests`), `duckdb_path`, `auto_sniff_sample_size`, `ai_gate` retries/timeouts, and per-dataset `primary_key`, `deduplicate`, `drop_empty`, `imputation`, and `contract` rules live in YAML, not hardcoded in Python.
- **Graceful Degradation (Embedded DuckDB Mode):** If no external database or Ollama service is reachable (ideal for students and local edge runs), the engine operates 100% natively on embedded DuckDB (`data_engine.duckdb`) with structured logging in `pipeline_execution.log`.

### 6. Backend Compatibility & Permissions Matrix

| Backend | Status | Schema / Table Mapping | Driver (`requirements.txt`) | Notes |
| --- | --- | --- | --- | --- |
| **DuckDB** | Live-verified | `bronze.*`, `silver.*`, `gold.*` | `duckdb` | Primary embedded OLAP engine; works offline (`--duckdb-only`) |
| **PostgreSQL** | Live-verified | `bronze.*`, `silver.*`, `gold.*` | `psycopg2-binary` | Startup auto-provisions schemas and attempts `silver`/`gold` ownership transfer |
| **MySQL** | Live-verified (local) | `<layer>_<table>` | `mysql-connector-python` | Verified against local `staging_db` with full Bronze/Silver/Gold parity |
| **SQLite** | Unit-tested | `<layer>_<table>` | `SQLAlchemy` (built-in) | Flat prefixed tables (no nested schemas); verified in `tests/test_engine.py` |
| **SQL Server (`mssql`)** | Dialect-handled | `[bronze]`, `[silver]`, `[gold]` | `pymssql` (or `pyodbc`) | Routing implemented; not yet live-verified in CI/staging |

> **One-time PostgreSQL privilege repair:** If a non-superuser role still reports missing `CREATE` privileges on `silver` or `gold` at startup, run `ALTER SCHEMA silver OWNER TO <engine_user>; ALTER SCHEMA gold OWNER TO <engine_user>;` as a Postgres superuser, or run with `--duckdb-only`.

### 7. Why Schema Contracts, Persistent Run Manifests & Per-Dataset Locking
- **The Problem:**
  1. Bronze DQ cleans bad *rows*, but an upstream column rename or an accidental Silver SQL edit could still drop a required column or introduce nulls into a primary key right before Gold overwrite.
  2. Multi-sink writes (DuckDB + external SQL + Delta Lake + CSV/Parquet) could silently diverge if one sink failed, without a single run-level audit record tying a Gold snapshot back to its input file and schema.
  3. Two local processes targeting the same dataset could race and overwrite Gold/Delta artifacts mid-flight.
- **The Solution:**
  - **Pre-Gold Schema-Contract Gate (`validate_gold_contract()` / `validate_gold_contract_duckdb()` in `src/quality/assertions.py`):** Evaluates config-driven `datasets.<name>.contract` rules (`required_columns`, `non_null_columns`, `min_rows`) and computes a deterministic 16-char `schema_hash` before any Gold write (in-memory Arrow or out-of-core DuckDB SQL). On failure, Gold is left untouched and the run is recorded as `CONTRACT_FAILED`.
  - **Persistent Run Manifests & Lineage (`_record_pipeline_run()` in `src/pipeline.py`):** Writes both `gold._pipeline_runs` and `Data/manifests/<table_name>_<run_id>.json` with `run_id`, `status`, `source_file`, `source_sha256`, `schema_hash`, `delta_version`, `idempotency_key`, and per-sink `sink_statuses`.
  - **Per-Dataset Advisory Lock (`acquire_dataset_lock()` in `src/core/locking.py`):** Uses stdlib `fcntl.flock` (`LOCK_EX | LOCK_NB`) per dataset to fail fast on same-machine concurrent runs for the same table.
- **The Why:** Delivers reliable, auditable, fail-safe ETL for a data practitioner on a single machine with zero new dependencies—while intentionally keeping distributed multi-user locking and external OLAP serving (e.g., ClickHouse) out of scope until multi-node scale is needed.
# BEES Data Engineering — Breweries Pipeline

A production-grade data lake pipeline built on the **medallion architecture** (Bronze → Silver → Gold), consuming data from the [Open Brewery DB API](https://www.openbrewerydb.org/).

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    Apache Airflow (LocalExecutor)                │
│                                                                 │
│  fetch_bronze ──► transform_silver ──► aggregate_gold ──► DQ   │
└─────────────────────────────────────────────────────────────────┘
         │                  │                   │
         ▼                  ▼                   ▼
   ┌──────────┐      ┌──────────────┐    ┌──────────────┐
   │  BRONZE  │      │    SILVER    │    │     GOLD     │
   │  Raw JSON│      │   Parquet    │    │   Parquet    │
   │          │      │  partitioned │    │  aggregated  │
   │execution_│      │  by country  │    │  by type &   │
   │date=...  │      │  /state_prov │    │  location    │
   └──────────┘      └──────────────┘    └──────────────┘
```

### Medallion Layers

| Layer | Format | Partition | Description |
|---|---|---|---|
| **Bronze** | JSON | `execution_date` | Raw API snapshot — zero transformations, full fidelity |
| **Silver** | Parquet (Snappy) | `country / state_province` | Curated: typed, deduplicated, null-normalized |
| **Gold** | Parquet (Snappy) | `execution_date` | Aggregated: brewery count by type and location |

---

## Tech Stack

| Component | Technology |
|---|---|
| Orchestration | Apache Airflow 2.10 (LocalExecutor) |
| Data processing | PySpark 3.5 (local mode) |
| Language | Python 3.11 |
| Storage format | JSON (Bronze), Parquet/Snappy (Silver, Gold) |
| API client | `requests` + `tenacity` (retry with exponential backoff) |
| Containerisation | Docker + Docker Compose |
| Testing | pytest + pytest-mock |
| Linting | ruff |
| CI | GitHub Actions |

---

## Project Structure

```
.
├── dags/
│   └── breweries_pipeline.py       # Airflow DAG — orchestration only
├── src/
│   ├── bronze/
│   │   └── fetch_breweries.py      # Paginated API client + raw JSON persistence
│   ├── silver/
│   │   └── transform_breweries.py  # PySpark: schema, dedup, nulls, Parquet write
│   ├── gold/
│   │   └── aggregate_breweries.py  # PySpark: GROUP BY brewery_type/location
│   └── utils/
│       ├── spark_session.py        # SparkSession factory
│       ├── data_lake.py            # Path resolver (configurable via env var)
│       └── monitoring.py           # Structured logging + timing decorator
├── monitoring/
│   ├── data_quality_checks.py      # Cross-layer DQ invariants
│   └── alerts.md                   # Alert rules and monitoring guide
├── tests/
│   ├── conftest.py                 # Session-scoped SparkSession + fixtures
│   ├── fixtures/
│   │   └── sample_breweries.json  # 20-record fixture (nulls, dupes, whitespace)
│   ├── unit/                       # Layer-by-layer unit tests
│   └── integration/                # Full Bronze→Silver→Gold pipeline test
├── data/                           # Data lake (gitignored except .gitkeep)
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── Dockerfile                      # Airflow + Java 17 + PySpark
├── docker-compose.yml              # postgres + airflow-init + webserver + scheduler
├── requirements.txt
└── .env.example
```

---

## Quick Start

### Prerequisites
- Docker >= 24.0 and Docker Compose >= 2.20
- 4 GB RAM available for Docker

### 1. Clone and configure

```bash
git clone <repository-url>
cd bees-breweries-pipeline
cp .env.example .env
```

Generate a Fernet key for Airflow (required):

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# Paste the output into .env → AIRFLOW__CORE__FERNET_KEY
```

### 2. Build and initialise

```bash
# Build the custom image (Airflow + Java + PySpark)
docker compose build

# Initialise the Airflow database and create the admin user
docker compose up airflow-init
```

### 3. Start the stack

```bash
docker compose up -d airflow-webserver airflow-scheduler
```

### 4. Access the UI

Open [http://localhost:8080](http://localhost:8080) — login: `admin` / `admin`

Unpause the `breweries_pipeline` DAG and trigger a manual run.

### 5. Monitor the run

```bash
# Follow scheduler logs
docker compose logs -f airflow-scheduler

# Inspect the data lake after the run
ls data/bronze/breweries/
ls data/silver/breweries/
ls data/gold/breweries_by_type_location/
```

---

## Running Tests Locally

```bash
# Install dependencies (Python 3.11 + Java 17 required)
pip install -r requirements.txt

# Run all tests with coverage
pytest tests/ -v --cov=src --cov=monitoring --cov-report=term-missing

# Run only unit tests (faster, no file I/O)
pytest tests/unit/ -v

# Run only integration tests
pytest tests/integration/ -v
```

---

## Silver Layer Transformations

| Transformation | Rationale |
|---|---|
| Explicit schema (`StructType`) | Prevents silent type changes between API versions from corrupting downstream layers |
| `cast('double')` on lon/lat | Spec requires cast from string; defensive against future API regressions |
| `trim()` on all string columns | API has trailing spaces in some `state_province` values → would create ghost partitions |
| `dropDuplicates(['id'])` | Natural key dedup — API does not guarantee uniqueness |
| `null → 'unknown'` on partition cols | Parquet partition paths cannot be null; silent data loss otherwise |
| `null → 'unknown'` on `brewery_type` | Preserves record in Gold aggregation with explicit label |
| Drop `state` column | Identical to `state_province` — legacy API field, kept for backward compat on source only |
| Drop `street` column | Identical to `address_1` when non-null — redundant at Silver layer |
| `partitionOverwriteMode=dynamic` | Re-runs only overwrite affected partitions, not the entire table — safe for incremental evolution |

---

## Data Quality Checks

The `validate_data_quality` task runs after Gold and enforces:

1. **Bronze record count > 0** — API returned data
2. **Silver count ≤ Bronze count** — deduplication only removes, never adds
3. **Silver actual count = reported count** — no silent write failure
4. **No null `id` in Silver** — natural key integrity
5. **No duplicate `id` in Silver** — dedup was effective
6. **No null partition columns** — `country`, `state_province` fully normalised
7. **`SUM(brewery_count)` in Gold = Silver record count** — record conservation

---

## API Pagination Strategy

The Open Brewery DB API uses page-number pagination (no cursor):

```
GET /v1/breweries?page=1&per_page=200
GET /v1/breweries?page=2&per_page=200
...
GET /v1/breweries?page=N&per_page=200  → [] (empty = stop)
```

**Loop-until-empty** (not fixed page count): the brewery count grows over time. Hardcoding `ceil(total/200)` would silently drop new records on the next run.

**Retry strategy**: `tenacity` — 3 attempts, exponential backoff (2s → 4s → 8s), retries on `HTTPError`, `ConnectionError`, `Timeout`.

---

## Design Trade-offs

### LocalExecutor vs CeleryExecutor
LocalExecutor runs tasks as subprocesses on the scheduler — simpler, zero extra infrastructure. CeleryExecutor (Redis + workers) would enable horizontal scaling but adds complexity not warranted for a single daily batch of ~9K records.

### PySpark local mode vs Spark cluster
PySpark local[*] uses all CPU cores on the host. A full Spark cluster (master + workers) adds 3+ containers and network overhead with no throughput benefit at this data volume. The code is cluster-ready: changing `.master("local[*]")` to `spark://host:7077` requires no other code changes.

### Single Bronze JSON file vs one-file-per-page
~9K records / ~2.5 MB fits comfortably in memory. A single file is trivially auditable. At 1M+ records, the preferred approach would be streaming NDJSON writes to avoid memory accumulation.

### Gold as Parquet vs database table
The case asks for a data lake Gold layer. Parquet allows any BI tool (DuckDB, Superset, Tableau, Spark SQL) to query it without additional infrastructure. For sub-second interactive query latency, a serving layer (DuckDB or Trino on top of Gold Parquet) would be the natural next step.

---

## Monitoring

See [`monitoring/alerts.md`](monitoring/alerts.md) for the full alert rules, log patterns, and production recommendations.

---

## CI/CD

GitHub Actions runs on every push and PR:

| Job | What it validates |
|---|---|
| `lint` | `ruff` code style |
| `test` | All unit + integration tests with coverage |
| `dag-validate` | DAG imports without errors (Airflow DagBag check) |
| `docker-validate` | `docker compose config` syntax validation |

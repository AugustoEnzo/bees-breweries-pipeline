# BEES Data Engineering — Breweries Pipeline

My solution to the BEES Data Engineering case. The goal was to build a pipeline that fetches brewery data from the [Open Brewery DB](https://www.openbrewerydb.org/) API and loads it into a data lake following the medallion architecture.

---

## What I built

A three-layer data lake orchestrated by Apache Airflow, with Python + PySpark handling all data processing. The pipeline runs daily, fetching the full brewery catalog from the API, transforming it into a partitioned Parquet table, and producing an aggregated analytical view.

```
Open Brewery DB API
        │
        ▼
┌───────────────┐    ┌─────────────────────────────────┐
│  fetch_bronze │───▶│ BRONZE: raw JSON                 │
└───────────────┘    │ data/bronze/breweries/           │
        │            │ execution_date=YYYY-MM-DD/       │
        ▼            └─────────────────────────────────┘
┌───────────────┐
│validate_bronze│  ← Tier 1 DQ: checks raw JSON before Spark starts
└───────────────┘
        │
        ▼
┌─────────────────┐  ┌─────────────────────────────────┐
│transform_silver │─▶│ SILVER: Parquet, Snappy          │
└─────────────────┘  │ data/silver/breweries/           │
        │            │ country=.../state_province=.../  │
        ▼            └─────────────────────────────────┘
┌───────────────┐
│ aggregate_gold│  ┌─────────────────────────────────┐
└───────────────┘─▶│ GOLD: Parquet, Snappy            │
        │          │ data/gold/breweries_by_type.../  │
        ▼          │ execution_date=YYYY-MM-DD/       │
┌─────────────────┐└─────────────────────────────────┘
│validate_quality │  ← Tier 3 DQ: cross-layer conservation check
└─────────────────┘
```

---

## What I found about the data

Before writing any transformation code, I explored the API directly to understand the shape of the data. This saved me from several assumptions I would have gotten wrong.

**Pagination:** The API uses page-number pagination. At `per_page=200`, the full catalog returns 47 pages — 46 full pages of 200 records and a final page of 51. Total: **9,251 breweries**. This confirmed the loop-until-empty approach: hardcoding `ceil(9251/200) = 47` would break silently the moment a new brewery is added.

**Geography:** The dataset is multinational — US, Australia, Canada, England, Ireland, Japan, South Africa, South Korea and others. `country/state_province` was the natural partition key, giving 455 distinct aggregation groups in the Gold layer.

**Null rates (from sampling):**

| Field | Null rate |
|---|---|
| longitude / latitude | ~23% |
| website_url | ~15% |
| phone | ~10% |
| address_1 / street | ~8% |
| brewery_type | <1% |
| id / name | 0% |

**Redundant fields:** The `state` field is always identical to `state_province`. The `street` field is always identical to `address_1` when non-null. Both appear to be legacy fields that the API kept for backward compatibility. I dropped both in Silver to avoid confusion downstream.

**Duplicate check:** The live dataset had no duplicate `id` values, but the `dropDuplicates(['id'])` step is in place because the API offers no uniqueness guarantee — and the cost of the check is negligible at 9K records.

---

## Architecture decisions

### Orchestration: Apache Airflow

I chose Airflow because it's the industry standard for batch pipelines and the case explicitly lists it as a preferred option. For this scale (one daily run, 9K records, ~2 minutes total) a cron job with a Python script would technically suffice — but Airflow gives task-level retry logic, XCom for passing context between tasks, a UI for monitoring runs, and a clear DAG definition that documents the pipeline structure.

The DAG uses `LocalExecutor` (tasks run as subprocesses on the scheduler) rather than `CeleryExecutor`. CeleryExecutor requires Redis and separate worker containers, which adds operational complexity that isn't justified here.

### Processing: PySpark in local mode

PySpark is the case's preferred tool. For 9K records, pandas would be faster and simpler to run — but PySpark local mode (`local[*]`) uses all CPU cores and the same code scales to 100M+ records with only a config change (`SparkSession.builder.master("spark://host:7077")`). I kept the shuffle partitions at 8 instead of the Spark default of 200, which would produce 192 empty files for a dataset this size.

### Bronze: one JSON file per execution_date

The entire 9,251-record dataset is ~2.5 MB uncompressed. Loading it into memory (via `requests`) and writing it as a single file is the right call at this scale. At millions of records, I would switch to streaming page-by-page writes in NDJSON format to avoid memory accumulation.

I chose standard JSON (array format) over NDJSON specifically because the Bronze layer is meant to be auditable by anyone — a plain JSON file opens directly in any browser or text editor without tooling.

### Silver: explicit schema, dynamic partition overwrite

I never let Spark infer the schema from the Bronze JSON. Schema inference runs a full scan and can silently change column types between runs if a field is null in one day's payload and populated the next — `longitude` going from `null` to `"-122.68"` would cause Spark to infer `StringType` instead of `DoubleType`. The explicit `StructType` locks the contract.

The write mode is `overwrite` with `partitionOverwriteMode=dynamic`. This means a re-run for a given day only overwrites the partitions present in that day's data, not the entire Silver table. This is important for correctness once we have multiple execution dates producing data into the same partitioned table.

### Gold: Parquet on disk, not a database

The case asks for a data lake Gold layer, not a serving layer. Parquet is the right output — DuckDB, Superset, Trino, and Tableau can all read it natively without an intermediate database. If sub-second interactive query latency were a requirement, the next step would be to put DuckDB or Trino on top of the Gold Parquet, not to change the pipeline itself.

### Data quality: three tiers

I structured the DQ checks in three tiers rather than a single post-run check:

1. **Pre-transform** (`validate_bronze` Airflow task): validates the raw JSON before PySpark starts. If the API returned 0 records or a malformed response, we fail fast in seconds instead of wasting several minutes on a Spark job that will produce nothing useful.

2. **Pre-write** (inside `transform_to_silver` and `aggregate_to_gold`): validates the in-memory DataFrame after all transformations, before any Parquet write. Catches transformation logic bugs before they produce corrupt files on disk.

3. **Post-write** (`validate_data_quality` Airflow task): reads Silver and Gold Parquet back from disk and verifies the record conservation invariant — `SUM(gold.brewery_count)` must equal `COUNT(silver)`. Confirms the physical write succeeded and no records were silently lost.

---

## Project structure

```
.
├── dags/
│   └── breweries_pipeline.py       # Airflow DAG — task graph and wiring only
├── src/
│   ├── bronze/
│   │   └── fetch_breweries.py      # API client: pagination + retries + persist
│   ├── silver/
│   │   └── transform_breweries.py  # PySpark: schema, dedup, nulls, Parquet write
│   ├── gold/
│   │   └── aggregate_breweries.py  # PySpark: GROUP BY type/location
│   └── utils/
│       ├── spark_session.py        # SparkSession factory
│       ├── data_lake.py            # Path resolver (configurable via env var)
│       └── monitoring.py           # Structured logging + timing decorator
├── monitoring/
│   ├── data_quality_checks.py      # Three-tier DQ: pre-transform, pre-write, post-write
│   └── alerts.md                   # Alert rules and monitoring playbook
├── tests/
│   ├── conftest.py                 # Session-scoped SparkSession + fixtures
│   ├── fixtures/
│   │   └── sample_breweries.json  # 20-record fixture with nulls, dupes, whitespace
│   ├── unit/
│   │   ├── test_fetch_breweries.py
│   │   ├── test_transform_breweries.py
│   │   └── test_aggregate_breweries.py
│   └── integration/
│       └── test_pipeline_end_to_end.py
├── data/
│   ├── bronze/   # gitignored — populated at runtime
│   ├── silver/
│   └── gold/
├── Dockerfile                      # Airflow + Java 17 + PySpark
├── docker-compose.yml              # postgres + airflow-init + webserver + scheduler
├── Makefile                        # Convenience commands
└── requirements.txt
```

---

## Quick start

### Option A — Run without Docker (fastest, recommended for evaluation)

Requires: Python 3.10+, Java 17+

```bash
git clone https://github.com/ozne-otsugua/bees-breweries-pipeline.git
cd bees-breweries-pipeline

pip install -r requirements.txt

# Run the full pipeline against the live API
make run
```

Output lands in `./data/`:
```
data/bronze/breweries/execution_date=2026-03-17/breweries_raw.json
data/silver/breweries/country=United States/state_province=California/...parquet
data/gold/breweries_by_type_location/execution_date=2026-03-17/...parquet
```

### Option B — Run via Airflow + Docker Compose

Requires: Docker 24+, Docker Compose 2.20+, 4 GB RAM

```bash
# 1. Build the image (Airflow + Java 17 + PySpark — takes ~3 min first time)
make docker-build

# 2. Initialise Airflow DB and create admin user
make docker-init

# 3. Start webserver + scheduler
make docker-up

# 4. Open http://localhost:8080 — login: admin / admin
#    Unpause the breweries_pipeline DAG and trigger a run manually
```

Watch logs:
```bash
docker compose logs -f airflow-scheduler
```

Inspect the data lake:
```bash
ls data/bronze/breweries/
ls data/silver/breweries/
ls data/gold/breweries_by_type_location/
```

---

## Running tests

```bash
make test
```

The test suite has 44 tests (29 unit + 15 integration). The integration tests run the full Bronze → Silver → Gold pipeline on a 20-record fixture that includes intentional nulls, duplicates, and whitespace to verify every edge case in the transformation logic.

```
tests/unit/test_fetch_breweries.py      — API pagination, retries, idempotent write
tests/unit/test_transform_breweries.py  — schema, dedup, null handling, whitespace, column drops
tests/unit/test_aggregate_breweries.py  — record conservation, schema, ordering
tests/integration/test_pipeline_end_to_end.py — full Bronze→Silver→Gold on real files
```

---

## Live run results (2026-03-17)

```
Bronze: 9,251 records | 47 pages | ~2.5 MB JSON
Silver: 9,251 records (0 duplicates removed) | partitioned into country/state directories
Gold:   455 aggregation rows (distinct brewery_type × country × state_province combinations)
```

Top 5 brewery concentrations:

| Type | State | Count |
|---|---|---|
| micro | California | 466 |
| brewpub | California | 254 |
| micro | Washington | 245 |
| micro | Colorado | 228 |
| micro | New York | 226 |

---

## Monitoring

The pipeline has three monitoring layers:

1. **Airflow task state** — every task failure triggers `_on_failure_callback`, which logs a structured ERROR entry. Extend this function in `dags/breweries_pipeline.py` to send Slack or email alerts (see `monitoring/alerts.md`).

2. **Data quality gate** — the `validate_data_quality` final task raises `DataQualityError` if any invariant is violated, causing the DAG run to fail and triggering Airflow's retry + alert logic.

3. **Structured logs** — all modules emit logs in the format `YYYY-MM-DDTHH:MM:SS | LEVEL | module | message`. Airflow captures these into per-task log files visible in the UI.

See [`monitoring/alerts.md`](monitoring/alerts.md) for the full list of failure scenarios, detection mechanisms, and recommended alert configurations.

---

## Known trade-offs and what I'd do differently in production

**PySpark local mode vs cluster:** local[*] works for this dataset size and keeps the infrastructure simple. In production with daily growth, I'd move to a managed Spark service (EMR, Dataproc, or Databricks) and adjust `SparkSession.master()` — no other code changes needed.

**Single Bronze file per day:** appropriate at 2.5 MB. At 1 GB+, I'd stream pages directly to NDJSON to avoid loading the full dataset into memory.

**Gold as static Parquet vs serving layer:** for a BI team querying the Gold layer, I'd put DuckDB or Trino on top of it for interactive query latency. The Parquet files are the source of truth either way.

**LocalExecutor vs CeleryExecutor:** LocalExecutor is fine for a single-machine setup. CeleryExecutor (Redis + workers) enables horizontal scaling and task isolation at the cost of more infrastructure.

**No incremental load:** the pipeline does a full API scan daily. The Open Brewery DB API doesn't expose a `updated_since` filter, so incremental ingestion would require diffing today's Bronze against yesterday's — doable but not worth the complexity for a dataset that refreshes in ~53 seconds.

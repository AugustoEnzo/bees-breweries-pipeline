# BEES Breweries Pipeline — Agent Context

> Full project details: `memory/MEMORY.md`. This file covers rules and navigation only.

## Project Snapshot

- **Pipeline**: Medallion data lake — Bronze (JSON) → Silver (Parquet) → Gold (Parquet)
- **Orchestration**: Apache Airflow 2.10, LocalExecutor, `@daily` schedule
- **Processing**: PySpark 3.5 in local[*] mode
- **Language**: Python 3.11
- **API Source**: Open Brewery DB (`https://api.openbrewerydb.org/v1`)
- **Containerisation**: Docker + Docker Compose (postgres + airflow-init + webserver + scheduler)

## Key File Paths

| Area | Path |
|------|------|
| DAG | `dags/breweries_pipeline.py` |
| Bronze layer | `src/bronze/fetch_breweries.py` |
| Silver layer | `src/silver/transform_breweries.py` |
| Gold layer | `src/gold/aggregate_breweries.py` |
| SparkSession factory | `src/utils/spark_session.py` |
| Data lake paths | `src/utils/data_lake.py` |
| Logging utilities | `src/utils/monitoring.py` |
| Data quality checks | `monitoring/data_quality_checks.py` |
| Alert rules | `monitoring/alerts.md` |
| Unit tests | `tests/unit/` |
| Integration tests | `tests/integration/` |
| Test fixtures | `tests/fixtures/sample_breweries.json` |
| CI | `.github/workflows/ci.yml` |
| Docker | `Dockerfile`, `docker-compose.yml` |

## Architecture Rules

Every agent MUST respect these patterns:

- **Bronze**: raw JSON, zero transformations, one file per `execution_date`. Never transform in Bronze — only persist.
- **Silver schema**: always use explicit `StructType` — never `.json()` with schema inference. Unknown fields are silently ignored (forward-compatible).
- **Partition columns**: `country` and `state_province` must be non-null before any Parquet write. Null partition paths corrupt Hive-compatible readers. Always normalize to `'unknown'`.
- **Deduplication key**: `id` is the natural key. `dropDuplicates(['id'])` runs in Silver — never skip it.
- **Drop redundant columns**: `state` and `street` are dropped at Silver. Do not re-add them — they are redundant with `state_province` and `address_1`.
- **partitionOverwriteMode**: always `dynamic` — never overwrite the entire Silver table on a re-run.
- **SparkSession**: always call `get_spark_session()` from `src/utils/spark_session.py`. Never build a `SparkSession` inline in task code.
- **Data lake paths**: always use `src/utils/data_lake.py` functions. Never hardcode paths — `DATA_LAKE_BASE_PATH` is injected via env var.
- **Pagination**: loop-until-empty, never fixed page count. The brewery total grows over time.
- **Retry logic**: all `requests.get` calls must go through `tenacity` retry (see `fetch_breweries.py`). Never call the API without retries.
- **DQ gate**: every pipeline run must pass `monitoring/data_quality_checks.py` — never remove the `validate_data_quality` task from the DAG.

## Data Immutability Rules

- **Bronze files are append-only per date** — a re-run for the same `execution_date` overwrites (idempotent snapshot), but never deletes historical partitions.
- **Silver is overwrite-dynamic** — only affected partitions are overwritten. Never truncate the entire Silver table.
- **Gold is overwrite per execution_date** — historical snapshots are preserved.

## Mandatory Agent Workflow

```
0. Plan  →  1. Implement  →  2. Tests  →  3. /review  →  4. /pentest  →  5. PR
```

- Every feature/fix must include tests (unit + integration where applicable)
- Every new endpoint or transformation must include structured logging
- Run `pytest tests/ -v` before creating any PR

## Testing Requirements

```bash
# Run all tests
pytest tests/ -v --cov=src --cov=monitoring

# Lint
ruff check src/ dags/ tests/ monitoring/

# Docker validate
docker compose config -q
```

Test fixture: `tests/fixtures/sample_breweries.json` (20 records with nulls, dupes, whitespace).
Do not delete or simplify the fixture — the intentional edge cases are what the tests assert on.

## Git Rules

- Never commit `.env` (contains secrets)
- Never commit `data/bronze/breweries/`, `data/silver/breweries/`, `data/gold/breweries_by_type_location/` — these are gitignored
- Branch naming: `feat/<slug>` (feature), `fix/<slug>` (bug fix)
- PR title format: `feat(#N): description` or `fix(#N): description`

## Known API Facts

- Total breweries: ~9,251 records, ~47 pages at `per_page=200`
- `longitude`/`latitude`: native float or null (not string — but cast defensively)
- `state_province` null rate: ~8%; `longitude`/`latitude` null rate: ~23%
- No authentication required — public free API
- No documented rate limit — use 300ms inter-page delay to be polite

## Available Slash Commands

| Command | Purpose |
|---------|---------|
| `/review` | Critical code review of current branch changes |
| `/test` | Run full test suite and report pass/fail |
| `/pentest` | Security audit of changed code |
| `/issue <description>` | Create and document a GitHub issue |

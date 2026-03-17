# Monitoring & Alerting — Breweries Pipeline

## Overview

The pipeline uses a layered monitoring approach:

| Layer | Mechanism | Scope |
|---|---|---|
| Task-level | Airflow on_failure_callback | Any task failure |
| Data quality | `validate_data_quality` task | Cross-layer invariants |
| Structured logs | Python logging + Airflow Task Logs | All tasks |
| XCom metrics | Airflow XCom (record counts) | Per-run metadata |

---

## Alert Rules

### 1. Task Failure Alert
**Trigger**: Any task in `breweries_pipeline` transitions to FAILED state.
**Action**: `_on_failure_callback` logs a structured ERROR message.
**Extension point**: Add Slack/email/PagerDuty notification in `dags/breweries_pipeline.py → _on_failure_callback`.

```python
# Example Slack extension:
def _on_failure_callback(context):
    import requests
    requests.post(os.getenv("SLACK_WEBHOOK_URL"), json={
        "text": f"🚨 DAG FAILED: {context['dag'].dag_id} / {context['task_instance'].task_id}"
    })
```

### 2. Zero Records Alert
**Trigger**: `fetch_bronze` fetches 0 records from the API.
**Behaviour**: Raises `ValueError` → task fails → `on_failure_callback` fires.
**Root cause candidates**: API downtime, network issue, DNS failure.

### 3. Record Conservation Failure
**Trigger**: `SUM(brewery_count)` in Gold ≠ `COUNT(*)` in Silver.
**Behaviour**: `DataQualityError` raised in `validate_data_quality` task.
**Root cause candidates**: Spark write failure (partial write), corrupt Parquet file.

### 4. Silver Null Partition Columns
**Trigger**: Any null value in `country` or `state_province` after Silver transform.
**Behaviour**: `DataQualityError` raised.
**Root cause**: Silver normalization logic failure or API schema change.

### 5. Silver Duplicate IDs
**Trigger**: `COUNT(*) != COUNT(DISTINCT id)` in Silver.
**Behaviour**: `DataQualityError` raised.
**Root cause**: API returning duplicates that `dropDuplicates` failed to remove.

---

## Potential Problem Scenarios

| Problem | Detection | Mitigation |
|---|---|---|
| API rate limiting (429) | tenacity retry log `WARNING` | 3 retries with exponential backoff |
| API downtime | `requests.ConnectionError` → task FAILED | 2 Airflow task retries (5min delay) |
| API schema change (new field) | Unknown field silently ignored in Silver | Bronze retains full raw record; audit Bronze |
| PySpark OOM | Task FAILED | 2 Airflow task retries; increase `spark.driver.memory` |
| Parquet partial write | Record conservation check fails | Re-run DAG (idempotent overwrites) |
| Data lake disk full | Write fails with `OSError` | Monitor disk usage; add alerting threshold |
| Duplicate records in API | Silver DQ warns; dedup applied | Log count of dropped duplicates |

---

## Metrics Available via XCom

After each successful run, the following values are pushed to Airflow XCom
and visible in the Airflow UI (Admin → XComs):

| Key | Source Task | Description |
|---|---|---|
| `bronze_record_count` | `fetch_bronze` | Total records fetched from API |
| `bronze_path` | `fetch_bronze` | Path to raw JSON file |
| `silver_record_count` | `transform_silver` | Records after dedup and transform |

---

## Log Monitoring

All pipeline logs follow this format:

```
YYYY-MM-DDTHH:MM:SS | LEVEL    | module.name | message
```

Key log patterns to watch in Airflow Task Logs:

```
# Successful run
INFO  | src.bronze.fetch_breweries | Bronze persisted: records=9251 pages=47
INFO  | src.silver.transform_breweries | Silver write complete
INFO  | src.gold.aggregate_breweries | Gold write complete
INFO  | monitoring.data_quality_checks | All data quality checks passed.

# Warning — duplicates found (non-fatal)
WARNING | src.silver.transform_breweries | Deduplication removed N duplicate records

# Fatal — triggers task failure
ERROR | airflow.task | TASK FAILED | dag=breweries_pipeline | task=fetch_bronze
```

---

## Production Recommendations

1. **Email alerts**: Set `email_on_failure: True` in `default_args` and configure SMTP in `airflow.cfg`.
2. **Slack integration**: Add a Slack webhook call in `_on_failure_callback`.
3. **SLA miss alerts**: Add `sla=timedelta(hours=2)` to each task to detect slow runs.
4. **Grafana dashboard**: Expose XCom record counts as custom metrics via Statsd + Grafana for trend analysis.
5. **Disk monitoring**: Alert when data lake volume exceeds 80% capacity.

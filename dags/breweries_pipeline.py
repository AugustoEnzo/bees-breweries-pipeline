"""
BEES Breweries Pipeline — Airflow DAG

Task graph (5 tasks):

    fetch_bronze
        │
        ▼
    validate_bronze          ← Tier 1: pre-transform check on raw JSON
        │
        ▼
    transform_silver
        │
        ▼
    aggregate_gold
        │
        ▼
    validate_data_quality    ← Tier 3: post-write cross-layer gate

Tiers 2 (pre-write in-memory checks) run inside transform_silver and
aggregate_gold themselves, before any Parquet write happens.

Each task is a thin PythonOperator wrapper. All business logic lives in src/
and monitoring/ — independently testable without the Airflow runtime.

Retry strategy: 2 retries with 5-minute delay. Handles transient API errors
and Spark hiccups without immediately alerting the operator.

Schedule: @daily, catchup=False. The first time this DAG is deployed it will
only run for today — not backfill every day since start_date.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow")


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------


def _fetch_bronze(**context) -> dict:
    from src.bronze.fetch_breweries import fetch_and_persist_breweries

    result = fetch_and_persist_breweries(execution_date=context["ds"])

    ti = context["ti"]
    ti.xcom_push(key="bronze_path", value=result["output_path"])
    ti.xcom_push(key="bronze_record_count", value=result["record_count"])

    return result


def _validate_bronze(**context) -> None:
    """
    Tier 1 pre-transform check — validates the Bronze JSON file before PySpark
    Silver job starts. Fails fast with a clear error instead of letting Spark
    process a corrupt or truncated input for several minutes before failing.
    """
    from monitoring.data_quality_checks import validate_bronze_file

    ti = context["ti"]
    bronze_path = ti.xcom_pull(task_ids="fetch_bronze", key="bronze_path")
    bronze_count = ti.xcom_pull(task_ids="fetch_bronze", key="bronze_record_count")

    validate_bronze_file(
        bronze_file_path=bronze_path,
        expected_count=bronze_count,
    )


def _transform_silver(**context) -> dict:
    from src.silver.transform_breweries import transform_to_silver

    bronze_path = context["ti"].xcom_pull(task_ids="fetch_bronze", key="bronze_path")
    result = transform_to_silver(bronze_file_path=bronze_path)

    context["ti"].xcom_push(key="silver_record_count", value=result["record_count"])

    return result


def _aggregate_gold(**context) -> dict:
    from src.gold.aggregate_breweries import aggregate_to_gold

    return aggregate_to_gold(execution_date=context["ds"])


def _validate_data_quality(**context) -> None:
    """
    Tier 3 post-write gate — reads Silver and Gold Parquet from disk and
    validates cross-layer record conservation and integrity invariants.
    """
    from monitoring.data_quality_checks import run_all_checks

    ti = context["ti"]
    run_all_checks(
        bronze_record_count=ti.xcom_pull(task_ids="fetch_bronze", key="bronze_record_count"),
        silver_record_count=ti.xcom_pull(task_ids="transform_silver", key="silver_record_count"),
        execution_date=context["ds"],
    )


# ---------------------------------------------------------------------------
# Failure callback
# ---------------------------------------------------------------------------


def _on_failure_callback(context: dict) -> None:
    """
    Logs structured failure info. Extend here to add Slack/email/PagerDuty.
    See monitoring/alerts.md for the full alerting guide.
    """
    logging.error(
        "TASK FAILED | dag=%s | task=%s | execution_date=%s | error=%s",
        context["dag"].dag_id,
        context["task_instance"].task_id,
        context["ds"],
        context.get("exception"),
    )


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": _on_failure_callback,
}

with DAG(
    dag_id="breweries_pipeline",
    description="BEES Breweries: Bronze → Silver → Gold medallion data lake pipeline",
    default_args=default_args,
    start_date=datetime(2026, 3, 17),
    schedule_interval="@daily",
    catchup=False,
    tags=["bees", "breweries", "medallion"],
    doc_md="""
## Breweries Pipeline

Fetches from the [Open Brewery DB API](https://www.openbrewerydb.org/) daily
and builds a three-layer medallion data lake.

| Layer  | Format  | Partition             | Description                        |
|--------|---------|-----------------------|------------------------------------|
| Bronze | JSON    | execution_date        | Raw snapshot — zero transforms     |
| Silver | Parquet | country/state_province| Curated, typed, deduped            |
| Gold   | Parquet | execution_date        | Brewery count by type and location |

Data quality is validated at three points:
- **Pre-transform**: Bronze JSON checked before Spark starts
- **Pre-write**: in-memory DataFrame checked before each Parquet write
- **Post-write**: Silver and Gold read back from disk for final conservation check
    """,
) as dag:

    fetch_bronze = PythonOperator(
        task_id="fetch_bronze",
        python_callable=_fetch_bronze,
    )

    validate_bronze = PythonOperator(
        task_id="validate_bronze",
        python_callable=_validate_bronze,
    )

    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=_transform_silver,
    )

    aggregate_gold = PythonOperator(
        task_id="aggregate_gold",
        python_callable=_aggregate_gold,
    )

    validate_quality = PythonOperator(
        task_id="validate_data_quality",
        python_callable=_validate_data_quality,
    )

    fetch_bronze >> validate_bronze >> transform_silver >> aggregate_gold >> validate_quality

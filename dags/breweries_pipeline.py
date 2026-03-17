"""
BEES Breweries Pipeline — Airflow DAG

Medallion architecture: Bronze → Silver → Gold → Data Quality Gate

Task graph:
    fetch_bronze >> transform_silver >> aggregate_gold >> validate_data_quality

Each task is a thin PythonOperator wrapper. Business logic lives in src/ and is
independently testable without the Airflow runtime.

Retry strategy: 2 retries with 5-minute delay handles transient API and Spark failures
without immediately paging the operator.

Schedule: @daily with catchup=False. The pipeline produces one daily snapshot.
Setting catchup=False prevents Airflow from backfilling every day since start_date
on first deployment — a common footgun in production Airflow setups.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Ensure src/ and monitoring/ are importable when Airflow spawns task subprocesses
sys.path.insert(0, "/opt/airflow")


# ---------------------------------------------------------------------------
# Task callables — thin wrappers that delegate to src/ business logic
# ---------------------------------------------------------------------------


def _fetch_bronze(**context) -> dict:
    """Fetches all brewery pages and persists raw JSON to Bronze layer."""
    from src.bronze.fetch_breweries import fetch_and_persist_breweries

    execution_date = context["ds"]
    result = fetch_and_persist_breweries(execution_date=execution_date)

    # Push values via XCom for downstream tasks and monitoring
    ti = context["ti"]
    ti.xcom_push(key="bronze_path", value=result["output_path"])
    ti.xcom_push(key="bronze_record_count", value=result["record_count"])

    return result


def _transform_silver(**context) -> dict:
    """Transforms Bronze JSON into curated Parquet partitioned by location."""
    from src.silver.transform_breweries import transform_to_silver

    bronze_file_path = context["ti"].xcom_pull(
        task_ids="fetch_bronze", key="bronze_path"
    )
    result = transform_to_silver(bronze_file_path=bronze_file_path)

    context["ti"].xcom_push(key="silver_record_count", value=result["record_count"])

    return result


def _aggregate_gold(**context) -> dict:
    """Aggregates Silver into Gold: brewery count by type and location."""
    from src.gold.aggregate_breweries import aggregate_to_gold

    result = aggregate_to_gold(execution_date=context["ds"])
    return result


def _validate_data_quality(**context) -> None:
    """
    Cross-layer data quality gate. Fails the task (and the DAG run) if any
    invariant is violated. Runs after Gold to validate end-to-end conservation.
    """
    from monitoring.data_quality_checks import run_all_checks

    ti = context["ti"]
    bronze_count = ti.xcom_pull(task_ids="fetch_bronze", key="bronze_record_count")
    silver_count = ti.xcom_pull(task_ids="transform_silver", key="silver_record_count")

    run_all_checks(
        bronze_record_count=bronze_count,
        silver_record_count=silver_count,
        execution_date=context["ds"],
    )


# ---------------------------------------------------------------------------
# Failure callback — extend here to wire Slack / PagerDuty / email
# ---------------------------------------------------------------------------


def _on_failure_callback(context: dict) -> None:
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    execution_date = context["ds"]
    exception = context.get("exception")

    logging.error(
        "TASK FAILED | dag=%s | task=%s | execution_date=%s | error=%s",
        dag_id,
        task_id,
        execution_date,
        exception,
    )
    # TODO: add Slack/email notification here for production use


# ---------------------------------------------------------------------------
# DAG definition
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
    tags=["bees", "breweries", "medallion", "data-lake"],
    doc_md="""
    ## Breweries Pipeline

    Consumes data from the [Open Brewery DB API](https://www.openbrewerydb.org/)
    and builds a three-layer medallion data lake.

    | Layer  | Format  | Partition         | Description                        |
    |--------|---------|-------------------|------------------------------------|
    | Bronze | JSON    | execution_date    | Raw API snapshot — no transforms   |
    | Silver | Parquet | country/state     | Curated, typed, deduplicated       |
    | Gold   | Parquet | execution_date    | Brewery count by type and location |
    """,
) as dag:

    fetch_bronze = PythonOperator(
        task_id="fetch_bronze",
        python_callable=_fetch_bronze,
        doc_md="Paginate Open Brewery DB API and persist raw JSON to Bronze layer.",
    )

    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=_transform_silver,
        doc_md="PySpark transform: enforce schema, dedup, normalize nulls, write Parquet.",
    )

    aggregate_gold = PythonOperator(
        task_id="aggregate_gold",
        python_callable=_aggregate_gold,
        doc_md="PySpark aggregation: brewery count by type, country, state_province.",
    )

    validate_quality = PythonOperator(
        task_id="validate_data_quality",
        python_callable=_validate_data_quality,
        doc_md="Cross-layer DQ gate: record conservation, null checks, dedup verification.",
    )

    fetch_bronze >> transform_silver >> aggregate_gold >> validate_quality

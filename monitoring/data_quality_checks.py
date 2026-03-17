"""
Data quality checks — cross-layer invariant validation.

Called as the final task in the Airflow DAG. Raising DataQualityError causes
the task (and the DAG run) to fail, triggering Airflow's retry and alert logic.

Checks performed:
  Bronze layer:
    - record_count > 0 (API returned data)

  Silver layer:
    - Actual Parquet count matches reported count (no silent write failure)
    - No null 'id' values (natural key integrity)
    - No duplicate 'id' values (dedup was effective)
    - No null 'country' or 'state_province' (partition columns must be non-null)

  Gold layer:
    - At least one aggregation row exists
    - SUM(brewery_count) == Silver record count (record conservation invariant)
"""

from pyspark.sql.functions import sum as spark_sum

from src.utils.data_lake import gold_path, silver_path
from src.utils.monitoring import get_logger
from src.utils.spark_session import get_spark_session

logger = get_logger(__name__)


class DataQualityError(Exception):
    """Raised when a data quality invariant is violated."""


def _check_silver(silver_record_count: int) -> None:
    spark = get_spark_session("bees-dq-silver")
    df = spark.read.parquet(silver_path())

    actual = df.count()
    if actual == 0:
        raise DataQualityError("Silver layer is empty after transformation.")

    if actual != silver_record_count:
        raise DataQualityError(
            f"Silver record count mismatch: "
            f"reported={silver_record_count}, actual_on_disk={actual}"
        )

    null_ids = df.filter(df.id.isNull()).count()
    if null_ids > 0:
        raise DataQualityError(f"Silver: {null_ids} rows have null 'id' (PK violation).")

    dupes = actual - df.dropDuplicates(["id"]).count()
    if dupes > 0:
        raise DataQualityError(
            f"Silver: {dupes} duplicate 'id' values survived deduplication."
        )

    for col_name in ("country", "state_province"):
        null_count = df.filter(df[col_name].isNull()).count()
        if null_count > 0:
            raise DataQualityError(
                f"Silver: partition column '{col_name}' has {null_count} null values."
            )

    logger.info("Silver DQ passed: records=%d null_ids=0 dupes=0", actual)


def _check_gold(silver_record_count: int, execution_date: str) -> None:
    spark = get_spark_session("bees-dq-gold")
    df = spark.read.parquet(gold_path(execution_date))

    row_count = df.count()
    if row_count == 0:
        raise DataQualityError("Gold layer is empty — no aggregation rows produced.")

    gold_total = df.agg(spark_sum("brewery_count")).collect()[0][0]

    if int(gold_total) != silver_record_count:
        raise DataQualityError(
            f"Gold record conservation failed: "
            f"SUM(brewery_count)={gold_total} != silver_records={silver_record_count}"
        )

    logger.info(
        "Gold DQ passed: aggregation_rows=%d total_brewery_count=%d",
        row_count,
        gold_total,
    )


def run_all_checks(
    bronze_record_count: int,
    silver_record_count: int,
    execution_date: str,
) -> None:
    """
    Orchestrates all cross-layer data quality checks.
    Raises DataQualityError on the first failed check.
    """
    logger.info(
        "Running DQ checks: bronze=%d silver=%d date=%s",
        bronze_record_count,
        silver_record_count,
        execution_date,
    )

    if bronze_record_count == 0:
        raise DataQualityError("Bronze layer has 0 records — API fetch failed silently.")

    if silver_record_count > bronze_record_count:
        raise DataQualityError(
            f"Silver has more records than Bronze (impossible): "
            f"bronze={bronze_record_count}, silver={silver_record_count}"
        )

    _check_silver(silver_record_count)
    _check_gold(silver_record_count, execution_date)

    logger.info("All data quality checks passed.")

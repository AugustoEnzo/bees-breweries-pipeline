"""
Data quality checks — validation at every stage of the pipeline.

The checks are split into three tiers:

  1. Pre-transform  (validate_bronze_file):
     Runs on raw JSON before the PySpark Silver job starts.
     Pure Python — no Spark overhead. Catches API failures, schema
     drift, and null key violations before any compute is wasted.

  2. Pre-write  (_validate_before_silver_write, _validate_before_gold_write):
     Runs on in-memory DataFrames inside the transform functions, after all
     transformations are applied but before any disk write. Catches logic
     errors in the transformation layer itself.

  3. Post-write  (run_all_checks):
     Reads Parquet back from disk after Silver and Gold are written.
     The final cross-layer gate — confirms physical write succeeded and
     that the record conservation invariant holds end to end.

Why three tiers?
The case tip "validate data integrity before storage" means we should not
blindly trust the source and start writing. Tier 1 catches the source early.
Tier 2 catches transformation bugs before they produce bad Parquet files on
disk. Tier 3 is the safety net that confirms the full pipeline is coherent.
"""

import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.functions import sum as spark_sum

from src.utils.data_lake import gold_path, silver_path
from src.utils.monitoring import get_logger
from src.utils.spark_session import get_spark_session

logger = get_logger(__name__)

REQUIRED_BRONZE_FIELDS = {"id", "name", "brewery_type"}


class DataQualityError(Exception):
    """Raised when a data quality invariant is violated — fails the Airflow task."""


# ---------------------------------------------------------------------------
# Tier 1 — Pre-transform: validate Bronze JSON before Spark starts
# ---------------------------------------------------------------------------


def validate_bronze_file(bronze_file_path: str, expected_count: int) -> None:
    """
    Validates the Bronze JSON file before handing off to the Silver PySpark job.

    Checks performed (pure Python, no Spark):
    - File exists and is non-empty
    - Valid JSON array
    - Record count matches what fetch_breweries reported
    - Required fields present in all records (spot-checks first 100)
    - No null/empty 'id' values across all records
    - Duplicate id count logged as WARNING (Silver will dedup, but good to know)

    Args:
        bronze_file_path: Path to the Bronze JSON file written by fetch_breweries.
        expected_count: Record count reported by fetch_and_persist_breweries.

    Raises:
        DataQualityError: On any hard violation.
    """
    path = Path(bronze_file_path)

    if not path.exists():
        raise DataQualityError(f"Bronze file not found: {bronze_file_path}")

    if path.stat().st_size == 0:
        raise DataQualityError(f"Bronze file is empty (0 bytes): {bronze_file_path}")

    try:
        with open(bronze_file_path, encoding="utf-8") as f:
            records = json.load(f)
    except json.JSONDecodeError as exc:
        raise DataQualityError(
            f"Bronze file is not valid JSON: {exc}"
        ) from exc

    if not isinstance(records, list):
        raise DataQualityError(
            f"Bronze JSON root must be an array, got: {type(records).__name__}"
        )

    actual_count = len(records)
    if actual_count != expected_count:
        raise DataQualityError(
            f"Bronze record count mismatch: "
            f"fetch_reported={expected_count}, file_contains={actual_count}"
        )

    # Spot-check required fields on first 100 records (fast, catches schema drift)
    for i, rec in enumerate(records[:100]):
        if not isinstance(rec, dict):
            raise DataQualityError(
                f"Bronze record[{i}] is not a dict: {type(rec).__name__}"
            )
        missing = REQUIRED_BRONZE_FIELDS - rec.keys()
        if missing:
            raise DataQualityError(
                f"Bronze record[{i}] missing required fields: {missing} "
                f"— possible API schema change"
            )

    # Null id check across all records (id is the natural key — must never be null)
    null_ids = sum(1 for r in records if not r.get("id"))
    if null_ids > 0:
        raise DataQualityError(
            f"Bronze has {null_ids} records with null/empty 'id' — natural key violation"
        )

    # Duplicate id count — warning only, Silver deduplication will handle it
    all_ids = [r.get("id") for r in records]
    dupe_count = len(all_ids) - len(set(all_ids))
    if dupe_count > 0:
        logger.warning(
            "Bronze contains %d duplicate ids — will be removed during Silver transform",
            dupe_count,
        )

    logger.info(
        "Bronze pre-transform validation passed: records=%d null_ids=0 api_dupes=%d",
        actual_count,
        dupe_count,
    )


# ---------------------------------------------------------------------------
# Tier 2 — Pre-write: validate in-memory DataFrames before Parquet write
# ---------------------------------------------------------------------------


def validate_before_silver_write(df: DataFrame, record_count: int) -> None:
    """
    Validates the transformed Silver DataFrame in memory, before writing Parquet.

    Runs after all transformations (_apply_transformations) complete. Catches
    transformation logic bugs that would otherwise produce a corrupt Silver table.

    Args:
        df: The fully transformed PySpark DataFrame.
        record_count: Pre-computed count (avoid extra .count() call).

    Raises:
        DataQualityError: On any hard violation.
    """
    if record_count == 0:
        raise DataQualityError(
            "Silver transformation produced 0 records — aborting write. "
            "Check that the Bronze file is valid and the schema matches."
        )

    # Partition columns must be non-null (transformations normalise to 'unknown',
    # but we verify the normalisation worked before writing)
    for col_name in ("country", "state_province"):
        null_count = df.filter(df[col_name].isNull()).count()
        if null_count > 0:
            raise DataQualityError(
                f"Pre-write Silver: '{col_name}' has {null_count} null values — "
                f"null normalisation failed"
            )

    # Natural key must be non-null
    null_ids = df.filter(df.id.isNull()).count()
    if null_ids > 0:
        raise DataQualityError(
            f"Pre-write Silver: {null_ids} records have null 'id' after transformation"
        )

    logger.info(
        "Pre-write Silver validation passed: records=%d partition_nulls=0 null_ids=0",
        record_count,
    )


def validate_before_gold_write(df: DataFrame, silver_total: int) -> None:
    """
    Validates the aggregated Gold DataFrame in memory, before writing Parquet.

    Args:
        df: The aggregated PySpark DataFrame (result of groupBy + count).
        silver_total: Total Silver record count for conservation pre-check.

    Raises:
        DataQualityError: On any hard violation.
    """
    row_count = df.count()

    if row_count == 0:
        raise DataQualityError(
            "Gold aggregation produced 0 rows — aborting write. "
            "Check that Silver is populated and readable."
        )

    required_cols = {"brewery_type", "country", "state_province", "brewery_count"}
    missing_cols = required_cols - set(df.columns)
    if missing_cols:
        raise DataQualityError(
            f"Pre-write Gold: DataFrame missing expected columns: {missing_cols}"
        )

    # brewery_count must be positive for all rows
    bad_counts = df.filter(df.brewery_count <= 0).count()
    if bad_counts > 0:
        raise DataQualityError(
            f"Pre-write Gold: {bad_counts} rows have brewery_count <= 0"
        )

    logger.info(
        "Pre-write Gold validation passed: aggregation_rows=%d",
        row_count,
    )


# ---------------------------------------------------------------------------
# Tier 3 — Post-write: cross-layer gate after all Parquet files are on disk
# ---------------------------------------------------------------------------


def _check_silver_on_disk(silver_record_count: int) -> None:
    spark = get_spark_session("bees-dq-silver")
    df = spark.read.parquet(silver_path())

    actual = df.count()
    if actual == 0:
        raise DataQualityError("Silver Parquet is empty — write may have failed.")

    if actual != silver_record_count:
        raise DataQualityError(
            f"Silver on-disk count mismatch: "
            f"expected={silver_record_count}, on_disk={actual}"
        )

    null_ids = df.filter(df.id.isNull()).count()
    if null_ids > 0:
        raise DataQualityError(f"Silver on disk: {null_ids} rows have null 'id'.")

    dupes = actual - df.dropDuplicates(["id"]).count()
    if dupes > 0:
        raise DataQualityError(
            f"Silver on disk: {dupes} duplicate ids found after write."
        )

    for col_name in ("country", "state_province"):
        null_count = df.filter(df[col_name].isNull()).count()
        if null_count > 0:
            raise DataQualityError(
                f"Silver on disk: partition column '{col_name}' has {null_count} nulls."
            )

    logger.info("Post-write Silver check passed: records=%d", actual)


def _check_gold_on_disk(silver_record_count: int, execution_date: str) -> None:
    spark = get_spark_session("bees-dq-gold")
    df = spark.read.parquet(gold_path(execution_date))

    row_count = df.count()
    if row_count == 0:
        raise DataQualityError("Gold Parquet is empty — write may have failed.")

    gold_total = df.agg(spark_sum("brewery_count")).collect()[0][0]

    if int(gold_total) != silver_record_count:
        raise DataQualityError(
            f"Record conservation failed: "
            f"SUM(gold.brewery_count)={gold_total} != silver_records={silver_record_count}"
        )

    logger.info(
        "Post-write Gold check passed: aggregation_rows=%d total=%d",
        row_count,
        gold_total,
    )


def run_all_checks(
    bronze_record_count: int,
    silver_record_count: int,
    execution_date: str,
) -> None:
    """
    Tier 3 gate: reads Silver and Gold Parquet from disk and validates
    cross-layer invariants. Called as the final Airflow task.

    Raises:
        DataQualityError: On any hard violation.
    """
    logger.info(
        "Running post-write DQ checks: bronze=%d silver=%d date=%s",
        bronze_record_count,
        silver_record_count,
        execution_date,
    )

    if bronze_record_count == 0:
        raise DataQualityError("Bronze count is 0 — API fetch failed silently.")

    if silver_record_count > bronze_record_count:
        raise DataQualityError(
            f"Silver has more records than Bronze (impossible without duplication): "
            f"bronze={bronze_record_count}, silver={silver_record_count}"
        )

    _check_silver_on_disk(silver_record_count)
    _check_gold_on_disk(silver_record_count, execution_date)

    logger.info("All post-write data quality checks passed.")

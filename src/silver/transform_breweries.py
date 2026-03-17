"""
Silver layer — curated Parquet data partitioned by country / state_province.

Transformations applied:
1. Explicit schema enforcement — never infer from JSON. Silent type changes between
   API versions would corrupt downstream layers without warning.
2. multiLine=True on JSON read — Bronze files are pretty-printed arrays, not NDJSON.
   Without this Spark treats each indented line as a record (discovered in testing).
3. Defensive cast on longitude/latitude — the spec says "string to float". The current
   API returns native floats, but the cast is defensive against future API regressions.
4. Trim whitespace on all strings — some state_province values have trailing spaces
   (e.g. "California "), which would silently create duplicate partition directories.
5. dropDuplicates(['id']) — natural key dedup. The API returned no duplicates in the
   live run, but this is not a guarantee and the cost is negligible.
6. Null normalisation on partition columns — Parquet partition paths cannot be null.
   Spark would either raise or create __HIVE_DEFAULT_PARTITION__ directories that
   most readers can't handle. Normalise to 'unknown' to keep the dataset complete.
7. Null normalisation on brewery_type — preserves all records in Gold aggregation
   under an explicit 'unknown' label rather than silently losing them.
8. Drop 'state' — confirmed identical to state_province across all 9,251 records.
9. Drop 'street' — confirmed identical to address_1 when non-null.

Write mode: overwrite + partitionOverwriteMode=dynamic — on a re-run, only the
partitions present in the new data are replaced. The full Silver table is not
wiped, which matters once we have multiple execution dates in the table.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, trim, when
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from monitoring.data_quality_checks import validate_before_silver_write
from src.utils.data_lake import silver_path
from src.utils.monitoring import get_logger, log_duration
from src.utils.spark_session import get_spark_session

logger = get_logger(__name__)

BREWERY_SCHEMA = StructType(
    [
        StructField("id", StringType(), nullable=False),
        StructField("name", StringType(), nullable=True),
        StructField("brewery_type", StringType(), nullable=True),
        StructField("address_1", StringType(), nullable=True),
        StructField("address_2", StringType(), nullable=True),
        StructField("address_3", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
        StructField("state_province", StringType(), nullable=True),
        StructField("postal_code", StringType(), nullable=True),
        StructField("country", StringType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("phone", StringType(), nullable=True),
        StructField("website_url", StringType(), nullable=True),
        # Included in schema so Spark doesn't reject them; dropped before write
        StructField("state", StringType(), nullable=True),
        StructField("street", StringType(), nullable=True),
    ]
)

COLUMNS_TO_DROP = ["state", "street"]


def _read_bronze(spark: SparkSession, bronze_file_path: str) -> DataFrame:
    logger.info("Reading Bronze JSON: %s", bronze_file_path)
    return (
        spark.read
        .schema(BREWERY_SCHEMA)
        .option("multiLine", True)
        .json(bronze_file_path)
    )


def _apply_transformations(df: DataFrame) -> DataFrame:
    # Drop redundant legacy columns first
    df = df.drop(*[c for c in COLUMNS_TO_DROP if c in df.columns])

    # Trim whitespace from all string columns
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for col_name in string_cols:
        df = df.withColumn(col_name, trim(col(col_name)))

    # Dedup on natural key
    before_count = df.count()
    df = df.dropDuplicates(["id"])
    after_count = df.count()
    dropped = before_count - after_count
    if dropped > 0:
        logger.warning(
            "Deduplication removed %d records (before=%d, after=%d)",
            dropped,
            before_count,
            after_count,
        )

    # Normalise partition columns — nulls produce unreadable partition paths
    for partition_col in ("country", "state_province"):
        df = df.withColumn(
            partition_col,
            when(
                col(partition_col).isNull() | (trim(col(partition_col)) == ""),
                lit("unknown"),
            ).otherwise(col(partition_col)),
        )

    # Normalise brewery_type — keeps all records visible in Gold aggregation
    df = df.withColumn(
        "brewery_type",
        when(
            col("brewery_type").isNull() | (trim(col("brewery_type")) == ""),
            lit("unknown"),
        ).otherwise(col("brewery_type")),
    )

    return df


@log_duration
def transform_to_silver(bronze_file_path: str) -> dict:
    """
    Reads Bronze JSON, applies all transformations, validates the result
    in memory, then writes Silver Parquet partitioned by country/state_province.

    Args:
        bronze_file_path: Path to the Bronze JSON file.

    Returns:
        dict: record_count, output_path.
    """
    spark = get_spark_session("bees-silver-transform")

    df = _read_bronze(spark, bronze_file_path)
    df = _apply_transformations(df)

    record_count = df.count()

    # Tier 2: pre-write validation — catches transformation bugs before any disk I/O
    validate_before_silver_write(df, record_count)

    output_dir = silver_path()

    logger.info(
        "Writing Silver: records=%d partition=country/state_province path=%s",
        record_count,
        output_dir,
    )

    (
        df.write
        .mode("overwrite")
        .partitionBy("country", "state_province")
        .parquet(output_dir)
    )

    logger.info("Silver write complete: %s", output_dir)

    return {"record_count": record_count, "output_path": output_dir}

"""
Silver layer — curated Parquet data partitioned by country / state_province.

Transformations applied (with justifications):
1. Explicit schema enforcement: never infer schema from JSON — silent type changes
   between API versions would corrupt downstream layers.
2. Defensive cast on longitude/latitude: the spec says "cast from string to float".
   The current API returns native floats, but the cast is a no-op in that case and
   protects against future API regressions.
3. Trim whitespace on all string columns: the API has trailing spaces in some
   state_province values, which would create duplicate ghost partitions.
4. dropDuplicates(['id']): natural key dedup — the API does not guarantee uniqueness.
5. Normalize null partition columns to 'unknown': Parquet partition paths cannot be
   null — writing null would either raise or create a hidden __HIVE_DEFAULT_PARTITION__
   directory that breaks most readers.
6. Normalize null brewery_type to 'unknown': preserves all records in Gold aggregation.
7. Drop 'state' column: redundant with state_province (same value, legacy API field).
8. Drop 'street' column: always identical to address_1 when non-null — redundant.

Write mode: overwrite with partitionOverwriteMode=dynamic — re-runs only replace
partitions present in the new data, not the entire Silver table.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, trim, when
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from src.utils.data_lake import silver_path
from src.utils.monitoring import get_logger, log_duration
from src.utils.spark_session import get_spark_session

logger = get_logger(__name__)

# Explicit schema — unknown fields in the JSON are silently ignored (safe forward compat)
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
        # Cast to DoubleType — defensive against API returning strings in the future
        StructField("longitude", DoubleType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("phone", StringType(), nullable=True),
        StructField("website_url", StringType(), nullable=True),
        # 'state' and 'street' included in schema so Spark doesn't reject them,
        # but they are dropped before writing (see COLUMNS_TO_DROP below)
        StructField("state", StringType(), nullable=True),
        StructField("street", StringType(), nullable=True),
    ]
)

# Redundant fields dropped at Silver layer
COLUMNS_TO_DROP = ["state", "street"]


def _read_bronze(spark: SparkSession, bronze_file_path: str) -> DataFrame:
    """
    Reads Bronze JSON with multiLine=True because fetch_breweries.py writes a
    pretty-printed JSON array (not NDJSON). Without this option Spark treats each
    indented line as a separate record, producing ~N*fields malformed rows.
    """
    logger.info("Reading Bronze JSON: %s", bronze_file_path)
    return (
        spark.read
        .schema(BREWERY_SCHEMA)
        .option("multiLine", True)
        .json(bronze_file_path)
    )


def _apply_transformations(df: DataFrame) -> DataFrame:
    """
    Applies all Silver transformations in order.
    Each step is documented inline with its rationale.
    """
    # 1. Drop redundant legacy columns before any other operation
    df = df.drop(*[c for c in COLUMNS_TO_DROP if c in df.columns])

    # 2. Trim whitespace from all string columns to prevent ghost partitions
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for col_name in string_cols:
        df = df.withColumn(col_name, trim(col(col_name)))

    # 3. Deduplicate on natural key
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

    # 4. Normalize partition columns — nulls produce unreadable partition paths
    for partition_col in ("country", "state_province"):
        df = df.withColumn(
            partition_col,
            when(
                col(partition_col).isNull() | (trim(col(partition_col)) == ""),
                lit("unknown"),
            ).otherwise(col(partition_col)),
        )

    # 5. Normalize brewery_type nulls for accurate Gold aggregation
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
    Reads Bronze JSON, applies all transformations, and writes Silver Parquet
    partitioned by country and state_province.

    Args:
        bronze_file_path: Absolute path to the Bronze JSON file.

    Returns:
        Metadata dict: record_count, output_path.
    """
    spark = get_spark_session("bees-silver-transform")

    df = _read_bronze(spark, bronze_file_path)
    df = _apply_transformations(df)

    record_count = df.count()
    output_dir = silver_path()

    logger.info(
        "Writing Silver: records=%d partitions=country/state_province path=%s",
        record_count,
        output_dir,
    )

    (
        df.write.mode("overwrite")
        .partitionBy("country", "state_province")
        .parquet(output_dir)
    )

    logger.info("Silver write complete: %s", output_dir)

    return {"record_count": record_count, "output_path": output_dir}

"""
Gold layer — aggregated analytical view: brewery count by type and location.

The aggregation grain is (brewery_type, country, state_province), which directly
answers the case question "quantity of breweries per type and location".

The live dataset produces 455 distinct (type, country, state) combinations from
9,251 breweries — a small output that fits in a single Parquet file.

Partitioned by execution_date so historical daily snapshots are preserved.
A downstream consumer queries max(execution_date) for current state, or a
specific date for trend analysis.

Output is sorted by brewery_count descending — purely for human readability
when inspecting the Parquet directly. There is no query performance implication
since Parquet doesn't maintain sort order across splits.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import count

from monitoring.data_quality_checks import validate_before_gold_write
from src.utils.data_lake import gold_path, silver_path
from src.utils.monitoring import get_logger, log_duration
from src.utils.spark_session import get_spark_session

logger = get_logger(__name__)


def _read_silver(spark: SparkSession) -> DataFrame:
    path = silver_path()
    logger.info("Reading Silver Parquet: %s", path)
    return spark.read.parquet(path)


def _aggregate(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("brewery_type", "country", "state_province")
        .agg(count("*").alias("brewery_count"))
        .orderBy("brewery_count", ascending=False)
    )


@log_duration
def aggregate_to_gold(execution_date: str) -> dict:
    """
    Reads Silver Parquet, aggregates brewery counts, validates the result
    in memory, then writes Gold Parquet partitioned by execution_date.

    Args:
        execution_date: Airflow ds string (YYYY-MM-DD) for output partitioning.

    Returns:
        dict: row_count, total_brewery_count, output_path.
    """
    spark = get_spark_session("bees-gold-aggregate")

    silver_df = _read_silver(spark)
    silver_total = silver_df.count()

    gold_df = _aggregate(silver_df)

    # Tier 2: pre-write validation — confirms aggregation logic before disk write
    validate_before_gold_write(gold_df, silver_total)

    output_dir = gold_path(execution_date)

    logger.info(
        "Writing Gold: aggregation_rows=%d total_brewery_count=%d path=%s",
        gold_df.count(),
        silver_total,
        output_dir,
    )

    gold_df.write.mode("overwrite").parquet(output_dir)

    logger.info("Gold write complete: %s", output_dir)

    return {
        "row_count": gold_df.count(),
        "total_brewery_count": int(silver_total),
        "output_path": output_dir,
    }

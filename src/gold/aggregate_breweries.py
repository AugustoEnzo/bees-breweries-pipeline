"""
Gold layer — aggregated analytical view: brewery count by type and location.

Design decisions:
- Aggregation grain: (brewery_type, country, state_province) — matches the case spec
  "quantity of breweries per type and location".
- Output format: Parquet (not a database table) — allows downstream BI tools
  (DuckDB, Superset, Tableau) to read without additional infrastructure.
- Partitioned by execution_date: preserves historical daily snapshots. A consumer
  queries max(execution_date) for current state, or a specific date for trends.
- Record conservation invariant: SUM(brewery_count) in Gold must equal COUNT(*)
  in Silver. The data quality checks enforce this after every run.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import count

from src.utils.data_lake import gold_path, silver_path
from src.utils.monitoring import get_logger, log_duration
from src.utils.spark_session import get_spark_session

logger = get_logger(__name__)


def _read_silver(spark: SparkSession) -> DataFrame:
    path = silver_path()
    logger.info("Reading Silver Parquet: %s", path)
    return spark.read.parquet(path)


def _aggregate(df: DataFrame) -> DataFrame:
    """
    Aggregates brewery count by type and location.
    Ordered by brewery_count descending for human-readable output.
    """
    return (
        df.groupBy("brewery_type", "country", "state_province")
        .agg(count("*").alias("brewery_count"))
        .orderBy("brewery_count", ascending=False)
    )


@log_duration
def aggregate_to_gold(execution_date: str) -> dict:
    """
    Reads Silver Parquet, aggregates brewery counts, and writes Gold Parquet.

    Args:
        execution_date: Airflow ds string (YYYY-MM-DD) for output partitioning.

    Returns:
        Metadata dict: row_count, total_brewery_count, output_path.
    """
    spark = get_spark_session("bees-gold-aggregate")

    silver_df = _read_silver(spark)
    silver_total = silver_df.count()

    gold_df = _aggregate(silver_df)

    output_dir = gold_path(execution_date)
    row_count = gold_df.count()

    logger.info(
        "Writing Gold: aggregation_rows=%d total_brewery_count=%d path=%s",
        row_count,
        silver_total,
        output_dir,
    )

    gold_df.write.mode("overwrite").parquet(output_dir)

    logger.info("Gold write complete: %s", output_dir)

    return {
        "row_count": row_count,
        "total_brewery_count": int(silver_total),
        "output_path": output_dir,
    }

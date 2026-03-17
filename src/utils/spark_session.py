"""
SparkSession factory — always call get_spark_session() rather than building directly.
Using getOrCreate() makes this safe for reuse across tasks within the same process.
"""

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "bees-breweries-pipeline") -> SparkSession:
    """
    Returns a SparkSession in local mode with sensible defaults for a
    single-machine data lake pipeline.

    Configuration choices:
    - local[*]: uses all available cores (scales automatically on any host)
    - snappy compression: good balance of speed vs size for Parquet
    - partitionOverwriteMode=dynamic: re-run only overwrites partitions present
      in the new data, not the entire table — critical for incremental safety
    - adaptive query execution: auto-coalesces small shuffle partitions
    """
    return (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # Reduce default shuffle partitions (200 is too high for ~9K records)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

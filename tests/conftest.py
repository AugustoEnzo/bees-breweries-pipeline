"""
Pytest configuration and shared fixtures.

The SparkSession fixture is session-scoped: Spark starts once per pytest
invocation and is shared across all tests. This avoids the 10-15s JVM startup
cost per test file and the known issue of multiple SparkSessions conflicting
in the same process.

shuffle.partitions=2 is critical for test performance — the default (200)
causes 200 empty output files when writing a 20-row test dataset.
"""

import json
import os
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# Point the data lake at a temp directory during tests
os.environ.setdefault("DATA_LAKE_BASE_PATH", "/tmp/bees-test-data-lake")


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Session-scoped PySpark SparkSession for all unit/integration tests."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("bees-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Suppress verbose Spark/Hadoop logs during tests
        .config("spark.driver.extraJavaOptions", "-Dlog4j.logLevel=ERROR")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def fixtures_dir() -> Path:
    return Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def sample_breweries(fixtures_dir: Path) -> list[dict]:
    """20-record fixture with intentional nulls, duplicates, and whitespace."""
    with open(fixtures_dir / "sample_breweries.json", encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture()
def tmp_data_lake(tmp_path: Path, monkeypatch) -> Path:
    """
    Per-test isolated data lake in pytest's tmp_path.
    Monkeypatches DATA_LAKE_BASE_PATH so all src/ path functions redirect here.
    """
    monkeypatch.setenv("DATA_LAKE_BASE_PATH", str(tmp_path))
    # Force reload of data_lake module so BASE_PATH is re-read from env
    import importlib

    import src.utils.data_lake as dl
    importlib.reload(dl)
    yield tmp_path
    # Cleanup: reload with original env after test
    importlib.reload(dl)

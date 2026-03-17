"""
Integration test — full Bronze → Silver → Gold pipeline on fixture data.

Validates the complete pipeline flow using the 20-record fixture:
1. Writes fixture as Bronze JSON
2. Runs Silver transformation (reads Bronze, writes Parquet)
3. Runs Gold aggregation (reads Silver, writes Parquet)
4. Reads back all layers and asserts correctness

These tests exercise real file I/O and PySpark writes, unlike unit tests that
work on in-memory DataFrames. They catch issues like partition directory naming,
Parquet codec compatibility, and path resolver correctness.
"""

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.silver.transform_breweries import transform_to_silver
from src.gold.aggregate_breweries import aggregate_to_gold


EXECUTION_DATE = "2026-03-17"
# Fixture has 20 rows, 1 is a duplicate → 19 unique records after Silver transform
EXPECTED_SILVER_COUNT = 19


@pytest.fixture(scope="module")
def pipeline_data_lake(tmp_path_factory, fixtures_dir: Path):
    """
    Sets up a complete isolated data lake for the integration test.
    Writes the fixture JSON as Bronze input, then runs Silver and Gold.

    Uses os.environ directly (not monkeypatch) because monkeypatch is
    function-scoped and cannot be used in a module-scoped fixture.
    """
    import importlib
    import os

    base = tmp_path_factory.mktemp("integration_lake")
    original_base = os.environ.get("DATA_LAKE_BASE_PATH")

    # Override DATA_LAKE_BASE_PATH and reload path resolver so all src/ calls use base
    os.environ["DATA_LAKE_BASE_PATH"] = str(base)
    import src.utils.data_lake as dl
    importlib.reload(dl)

    # Write fixture data as the Bronze layer input
    bronze_dir = base / "bronze" / "breweries" / f"execution_date={EXECUTION_DATE}"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    bronze_file = bronze_dir / "breweries_raw.json"
    (fixtures_dir / "sample_breweries.json").read_bytes()
    bronze_file.write_bytes((fixtures_dir / "sample_breweries.json").read_bytes())

    # Run Silver transform
    silver_result = transform_to_silver(bronze_file_path=str(bronze_file))

    # Run Gold aggregation
    gold_result = aggregate_to_gold(execution_date=EXECUTION_DATE)

    yield {
        "base": base,
        "bronze_file": bronze_file,
        "silver_result": silver_result,
        "gold_result": gold_result,
    }

    # Restore original env and reload module
    if original_base is None:
        os.environ.pop("DATA_LAKE_BASE_PATH", None)
    else:
        os.environ["DATA_LAKE_BASE_PATH"] = original_base
    importlib.reload(dl)


class TestBronzeLayer:
    def test_bronze_file_exists(self, pipeline_data_lake):
        assert pipeline_data_lake["bronze_file"].exists()

    def test_bronze_is_valid_json(self, pipeline_data_lake):
        with open(pipeline_data_lake["bronze_file"]) as f:
            data = json.load(f)
        assert isinstance(data, list)
        assert len(data) == 20  # Fixture has 20 rows including 1 duplicate


class TestSilverLayer:
    def test_silver_directory_exists(self, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        silver_dir = base / "silver" / "breweries"
        assert silver_dir.exists(), "Silver directory must be created"

    def test_silver_parquet_files_written(self, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        silver_dir = base / "silver" / "breweries"
        parquet_files = list(silver_dir.rglob("*.parquet"))
        assert len(parquet_files) > 0, "At least one Parquet file must be written"

    def test_silver_partitioned_by_country(self, pipeline_data_lake):
        """Silver directory must have country=... subdirectories."""
        base = pipeline_data_lake["base"]
        silver_dir = base / "silver" / "breweries"
        country_dirs = [d for d in silver_dir.iterdir() if d.name.startswith("country=")]
        assert len(country_dirs) > 0, "Silver must be partitioned by country"

    def test_silver_partitioned_by_state(self, pipeline_data_lake):
        """Each country partition must have state_province=... subdirectories."""
        base = pipeline_data_lake["base"]
        silver_dir = base / "silver" / "breweries"
        state_dirs = list(silver_dir.rglob("state_province=*"))
        assert len(state_dirs) > 0, "Silver must be partitioned by state_province"

    def test_silver_record_count(self, spark: SparkSession, pipeline_data_lake):
        """After dedup, Silver must have exactly 19 records."""
        base = pipeline_data_lake["base"]
        silver_dir = base / "silver" / "breweries"
        df = spark.read.parquet(str(silver_dir))
        assert df.count() == EXPECTED_SILVER_COUNT

    def test_silver_no_null_ids(self, spark: SparkSession, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        df = spark.read.parquet(str(base / "silver" / "breweries"))
        assert df.filter(df.id.isNull()).count() == 0

    def test_silver_no_null_partition_columns(self, spark: SparkSession, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        df = spark.read.parquet(str(base / "silver" / "breweries"))
        assert df.filter(df.country.isNull()).count() == 0
        assert df.filter(df.state_province.isNull()).count() == 0

    def test_silver_state_and_street_columns_absent(self, spark: SparkSession, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        df = spark.read.parquet(str(base / "silver" / "breweries"))
        assert "state" not in df.columns
        assert "street" not in df.columns


class TestGoldLayer:
    def test_gold_directory_exists(self, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        gold_dir = base / "gold" / "breweries_by_type_location"
        assert gold_dir.exists()

    def test_gold_parquet_files_written(self, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        gold_dir = base / "gold" / "breweries_by_type_location"
        parquet_files = list(gold_dir.rglob("*.parquet"))
        assert len(parquet_files) > 0

    def test_gold_record_conservation(self, spark: SparkSession, pipeline_data_lake):
        """SUM(brewery_count) in Gold must equal EXPECTED_SILVER_COUNT."""
        base = pipeline_data_lake["base"]
        gold_dir = base / "gold" / "breweries_by_type_location"
        df = spark.read.parquet(str(gold_dir))
        total = df.agg({"brewery_count": "sum"}).collect()[0][0]
        assert int(total) == EXPECTED_SILVER_COUNT, (
            f"Record conservation failed: expected {EXPECTED_SILVER_COUNT}, got {total}"
        )

    def test_gold_has_expected_columns(self, spark: SparkSession, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        df = spark.read.parquet(
            str(base / "gold" / "breweries_by_type_location")
        )
        # execution_date appears as a partition column when reading from the root path
        expected = {"brewery_type", "country", "state_province", "brewery_count", "execution_date"}
        assert set(df.columns) == expected

    def test_gold_partitioned_by_execution_date(self, pipeline_data_lake):
        base = pipeline_data_lake["base"]
        gold_dir = base / "gold" / "breweries_by_type_location"
        date_dirs = [d for d in gold_dir.iterdir() if d.name.startswith("execution_date=")]
        assert len(date_dirs) >= 1, "Gold must have execution_date partition directory"

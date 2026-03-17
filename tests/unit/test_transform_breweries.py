"""
Unit tests for the Silver layer PySpark transformations.

Uses the session-scoped SparkSession from conftest.py.
Loads the 20-record fixture with intentional nulls, duplicates, and whitespace.

Test coverage:
- Schema enforcement (longitude/latitude are DoubleType)
- Deduplication removes exactly 1 duplicate record
- Null brewery_type becomes 'unknown'
- Null country/state_province become 'unknown'
- Whitespace in state_province is trimmed
- 'state' and 'street' columns are dropped
- Record count after all transforms
- Partition columns have zero nulls in output
"""

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType

from src.silver.transform_breweries import (
    COLUMNS_TO_DROP,
    _apply_transformations,
    _read_bronze,
)


@pytest.fixture(scope="module")
def bronze_file(tmp_path_factory, fixtures_dir: Path) -> str:
    """Write the fixture JSON to a temp file and return its path."""
    tmp = tmp_path_factory.mktemp("bronze")
    dest = tmp / "breweries_raw.json"
    dest.write_bytes((fixtures_dir / "sample_breweries.json").read_bytes())
    return str(dest)


@pytest.fixture(scope="module")
def raw_df(spark: SparkSession, bronze_file: str):
    """DataFrame read directly from fixture with schema applied."""
    return _read_bronze(spark, bronze_file)


@pytest.fixture(scope="module")
def transformed_df(spark: SparkSession, bronze_file: str):
    """DataFrame after all Silver transformations (no write)."""
    df = _read_bronze(spark, bronze_file)
    return _apply_transformations(df)


class TestSchemaEnforcement:
    def test_longitude_is_double(self, raw_df):
        field = {f.name: f for f in raw_df.schema.fields}["longitude"]
        assert isinstance(field.dataType, DoubleType), "longitude must be DoubleType"

    def test_latitude_is_double(self, raw_df):
        field = {f.name: f for f in raw_df.schema.fields}["latitude"]
        assert isinstance(field.dataType, DoubleType), "latitude must be DoubleType"

    def test_id_is_string(self, raw_df):
        field = {f.name: f for f in raw_df.schema.fields}["id"]
        assert isinstance(field.dataType, StringType)


class TestDeduplication:
    def test_removes_exact_duplicates(self, transformed_df):
        """Fixture has 20 rows with 1 duplicate pair → 19 distinct records."""
        count = transformed_df.count()
        assert count == 19, f"Expected 19 after dedup (1 duplicate removed), got {count}"

    def test_no_duplicate_ids(self, transformed_df):
        total = transformed_df.count()
        distinct = transformed_df.dropDuplicates(["id"]).count()
        assert total == distinct, "No duplicate ids should remain after transformation"


class TestNullHandling:
    def test_null_brewery_type_becomes_unknown(self, transformed_df):
        """Record with null brewery_type must be normalized to 'unknown'."""
        result = transformed_df.filter(
            transformed_df.id == "f0e1d2c3-b4a5-6789-0fed-cba987654321"
        ).select("brewery_type").collect()
        assert len(result) == 1
        assert result[0]["brewery_type"] == "unknown"

    def test_null_country_becomes_unknown(self, transformed_df):
        """Record with null country must be normalized to 'unknown'."""
        result = transformed_df.filter(
            transformed_df.id == "11111111-1111-1111-1111-111111111111"
        ).select("country").collect()
        assert len(result) == 1
        assert result[0]["country"] == "unknown"

    def test_null_state_province_becomes_unknown(self, transformed_df):
        """Record with null state_province must be normalized to 'unknown'."""
        result = transformed_df.filter(
            transformed_df.id == "11111111-1111-1111-1111-111111111111"
        ).select("state_province").collect()
        assert len(result) == 1
        assert result[0]["state_province"] == "unknown"

    def test_no_null_country_in_output(self, transformed_df):
        null_count = transformed_df.filter(transformed_df.country.isNull()).count()
        assert null_count == 0, "country must have no nulls after transformation"

    def test_no_null_state_province_in_output(self, transformed_df):
        null_count = transformed_df.filter(transformed_df.state_province.isNull()).count()
        assert null_count == 0, "state_province must have no nulls after transformation"


class TestWhitespaceTrimming:
    def test_state_province_trimmed(self, transformed_df):
        """'  Washington  ' must become 'Washington' after trim."""
        result = transformed_df.filter(
            transformed_df.id == "22222222-2222-2222-2222-222222222222"
        ).select("state_province").collect()
        assert len(result) == 1
        assert result[0]["state_province"] == "Washington"


class TestColumnDropping:
    def test_state_column_dropped(self, transformed_df):
        assert "state" not in transformed_df.columns, "'state' should be dropped in Silver"

    def test_street_column_dropped(self, transformed_df):
        assert "street" not in transformed_df.columns, "'street' should be dropped in Silver"

    def test_required_columns_present(self, transformed_df):
        required = {"id", "name", "brewery_type", "city", "state_province", "country"}
        missing = required - set(transformed_df.columns)
        assert not missing, f"Required columns missing: {missing}"

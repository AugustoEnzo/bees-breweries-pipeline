"""
Unit tests for monitoring/data_quality_checks.py

Covers:
- validate_bronze_file: file existence, count match, null ids, schema spot-check,
  duplicate warning, invalid JSON
- validate_before_silver_write: zero records, null partition columns, null ids
- validate_before_gold_write: zero rows, missing columns, bad brewery_count
"""

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from monitoring.data_quality_checks import (
    DataQualityError,
    validate_before_gold_write,
    validate_before_silver_write,
    validate_bronze_file,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

VALID_RECORD = {
    "id": "test-id-001",
    "name": "Test Brewery",
    "brewery_type": "micro",
    "country": "United States",
    "state_province": "Oregon",
}


def _write_bronze(path: Path, records: list[dict]) -> str:
    """Write a Bronze JSON file and return its path string."""
    f = path / "breweries_raw.json"
    f.write_text(json.dumps(records), encoding="utf-8")
    return str(f)


# ---------------------------------------------------------------------------
# validate_bronze_file
# ---------------------------------------------------------------------------

class TestValidateBronzeFile:
    def test_passes_on_valid_file(self, tmp_path):
        records = [VALID_RECORD, {**VALID_RECORD, "id": "test-id-002"}]
        path = _write_bronze(tmp_path, records)
        validate_bronze_file(path, expected_count=2)  # must not raise

    def test_raises_when_file_missing(self, tmp_path):
        with pytest.raises(DataQualityError, match="not found"):
            validate_bronze_file(str(tmp_path / "missing.json"), expected_count=1)

    def test_raises_when_file_empty(self, tmp_path):
        f = tmp_path / "empty.json"
        f.write_text("")
        with pytest.raises(DataQualityError, match="empty"):
            validate_bronze_file(str(f), expected_count=0)

    def test_raises_on_invalid_json(self, tmp_path):
        f = tmp_path / "bad.json"
        f.write_text("{not valid json")
        with pytest.raises(DataQualityError, match="not valid JSON"):
            validate_bronze_file(str(f), expected_count=1)

    def test_raises_when_root_is_not_array(self, tmp_path):
        f = tmp_path / "obj.json"
        f.write_text(json.dumps({"id": "x"}))
        with pytest.raises(DataQualityError, match="array"):
            validate_bronze_file(str(f), expected_count=1)

    def test_raises_on_count_mismatch(self, tmp_path):
        records = [VALID_RECORD]
        path = _write_bronze(tmp_path, records)
        with pytest.raises(DataQualityError, match="count mismatch"):
            validate_bronze_file(path, expected_count=99)

    def test_raises_on_null_id(self, tmp_path):
        records = [{**VALID_RECORD, "id": None}, VALID_RECORD]
        path = _write_bronze(tmp_path, records)
        with pytest.raises(DataQualityError, match="null"):
            validate_bronze_file(path, expected_count=2)

    def test_raises_on_empty_id(self, tmp_path):
        records = [{**VALID_RECORD, "id": ""}, VALID_RECORD]
        path = _write_bronze(tmp_path, records)
        with pytest.raises(DataQualityError, match="null"):
            validate_bronze_file(path, expected_count=2)

    def test_raises_on_missing_required_field(self, tmp_path):
        bad_record = {"id": "x", "country": "US"}  # missing 'name' and 'brewery_type'
        path = _write_bronze(tmp_path, [bad_record])
        with pytest.raises(DataQualityError, match="missing required fields"):
            validate_bronze_file(path, expected_count=1)

    def test_warns_on_duplicates_but_does_not_raise(self, tmp_path, caplog):
        """Duplicate ids in Bronze are a warning, not an error — Silver will dedup."""
        records = [VALID_RECORD, VALID_RECORD]  # same id twice
        path = _write_bronze(tmp_path, records)
        import logging
        with caplog.at_level(logging.WARNING):
            validate_bronze_file(path, expected_count=2)
        assert any("duplicate" in m.lower() for m in caplog.messages)


# ---------------------------------------------------------------------------
# validate_before_silver_write
# ---------------------------------------------------------------------------

SILVER_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("brewery_type", StringType(), True),
    StructField("country", StringType(), True),
    StructField("state_province", StringType(), True),
])


class TestValidateBeforeSilverWrite:
    def test_passes_on_valid_dataframe(self, spark: SparkSession):
        df = spark.createDataFrame(
            [("id-1", "micro", "United States", "Oregon")],
            schema=SILVER_SCHEMA,
        )
        validate_before_silver_write(df, record_count=1)  # must not raise

    def test_raises_on_zero_records(self, spark: SparkSession):
        df = spark.createDataFrame([], schema=SILVER_SCHEMA)
        with pytest.raises(DataQualityError, match="0 records"):
            validate_before_silver_write(df, record_count=0)

    def test_raises_on_null_country(self, spark: SparkSession):
        df = spark.createDataFrame(
            [("id-1", "micro", None, "Oregon")],
            schema=SILVER_SCHEMA,
        )
        with pytest.raises(DataQualityError, match="country"):
            validate_before_silver_write(df, record_count=1)

    def test_raises_on_null_state_province(self, spark: SparkSession):
        df = spark.createDataFrame(
            [("id-1", "micro", "United States", None)],
            schema=SILVER_SCHEMA,
        )
        with pytest.raises(DataQualityError, match="state_province"):
            validate_before_silver_write(df, record_count=1)

    def test_raises_on_null_id(self, spark: SparkSession):
        df = spark.createDataFrame(
            [(None, "micro", "United States", "Oregon")],
            schema=SILVER_SCHEMA,
        )
        with pytest.raises(DataQualityError, match="null 'id'"):
            validate_before_silver_write(df, record_count=1)


# ---------------------------------------------------------------------------
# validate_before_gold_write
# ---------------------------------------------------------------------------

GOLD_SCHEMA = StructType([
    StructField("brewery_type", StringType(), True),
    StructField("country", StringType(), True),
    StructField("state_province", StringType(), True),
    StructField("brewery_count", LongType(), True),
])


class TestValidateBeforeGoldWrite:
    def test_passes_on_valid_dataframe(self, spark: SparkSession):
        df = spark.createDataFrame(
            [("micro", "United States", "Oregon", 100)],
            schema=GOLD_SCHEMA,
        )
        validate_before_gold_write(df, silver_total=100)  # must not raise

    def test_raises_on_zero_rows(self, spark: SparkSession):
        df = spark.createDataFrame([], schema=GOLD_SCHEMA)
        with pytest.raises(DataQualityError, match="0 rows"):
            validate_before_gold_write(df, silver_total=100)

    def test_raises_on_missing_column(self, spark: SparkSession):
        schema = StructType([
            StructField("brewery_type", StringType(), True),
            StructField("country", StringType(), True),
            # Missing state_province and brewery_count
        ])
        df = spark.createDataFrame([("micro", "US")], schema=schema)
        with pytest.raises(DataQualityError, match="missing"):
            validate_before_gold_write(df, silver_total=1)

    def test_raises_on_zero_brewery_count(self, spark: SparkSession):
        df = spark.createDataFrame(
            [("micro", "United States", "Oregon", 0)],
            schema=GOLD_SCHEMA,
        )
        with pytest.raises(DataQualityError, match="brewery_count <= 0"):
            validate_before_gold_write(df, silver_total=100)

    def test_raises_on_negative_brewery_count(self, spark: SparkSession):
        df = spark.createDataFrame(
            [("micro", "United States", "Oregon", -5)],
            schema=GOLD_SCHEMA,
        )
        with pytest.raises(DataQualityError, match="brewery_count <= 0"):
            validate_before_gold_write(df, silver_total=100)

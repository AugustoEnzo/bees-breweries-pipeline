"""
Unit tests for the Gold layer aggregation.

Tests verify:
- Output schema has exactly the expected columns
- brewery_count values are positive integers
- SUM(brewery_count) == total input records (record conservation)
- All brewery_type values from Silver appear in Gold output
- Results are ordered by brewery_count descending
"""

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.silver.transform_breweries import _apply_transformations, _read_bronze
from src.gold.aggregate_breweries import _aggregate


@pytest.fixture(scope="module")
def silver_df(spark: SparkSession, fixtures_dir: Path, tmp_path_factory):
    """Apply Silver transforms to fixture data without writing to disk."""
    tmp = tmp_path_factory.mktemp("bronze_agg")
    src = fixtures_dir / "sample_breweries.json"
    dest = tmp / "breweries_raw.json"
    dest.write_bytes(src.read_bytes())

    raw = _read_bronze(spark, str(dest))
    return _apply_transformations(raw)


@pytest.fixture(scope="module")
def gold_df(silver_df):
    return _aggregate(silver_df)


class TestGoldSchema:
    def test_has_exactly_four_columns(self, gold_df):
        assert len(gold_df.columns) == 4, (
            f"Gold must have exactly 4 columns, got: {gold_df.columns}"
        )

    def test_has_required_columns(self, gold_df):
        required = {"brewery_type", "country", "state_province", "brewery_count"}
        assert set(gold_df.columns) == required


class TestGoldAggregation:
    def test_record_conservation(self, silver_df, gold_df):
        """SUM(brewery_count) must equal total Silver records."""
        silver_total = silver_df.count()
        gold_sum = gold_df.agg({"brewery_count": "sum"}).collect()[0][0]
        assert int(gold_sum) == silver_total, (
            f"Record conservation failed: silver={silver_total}, gold_sum={gold_sum}"
        )

    def test_all_brewery_counts_positive(self, gold_df):
        zero_or_negative = gold_df.filter(gold_df.brewery_count <= 0).count()
        assert zero_or_negative == 0, "All brewery_count values must be positive"

    def test_no_null_brewery_type(self, gold_df):
        null_count = gold_df.filter(gold_df.brewery_type.isNull()).count()
        assert null_count == 0, "Gold brewery_type must not contain nulls"

    def test_unknown_type_captured(self, gold_df):
        """Fixture has 1 null brewery_type record → should appear as 'unknown' in Gold."""
        unknown_rows = gold_df.filter(gold_df.brewery_type == "unknown").count()
        assert unknown_rows >= 1, "Records with null brewery_type must appear as 'unknown' in Gold"

    def test_ordered_by_count_descending(self, gold_df):
        """Top row must have brewery_count >= all other rows."""
        counts = [row.brewery_count for row in gold_df.collect()]
        assert counts == sorted(counts, reverse=True), (
            "Gold output must be ordered by brewery_count descending"
        )

    def test_all_input_types_present(self, silver_df, gold_df):
        """Every distinct brewery_type in Silver must appear in Gold."""
        silver_types = {row.brewery_type for row in silver_df.select("brewery_type").distinct().collect()}
        gold_types = {row.brewery_type for row in gold_df.select("brewery_type").distinct().collect()}
        missing = silver_types - gold_types
        assert not missing, f"These brewery types are in Silver but missing from Gold: {missing}"

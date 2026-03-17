"""
Data lake path resolver and directory helpers.

All layer modules must obtain their paths through this module so that
the base path is configurable via environment variable (local dev, CI, Docker).
"""

import os
from pathlib import Path

BASE_PATH = os.getenv("DATA_LAKE_BASE_PATH", "data")


def bronze_path(execution_date: str) -> str:
    """
    Returns the full file path for the Bronze raw JSON file.
    Creates the directory tree if it does not exist.

    Structure: <base>/bronze/breweries/execution_date=<date>/breweries_raw.json
    """
    path = Path(BASE_PATH) / "bronze" / "breweries" / f"execution_date={execution_date}"
    path.mkdir(parents=True, exist_ok=True)
    return str(path / "breweries_raw.json")


def silver_path() -> str:
    """
    Returns the root directory for the Silver Parquet table.
    Parquet files are written with partitionBy(country, state_province).

    Structure: <base>/silver/breweries/country=.../state_province=.../part-*.parquet
    """
    path = Path(BASE_PATH) / "silver" / "breweries"
    path.mkdir(parents=True, exist_ok=True)
    return str(path)


def gold_path(execution_date: str) -> str:
    """
    Returns the output directory for the Gold aggregation Parquet.
    Partitioned by execution_date to preserve historical snapshots.

    Structure: <base>/gold/breweries_by_type_location/execution_date=<date>/part-*.parquet
    """
    path = (
        Path(BASE_PATH)
        / "gold"
        / "breweries_by_type_location"
        / f"execution_date={execution_date}"
    )
    path.mkdir(parents=True, exist_ok=True)
    return str(path)

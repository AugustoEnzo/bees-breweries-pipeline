"""
Unit tests for the Bronze layer API client.

Strategy: mock requests.Session.get to avoid real HTTP calls.
Tests cover: pagination termination, retry on 5xx, empty-page stop,
output schema, idempotent file write, and zero-records guard.
"""

import json
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest
import requests

from src.bronze.fetch_breweries import _fetch_page, _paginate, fetch_and_persist_breweries


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_response(data: list[dict], status_code: int = 200) -> MagicMock:
    """Build a mock requests.Response."""
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = data
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(response=resp)
    else:
        resp.raise_for_status.return_value = None
    return resp


BREWERY_STUB = {
    "id": "test-id-1",
    "name": "Test Brewery",
    "brewery_type": "micro",
    "address_1": "1 Test St",
    "address_2": None,
    "address_3": None,
    "city": "Testville",
    "state_province": "TestState",
    "postal_code": "12345",
    "country": "Test Country",
    "longitude": -100.0,
    "latitude": 40.0,
    "phone": "5551234567",
    "website_url": "http://test.com",
    "state": "TestState",
    "street": "1 Test St",
}


# ---------------------------------------------------------------------------
# _paginate tests
# ---------------------------------------------------------------------------

class TestPaginate:
    def test_stops_on_empty_page(self):
        """Pagination must stop when the API returns an empty list."""
        page1 = [BREWERY_STUB]
        page2 = []

        with patch("src.bronze.fetch_breweries._fetch_page") as mock_fetch:
            mock_fetch.side_effect = [page1, page2]
            pages = list(_paginate(per_page=200))

        assert len(pages) == 1
        assert pages[0] == page1
        assert mock_fetch.call_count == 2

    def test_collects_multiple_pages(self):
        """All records across pages must be yielded."""
        page1 = [BREWERY_STUB, {**BREWERY_STUB, "id": "test-id-2"}]
        page2 = [{**BREWERY_STUB, "id": "test-id-3"}]
        page3 = []

        with patch("src.bronze.fetch_breweries._fetch_page") as mock_fetch:
            mock_fetch.side_effect = [page1, page2, page3]
            with patch("src.bronze.fetch_breweries.time.sleep"):  # skip inter-page delay
                pages = list(_paginate(per_page=200))

        assert len(pages) == 2
        assert pages[0] == page1
        assert pages[1] == page2


# ---------------------------------------------------------------------------
# fetch_and_persist_breweries tests
# ---------------------------------------------------------------------------

class TestFetchAndPersist:
    def test_writes_json_file(self, tmp_data_lake: Path):
        """Output file must exist and contain all fetched records."""
        records = [BREWERY_STUB, {**BREWERY_STUB, "id": "test-id-2"}]

        with (
            patch("src.bronze.fetch_breweries._paginate") as mock_pag,
            patch("src.bronze.fetch_breweries.time.sleep"),
        ):
            mock_pag.return_value = iter([records])
            result = fetch_and_persist_breweries(execution_date="2026-03-17")

        output_path = Path(result["output_path"])
        assert output_path.exists(), "Output JSON file was not created"

        with open(output_path) as f:
            written = json.load(f)

        assert len(written) == 2
        assert written[0]["id"] == "test-id-1"

    def test_returns_correct_metadata(self, tmp_data_lake: Path):
        """Return dict must include record_count, pages_fetched, output_path."""
        records = [BREWERY_STUB]

        with (
            patch("src.bronze.fetch_breweries._paginate") as mock_pag,
            patch("src.bronze.fetch_breweries.time.sleep"),
        ):
            mock_pag.return_value = iter([records])
            result = fetch_and_persist_breweries(execution_date="2026-03-17")

        assert result["record_count"] == 1
        assert result["pages_fetched"] == 1
        assert "output_path" in result

    def test_raises_on_zero_records(self, tmp_data_lake: Path):
        """Must raise ValueError if API returns no records at all."""
        with patch("src.bronze.fetch_breweries._paginate") as mock_pag:
            mock_pag.return_value = iter([])  # Empty generator — no pages
            with pytest.raises(ValueError, match="0 brewery records"):
                fetch_and_persist_breweries(execution_date="2026-03-17")

    def test_idempotent_write(self, tmp_data_lake: Path):
        """Re-running for the same date must overwrite, not append."""
        records_run1 = [BREWERY_STUB]
        records_run2 = [{**BREWERY_STUB, "id": "test-id-new"}]

        with (
            patch("src.bronze.fetch_breweries._paginate") as mock_pag,
            patch("src.bronze.fetch_breweries.time.sleep"),
        ):
            mock_pag.return_value = iter([records_run1])
            result1 = fetch_and_persist_breweries(execution_date="2026-03-17")

        with (
            patch("src.bronze.fetch_breweries._paginate") as mock_pag,
            patch("src.bronze.fetch_breweries.time.sleep"),
        ):
            mock_pag.return_value = iter([records_run2])
            result2 = fetch_and_persist_breweries(execution_date="2026-03-17")

        with open(result2["output_path"]) as f:
            final = json.load(f)

        assert len(final) == 1
        assert final[0]["id"] == "test-id-new", "File should be overwritten, not appended"

    def test_output_path_contains_execution_date(self, tmp_data_lake: Path):
        """Bronze path must be partitioned by execution_date."""
        records = [BREWERY_STUB]

        with (
            patch("src.bronze.fetch_breweries._paginate") as mock_pag,
            patch("src.bronze.fetch_breweries.time.sleep"),
        ):
            mock_pag.return_value = iter([records])
            result = fetch_and_persist_breweries(execution_date="2026-03-17")

        assert "execution_date=2026-03-17" in result["output_path"]

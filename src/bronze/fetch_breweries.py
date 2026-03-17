"""
Bronze layer — raw ingestion from the Open Brewery DB API.

Responsibilities:
- Paginate through all API pages (per_page=200, loop-until-empty)
- Retry transient HTTP failures with exponential backoff (via tenacity)
- Persist the full raw JSON payload with zero transformations
- Return metadata for downstream XCom / monitoring

Design decisions:
- Single JSON file per execution_date (not one-per-page): dataset is ~9K records /
  ~2.5 MB — single file is trivially auditable and avoids small-file overhead.
- Loop-until-empty pagination (not fixed page count): the total record count will
  grow over time; hardcoding page count would silently drop new records.
- Raw JSON (not NDJSON): preserves native API array structure, readable without tooling.
- Idempotent write: re-running for the same execution_date overwrites the file.
"""

import json
import os
import time
from typing import Generator

import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from src.utils.data_lake import bronze_path
from src.utils.monitoring import get_logger, log_duration

logger = get_logger(__name__)

API_BASE_URL = os.getenv("BREWERY_API_BASE_URL", "https://api.openbrewerydb.org/v1")
DEFAULT_PER_PAGE = 200
REQUEST_TIMEOUT = 30
INTER_PAGE_DELAY = 0.3  # seconds between pages — polite to the free public API


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    retry=retry_if_exception_type(
        (requests.HTTPError, requests.ConnectionError, requests.Timeout)
    ),
    before_sleep=before_sleep_log(logger, 30),  # 30 = logging.WARNING
    reraise=True,
)
def _fetch_page(session: requests.Session, page: int, per_page: int) -> list[dict]:
    """
    Fetches a single page from the Open Brewery DB API.
    Decorated with tenacity: 3 attempts, exponential backoff 2s → 4s → 8s.
    Raises on 4xx/5xx after exhausting retries.
    """
    url = f"{API_BASE_URL}/breweries"
    response = session.get(
        url,
        params={"page": page, "per_page": per_page},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    return response.json()


def _paginate(per_page: int = DEFAULT_PER_PAGE) -> Generator[list[dict], None, None]:
    """
    Generator that yields pages of brewery records until the API returns an empty page.

    Uses a persistent HTTP session for TCP connection reuse across pages.
    Applies a small inter-page delay to avoid overwhelming the free public API.
    """
    session = requests.Session()
    session.headers.update(
        {
            "Accept": "application/json",
            "User-Agent": "bees-breweries-pipeline/1.0",
        }
    )

    try:
        page = 1
        while True:
            logger.info("Fetching page %d (per_page=%d)", page, per_page)
            records = _fetch_page(session, page, per_page)

            if not records:
                logger.info(
                    "Empty page received at page=%d — pagination complete", page
                )
                break

            logger.info("Page %d: received %d records", page, len(records))
            yield records

            page += 1
            time.sleep(INTER_PAGE_DELAY)
    finally:
        session.close()


@log_duration
def fetch_and_persist_breweries(
    execution_date: str,
    per_page: int = DEFAULT_PER_PAGE,
) -> dict:
    """
    Orchestrates full API pagination and persists raw JSON to the Bronze layer.

    Args:
        execution_date: Airflow ds string (YYYY-MM-DD) used for path partitioning.
        per_page: Records per API page request (API max = 200).

    Returns:
        Metadata dict: record_count, pages_fetched, output_path.

    Raises:
        ValueError: If the API returns zero records (network/API issue).
    """
    all_records: list[dict] = []
    pages_fetched = 0

    for page_records in _paginate(per_page=per_page):
        all_records.extend(page_records)
        pages_fetched += 1

    if not all_records:
        raise ValueError(
            "API returned 0 brewery records. "
            "Verify API availability at: https://api.openbrewerydb.org/v1/breweries"
        )

    output_path = bronze_path(execution_date)

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(all_records, f, ensure_ascii=False, indent=2)

    logger.info(
        "Bronze persisted: records=%d pages=%d path=%s",
        len(all_records),
        pages_fetched,
        output_path,
    )

    return {
        "record_count": len(all_records),
        "pages_fetched": pages_fetched,
        "output_path": output_path,
    }

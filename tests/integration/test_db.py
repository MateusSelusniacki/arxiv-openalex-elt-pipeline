"""Integration tests against a real Postgres instance.

Requires the warehouse database to be up and reachable, e.g.:
    docker compose up -d postgres-warehouse

Uses arxiv_id/source values prefixed with "zz_test_" and cleans them up in a
fixture teardown so this never pollutes real pipeline data.
"""

from __future__ import annotations

from datetime import date

import psycopg2
import pytest

from elt.arxiv_client import ArxivPaper
from elt.config import WarehouseConfig
from elt.db import (
    get_arxiv_ids_missing_openalex,
    get_connection,
    get_watermark,
    set_watermark,
    upsert_arxiv_papers,
    upsert_openalex_works,
)
from elt.openalex_client import OpenAlexMatch

TEST_ARXIV_ID = "zz_test_0001"
TEST_SOURCE = "zz_test_source"


@pytest.fixture
def conn():
    config = WarehouseConfig()
    try:
        connection = get_connection(config)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"warehouse Postgres not reachable: {exc}")
    yield connection
    with connection.cursor() as cur:
        cur.execute("DELETE FROM raw.openalex_works WHERE arxiv_id = %s", (TEST_ARXIV_ID,))
        cur.execute("DELETE FROM raw.arxiv_papers WHERE arxiv_id = %s", (TEST_ARXIV_ID,))
        cur.execute("DELETE FROM raw.etl_watermark WHERE source = %s", (TEST_SOURCE,))
    connection.commit()
    connection.close()


def _paper() -> ArxivPaper:
    return ArxivPaper(
        arxiv_id=TEST_ARXIV_ID,
        title="Integration Test Paper",
        abstract="Abstract",
        submitted_date=date(2026, 1, 1),
        updated_date=date(2026, 1, 1),
        primary_category="cs.CL",
        categories=["cs.CL"],
        authors=["Test Author"],
        doi=None,
        journal_ref=None,
        abs_url=None,
        pdf_url=None,
    )


def test_upsert_arxiv_papers_is_idempotent(conn):
    inserted = upsert_arxiv_papers(conn, [_paper()])
    assert inserted == 1

    # Re-running with the same arxiv_id should update, not duplicate.
    upsert_arxiv_papers(conn, [_paper()])
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.arxiv_papers WHERE arxiv_id = %s", (TEST_ARXIV_ID,))
        assert cur.fetchone()[0] == 1


def test_watermark_round_trip(conn):
    assert get_watermark(conn, TEST_SOURCE) is None

    set_watermark(conn, TEST_SOURCE, "2026-08-01")
    assert get_watermark(conn, TEST_SOURCE) == "2026-08-01"

    set_watermark(conn, TEST_SOURCE, "2026-08-02")
    assert get_watermark(conn, TEST_SOURCE) == "2026-08-02"


def test_get_arxiv_ids_missing_openalex(conn):
    upsert_arxiv_papers(conn, [_paper()])
    assert TEST_ARXIV_ID in get_arxiv_ids_missing_openalex(conn, [TEST_ARXIV_ID])

    upsert_openalex_works(
        conn, [OpenAlexMatch(arxiv_id=TEST_ARXIV_ID, openalex_id="W123", payload={"cited_by_count": 0})]
    )
    assert TEST_ARXIV_ID not in get_arxiv_ids_missing_openalex(conn, [TEST_ARXIV_ID])

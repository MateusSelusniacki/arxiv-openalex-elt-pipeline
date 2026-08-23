"""Client for the arXiv API (https://info.arxiv.org/help/api/user-manual.html).

Design notes (see ARCHITECTURE.md for the full write-up):

* The API caps any single `search_query` at 30,000 total results
  (`start + max_results <= 30000`). We stay far under that by chunking the
  requested date range into one-month windows and issuing one combined
  `(cat:A OR cat:B OR ...) AND submittedDate:[...]` query per window -- this
  also gives arXiv-side deduplication of cross-listed papers for free
  (a paper listed under both cs.AI and cs.LG appears once per query).
* The docs ask API consumers to "play nice" with a ~3 second delay between
  requests when calling the API repeatedly; `request_delay_seconds` enforces
  that unconditionally rather than trusting callers to remember it.
* Responses are Atom 1.0 XML. We parse them into plain dicts immediately --
  Postgres JSONB has no XML type, and downstream dbt models only ever see
  SQL/JSON, never XML.
"""

from __future__ import annotations

import logging
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Iterator

import requests

from elt.config import ArxivConfig

logger = logging.getLogger(__name__)

_ATOM_NS = "http://www.w3.org/2005/Atom"
_OPENSEARCH_NS = "http://a9.com/-/spec/opensearch/1.1/"
_ARXIV_NS = "http://arxiv.org/schemas/atom"
_NS = {"atom": _ATOM_NS, "opensearch": _OPENSEARCH_NS, "arxiv": _ARXIV_NS}


@dataclass(frozen=True)
class ArxivPaper:
    arxiv_id: str
    title: str
    abstract: str
    submitted_date: date
    updated_date: date
    primary_category: str
    categories: list[str]
    authors: list[str]
    doi: str | None
    journal_ref: str | None
    abs_url: str | None
    pdf_url: str | None

    def to_payload(self) -> dict:
        """JSON-serializable representation stored verbatim in raw.arxiv_papers.payload."""
        return {
            "arxiv_id": self.arxiv_id,
            "title": self.title,
            "abstract": self.abstract,
            "submitted_date": self.submitted_date.isoformat(),
            "updated_date": self.updated_date.isoformat(),
            "primary_category": self.primary_category,
            "categories": self.categories,
            "authors": self.authors,
            "doi": self.doi,
            "journal_ref": self.journal_ref,
            "abs_url": self.abs_url,
            "pdf_url": self.pdf_url,
        }


def month_windows(start_date: date, end_date: date) -> Iterator[tuple[date, date]]:
    """Split [start_date, end_date] into inclusive one-calendar-month windows."""
    if start_date > end_date:
        return
    cursor = date(start_date.year, start_date.month, 1)
    while cursor <= end_date:
        if cursor.month == 12:
            next_month = date(cursor.year + 1, 1, 1)
        else:
            next_month = date(cursor.year, cursor.month + 1, 1)
        window_start = max(cursor, start_date)
        window_end = min(next_month - timedelta(days=1), end_date)
        yield window_start, window_end
        cursor = next_month


def _build_search_query(categories: tuple[str, ...], window_start: date, window_end: date) -> str:
    category_expr = " OR ".join(f"cat:{c}" for c in categories)
    start_str = window_start.strftime("%Y%m%d") + "0000"
    end_str = window_end.strftime("%Y%m%d") + "2359"
    return f"({category_expr}) AND submittedDate:[{start_str} TO {end_str}]"


def _strip_arxiv_id(entry_id_url: str) -> str:
    """'http://arxiv.org/abs/2301.00001v2' -> '2301.00001'."""
    tail = entry_id_url.rsplit("/abs/", 1)[-1]
    if "v" in tail:
        base, _, version = tail.rpartition("v")
        if version.isdigit():
            return base
    return tail


def _parse_date(value: str) -> date:
    return datetime.strptime(value[:10], "%Y-%m-%d").date()


def _parse_entry(entry: ET.Element) -> ArxivPaper:
    def text(tag: str, ns: str = _ATOM_NS) -> str | None:
        el = entry.find(f"{{{ns}}}{tag}")
        return el.text.strip() if el is not None and el.text else None

    arxiv_id = _strip_arxiv_id(text("id") or "")
    authors = [
        (name_el.text or "").strip()
        for author_el in entry.findall(f"{{{_ATOM_NS}}}author")
        for name_el in author_el.findall(f"{{{_ATOM_NS}}}name")
    ]
    categories = [
        cat_el.get("term")
        for cat_el in entry.findall(f"{{{_ATOM_NS}}}category")
        if cat_el.get("term")
    ]
    primary_category_el = entry.find(f"{{{_ARXIV_NS}}}primary_category")
    primary_category = (
        primary_category_el.get("term") if primary_category_el is not None else (categories[0] if categories else "")
    )

    abs_url, pdf_url = None, None
    for link_el in entry.findall(f"{{{_ATOM_NS}}}link"):
        if link_el.get("title") == "pdf":
            pdf_url = link_el.get("href")
        elif link_el.get("rel") == "alternate":
            abs_url = link_el.get("href")

    return ArxivPaper(
        arxiv_id=arxiv_id,
        title=(text("title") or "").replace("\n", " ").strip(),
        abstract=(text("summary") or "").replace("\n", " ").strip(),
        submitted_date=_parse_date(text("published") or ""),
        updated_date=_parse_date(text("updated") or ""),
        primary_category=primary_category or "",
        categories=categories,
        authors=authors,
        doi=text("doi", ns=_ARXIV_NS),
        journal_ref=text("journal_ref", ns=_ARXIV_NS),
        abs_url=abs_url,
        pdf_url=pdf_url,
    )


def parse_feed(xml_text: str) -> tuple[int, list[ArxivPaper]]:
    root = ET.fromstring(xml_text)
    total_results_el = root.find("opensearch:totalResults", _NS)
    total_results = int(total_results_el.text) if total_results_el is not None else 0
    papers = [_parse_entry(entry) for entry in root.findall("atom:entry", _NS)]
    return total_results, papers


def fetch_page(
    config: ArxivConfig,
    search_query: str,
    start: int,
    session: requests.Session | None = None,
    max_attempts: int = 3,
) -> str:
    """Fetch one page of results, retrying transient failures with backoff."""
    http = session or requests
    params = {
        "search_query": search_query,
        "start": start,
        "max_results": config.page_size,
        "sortBy": "submittedDate",
        "sortOrder": "ascending",
    }
    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = http.get(config.base_url, params=params, timeout=30)
            response.raise_for_status()
            return response.text
        except requests.RequestException as exc:  # network error or non-2xx
            last_error = exc
            logger.warning("arXiv request failed (attempt %d/%d): %s", attempt, max_attempts, exc)
            time.sleep(config.request_delay_seconds * attempt)
    raise RuntimeError(f"arXiv request failed after {max_attempts} attempts") from last_error


def fetch_papers(
    config: ArxivConfig,
    start_date: date,
    end_date: date,
    session: requests.Session | None = None,
) -> Iterator[ArxivPaper]:
    """Yield every paper submitted in [start_date, end_date] across configured categories.

    Chunks by calendar month to stay well under arXiv's 30,000-result-per-query
    cap and sleeps `request_delay_seconds` between every HTTP call.
    """
    for window_start, window_end in month_windows(start_date, end_date):
        search_query = _build_search_query(config.categories, window_start, window_end)
        start = 0
        seen_in_window = 0
        total_results: int | None = None
        while total_results is None or start < total_results:
            if start >= config.max_results_per_query:
                logger.warning(
                    "Window %s..%s exceeds arXiv's %d-result pagination cap; truncating.",
                    window_start, window_end, config.max_results_per_query,
                )
                break
            xml_text = fetch_page(config, search_query, start, session=session)
            time.sleep(config.request_delay_seconds)
            total_results, papers = parse_feed(xml_text)
            if not papers:
                break
            for paper in papers:
                yield paper
            seen_in_window += len(papers)
            start += len(papers)
        logger.info(
            "arXiv window %s..%s: fetched %d/%s papers",
            window_start, window_end, seen_in_window, total_results,
        )

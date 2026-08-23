"""Client for the OpenAlex Works API (https://docs.openalex.org).

Matching strategy: arXiv has minted a DOI of the form
`10.48550/arXiv.<arxiv_id>` for every paper (confirmed to resolve for papers
as old as 2019, well before our extraction window) since the arXiv/DataCite
DOI program launched. Rather than relying on the optional `<arxiv:doi>`
field in arXiv's own metadata (empty for a meaningful share of entries), we
construct this DOI ourselves and look works up by it -- deterministic, no
fuzzy title/author matching required.

OpenAlex's `filter=doi:A|B|C` OR-syntax lets us resolve a whole batch of
DOIs in one request instead of one request per paper, which is the
difference between an enrichment pass measured in minutes rather than hours
for tens of thousands of papers. As of this writing OpenAlex does not
require an API key for this volume of traffic; supplying `mailto` opts into
their "polite pool" for more consistent response times.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Iterable, Iterator

import requests

from elt.config import OpenAlexConfig

logger = logging.getLogger(__name__)

_DOI_PREFIX = "10.48550/arxiv."


def arxiv_id_to_doi(arxiv_id: str) -> str:
    return f"{_DOI_PREFIX}{arxiv_id.lower()}"


def _doi_to_arxiv_id(doi: str) -> str | None:
    doi = doi.lower()
    if doi.startswith("https://doi.org/"):
        doi = doi[len("https://doi.org/"):]
    if doi.startswith(_DOI_PREFIX):
        return doi[len(_DOI_PREFIX):]
    return None


def _batched(items: list[str], batch_size: int) -> Iterator[list[str]]:
    for i in range(0, len(items), batch_size):
        yield items[i : i + batch_size]


@dataclass(frozen=True)
class OpenAlexMatch:
    arxiv_id: str
    openalex_id: str
    payload: dict


def fetch_batch(
    config: OpenAlexConfig,
    arxiv_ids: list[str],
    session: requests.Session | None = None,
    max_attempts: int = 3,
) -> list[OpenAlexMatch]:
    """Look up a batch (<= config.batch_size) of arXiv IDs in one request."""
    http = session or requests
    dois = [arxiv_id_to_doi(a) for a in arxiv_ids]
    params = {
        "filter": "doi:" + "|".join(dois),
        "per-page": max(len(dois), 1),
    }
    if config.mailto:
        params["mailto"] = config.mailto

    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = http.get(f"{config.base_url}/works", params=params, timeout=30)
            response.raise_for_status()
            body = response.json()
            break
        except requests.RequestException as exc:
            last_error = exc
            logger.warning("OpenAlex request failed (attempt %d/%d): %s", attempt, max_attempts, exc)
            time.sleep((1 / config.requests_per_second) * attempt * 3)
    else:
        raise RuntimeError(f"OpenAlex request failed after {max_attempts} attempts") from last_error

    # OpenAlex has been observed to return the same underlying work twice for
    # a single DOI filter value (duplicate/merged-record artifacts on their
    # side). Keep the highest-citation-count copy per arXiv ID deterministically.
    best_by_arxiv_id: dict[str, OpenAlexMatch] = {}
    for work in body.get("results", []):
        doi = (work.get("ids") or {}).get("doi") or work.get("doi") or ""
        arxiv_id = _doi_to_arxiv_id(doi)
        if arxiv_id is None:
            continue
        candidate = OpenAlexMatch(arxiv_id=arxiv_id, openalex_id=work.get("id", ""), payload=work)
        existing = best_by_arxiv_id.get(arxiv_id)
        if existing is None or work.get("cited_by_count", 0) > existing.payload.get("cited_by_count", 0):
            best_by_arxiv_id[arxiv_id] = candidate
    return list(best_by_arxiv_id.values())


def fetch_all(
    config: OpenAlexConfig,
    arxiv_ids: Iterable[str],
    session: requests.Session | None = None,
) -> Iterator[OpenAlexMatch]:
    """Enrich every arXiv ID in `arxiv_ids`, batching requests and rate-limiting."""
    unique_ids = list(dict.fromkeys(arxiv_ids))
    delay = 1 / config.requests_per_second
    for batch in _batched(unique_ids, config.batch_size):
        for match in fetch_batch(config, batch, session=session):
            yield match
        time.sleep(delay)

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
for tens of thousands of papers. OpenAlex does not require an API key to
call this endpoint, and `mailto` opts into their "polite pool" -- but
unauthenticated (no `api_key`) traffic is still metered: responses carry
`X-RateLimit-*` credit-budget headers, and this was observed in practice to
run out well before the ~100k-requests/day figure the docs quote for
authenticated accounts (roughly 1000 credits per ~6 hour window during
development, at what looked like 10 credits per batched `filter=doi:A|B|C`
request). `fetch_all` treats hitting that budget as expected, not fatal: it
stops early and returns whatever it enriched rather than raising, because
`extract_and_load_openalex` sweeps every still-unenriched paper on every
run (see db.get_arxiv_ids_missing_openalex) -- a paper that misses this
run's quota is simply picked up by a later one. See README "Limitações
conhecidas" for how this shaped the actual historical backfill.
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


class OpenAlexRateLimitExceeded(RuntimeError):
    """The per-window credit budget is exhausted (HTTP 429).

    Deliberately not retried within fetch_batch: this isn't a transient
    fault (confirmed by hand -- immediate retries just get 429 again), and
    the reset window observed in practice (~6 hours, via the
    X-RateLimit-Reset header) is far longer than anything worth blocking a
    DAG task on. Callers should stop and let a later run pick up where this
    one left off.
    """

    def __init__(self, retry_after_seconds: float | None):
        self.retry_after_seconds = retry_after_seconds
        super().__init__(f"OpenAlex rate limit exceeded (retry_after={retry_after_seconds})")


def fetch_batch(
    config: OpenAlexConfig,
    arxiv_ids: list[str],
    session: requests.Session | None = None,
    max_attempts: int = 3,
) -> list[OpenAlexMatch]:
    """Look up a batch (<= config.batch_size) of arXiv IDs in one request.

    Raises OpenAlexRateLimitExceeded (not retried) on HTTP 429; retries
    everything else (network errors, 5xx) up to max_attempts with backoff.
    """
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
            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After")
                raise OpenAlexRateLimitExceeded(float(retry_after) if retry_after else None)
            response.raise_for_status()
            body = response.json()
            break
        except OpenAlexRateLimitExceeded:
            raise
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
    """Enrich every arXiv ID in `arxiv_ids`, batching requests and rate-limiting.

    Stops early (without raising) if the per-window credit budget runs out
    partway through -- see OpenAlexRateLimitExceeded. Whatever was already
    enriched is still yielded; the rest is simply left for a later run.
    """
    unique_ids = list(dict.fromkeys(arxiv_ids))
    delay = 1 / config.requests_per_second
    for batch in _batched(unique_ids, config.batch_size):
        try:
            matches = fetch_batch(config, batch, session=session)
        except OpenAlexRateLimitExceeded as exc:
            logger.warning(
                "OpenAlex rate limit budget exhausted (retry_after=%s) -- stopping this run's "
                "enrichment early. Remaining papers stay unenriched and will be picked up by "
                "a later run's get_arxiv_ids_missing_openalex sweep.",
                exc.retry_after_seconds,
            )
            return
        for match in matches:
            yield match
        time.sleep(delay)

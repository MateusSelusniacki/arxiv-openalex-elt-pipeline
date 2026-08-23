import pytest

from elt.config import OpenAlexConfig
from elt.openalex_client import (
    OpenAlexRateLimitExceeded,
    _doi_to_arxiv_id,
    arxiv_id_to_doi,
    fetch_all,
    fetch_batch,
)
from tests.conftest import FakeResponse, FakeSession


def test_arxiv_id_to_doi_roundtrip():
    doi = arxiv_id_to_doi("2301.00001")
    assert doi == "10.48550/arxiv.2301.00001"
    assert _doi_to_arxiv_id(doi) == "2301.00001"


def test_doi_to_arxiv_id_handles_full_url_and_case():
    assert _doi_to_arxiv_id("https://doi.org/10.48550/arXiv.1910.10683") == "1910.10683"


def test_doi_to_arxiv_id_returns_none_for_unrelated_doi():
    assert _doi_to_arxiv_id("10.1145/3442188.3445922") is None


def _work(doi: str, cited_by_count: int, openalex_id: str = "https://openalex.org/W1") -> dict:
    return {
        "id": openalex_id,
        "ids": {"doi": doi},
        "cited_by_count": cited_by_count,
    }


def test_fetch_batch_matches_results_back_to_arxiv_ids():
    body = {
        "results": [
            _work("https://doi.org/10.48550/arxiv.2301.00001", cited_by_count=5),
            _work("https://doi.org/10.48550/arxiv.1910.10683", cited_by_count=100),
        ]
    }
    session = FakeSession([FakeResponse(json_body=body)])
    config = OpenAlexConfig(mailto="me@example.com", batch_size=50, requests_per_second=100)

    matches = fetch_batch(config, ["2301.00001", "1910.10683"], session=session)

    by_id = {m.arxiv_id: m for m in matches}
    assert set(by_id) == {"2301.00001", "1910.10683"}
    assert by_id["1910.10683"].payload["cited_by_count"] == 100

    call = session.calls[0]
    assert "doi:" in call["params"]["filter"]
    assert "10.48550/arxiv.2301.00001" in call["params"]["filter"]
    assert call["params"]["mailto"] == "me@example.com"


def test_fetch_batch_keeps_highest_citation_count_on_duplicate_doi():
    body = {
        "results": [
            _work("https://doi.org/10.48550/arxiv.1910.10683", cited_by_count=10, openalex_id="W-old"),
            _work("https://doi.org/10.48550/arxiv.1910.10683", cited_by_count=999, openalex_id="W-new"),
        ]
    }
    session = FakeSession([FakeResponse(json_body=body)])
    config = OpenAlexConfig(batch_size=50, requests_per_second=100)

    matches = fetch_batch(config, ["1910.10683"], session=session)

    assert len(matches) == 1
    assert matches[0].openalex_id == "W-new"


def test_fetch_batch_ignores_results_not_matching_the_expected_doi_scheme():
    body = {"results": [_work("https://doi.org/10.1145/not-arxiv", cited_by_count=1)]}
    session = FakeSession([FakeResponse(json_body=body)])
    config = OpenAlexConfig(batch_size=50, requests_per_second=100)

    matches = fetch_batch(config, ["2301.00001"], session=session)

    assert matches == []


def test_fetch_batch_raises_rate_limit_without_retrying(monkeypatch):
    calls = {"count": 0}
    monkeypatch.setattr("elt.openalex_client.time.sleep", lambda s: calls.__setitem__("count", calls["count"] + 1))

    session = FakeSession([FakeResponse(status_code=429, headers={"Retry-After": "30"})])
    config = OpenAlexConfig(batch_size=50, requests_per_second=100)

    with pytest.raises(OpenAlexRateLimitExceeded) as exc_info:
        fetch_batch(config, ["2301.00001"], session=session)

    assert exc_info.value.retry_after_seconds == 30.0
    assert len(session.calls) == 1  # no internal retry on a 429
    assert calls["count"] == 0  # no backoff sleep either -- caller decides what to do


def test_fetch_batch_rate_limit_without_retry_after_header():
    session = FakeSession([FakeResponse(status_code=429)])
    config = OpenAlexConfig(batch_size=50, requests_per_second=100)

    with pytest.raises(OpenAlexRateLimitExceeded) as exc_info:
        fetch_batch(config, ["2301.00001"], session=session)

    assert exc_info.value.retry_after_seconds is None


def test_fetch_all_stops_early_on_rate_limit_but_keeps_prior_matches(monkeypatch):
    monkeypatch.setattr("elt.openalex_client.time.sleep", lambda s: None)

    body_ok = {"results": [_work("https://doi.org/10.48550/arxiv.a", cited_by_count=1)]}
    session = FakeSession([FakeResponse(json_body=body_ok), FakeResponse(status_code=429)])
    config = OpenAlexConfig(batch_size=1, requests_per_second=10)

    matches = list(fetch_all(config, ["a", "b"], session=session))

    assert [m.arxiv_id for m in matches] == ["a"]
    assert len(session.calls) == 2  # tried "a" (succeeded), then "b" (rate limited, stopped)


def test_fetch_all_batches_and_dedupes_input_ids(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr("elt.openalex_client.time.sleep", lambda s: sleeps.append(s))

    body1 = {"results": [_work("https://doi.org/10.48550/arxiv.a", cited_by_count=1)]}
    body2 = {"results": [_work("https://doi.org/10.48550/arxiv.b", cited_by_count=1)]}
    session = FakeSession([FakeResponse(json_body=body1), FakeResponse(json_body=body2)])
    config = OpenAlexConfig(batch_size=1, requests_per_second=10)

    # "a" repeated should still only be requested once (dict.fromkeys dedup).
    matches = list(fetch_all(config, ["a", "a", "b"], session=session))

    assert {m.arxiv_id for m in matches} == {"a", "b"}
    assert len(session.calls) == 2
    assert sleeps == [0.1, 0.1]

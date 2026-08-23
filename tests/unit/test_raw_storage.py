from datetime import date

from elt.arxiv_client import ArxivPaper
from elt.openalex_client import OpenAlexMatch
from elt.raw_storage import land_arxiv_papers, land_openalex_matches, read_jsonl


def _paper(arxiv_id: str) -> ArxivPaper:
    return ArxivPaper(
        arxiv_id=arxiv_id,
        title="T",
        abstract="A",
        submitted_date=date(2026, 1, 1),
        updated_date=date(2026, 1, 1),
        primary_category="cs.CL",
        categories=["cs.CL"],
        authors=["Someone"],
        doi=None,
        journal_ref=None,
        abs_url=None,
        pdf_url=None,
    )


def test_land_arxiv_papers_writes_one_json_object_per_line(tmp_path):
    papers = [_paper("2601.00001"), _paper("2601.00002")]

    path = land_arxiv_papers(str(tmp_path), date(2026, 8, 23), papers)

    assert path.parent == tmp_path / "arxiv" / "dt=2026-08-23"
    records = read_jsonl(path)
    assert [r["arxiv_id"] for r in records] == ["2601.00001", "2601.00002"]


def test_land_openalex_matches_writes_arxiv_id_and_payload(tmp_path):
    matches = [OpenAlexMatch(arxiv_id="2601.00001", openalex_id="W1", payload={"cited_by_count": 3})]

    path = land_openalex_matches(str(tmp_path), date(2026, 8, 23), matches)

    records = read_jsonl(path)
    assert records == [{"arxiv_id": "2601.00001", "openalex_id": "W1", "payload": {"cited_by_count": 3}}]


def test_multiple_landings_same_day_do_not_collide(tmp_path):
    path1 = land_arxiv_papers(str(tmp_path), date(2026, 8, 23), [_paper("a")])
    path2 = land_arxiv_papers(str(tmp_path), date(2026, 8, 23), [_paper("b")])

    assert path1 != path2
    assert path1.exists() and path2.exists()

from datetime import date

from elt.arxiv_client import fetch_papers, month_windows, parse_feed
from elt.config import ArxivConfig
from tests.conftest import FakeResponse, FakeSession

SAMPLE_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"
      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"
      xmlns:arxiv="http://arxiv.org/schemas/atom">
  <opensearch:totalResults>2</opensearch:totalResults>
  <opensearch:startIndex>0</opensearch:startIndex>
  <opensearch:itemsPerPage>2</opensearch:itemsPerPage>
  <entry>
    <id>http://arxiv.org/abs/2301.00001v2</id>
    <published>2023-01-01T18:00:00Z</published>
    <updated>2023-01-03T12:00:00Z</updated>
    <title>  A Great Paper
About Things  </title>
    <summary>This is the abstract.
It spans two lines.</summary>
    <author><name>Alice Example</name></author>
    <author><name>Bob Example</name></author>
    <arxiv:primary_category term="cs.CL"/>
    <category term="cs.CL"/>
    <category term="cs.AI"/>
    <arxiv:doi>10.1234/something</arxiv:doi>
    <link rel="alternate" href="http://arxiv.org/abs/2301.00001v2"/>
    <link title="pdf" href="http://arxiv.org/pdf/2301.00001v2"/>
  </entry>
  <entry>
    <id>http://arxiv.org/abs/1910.10683v3</id>
    <published>2019-10-23T17:00:00Z</published>
    <updated>2020-07-28T15:00:00Z</updated>
    <title>Another Paper</title>
    <summary>Another abstract.</summary>
    <author><name>Carol Example</name></author>
    <arxiv:primary_category term="cs.LG"/>
    <category term="cs.LG"/>
    <link rel="alternate" href="http://arxiv.org/abs/1910.10683v3"/>
  </entry>
</feed>
"""


def test_month_windows_splits_by_calendar_month():
    windows = list(month_windows(date(2026, 1, 15), date(2026, 3, 10)))
    assert windows == [
        (date(2026, 1, 15), date(2026, 1, 31)),
        (date(2026, 2, 1), date(2026, 2, 28)),
        (date(2026, 3, 1), date(2026, 3, 10)),
    ]


def test_month_windows_single_day():
    assert list(month_windows(date(2026, 5, 5), date(2026, 5, 5))) == [
        (date(2026, 5, 5), date(2026, 5, 5))
    ]


def test_month_windows_empty_when_start_after_end():
    assert list(month_windows(date(2026, 5, 5), date(2026, 5, 1))) == []


def test_parse_feed_extracts_expected_fields():
    total, papers = parse_feed(SAMPLE_FEED)
    assert total == 2
    assert len(papers) == 2

    first = papers[0]
    assert first.arxiv_id == "2301.00001"  # version suffix stripped
    assert first.title == "A Great Paper About Things"
    assert first.abstract == "This is the abstract. It spans two lines."
    assert first.submitted_date == date(2023, 1, 1)
    assert first.updated_date == date(2023, 1, 3)
    assert first.primary_category == "cs.CL"
    assert first.categories == ["cs.CL", "cs.AI"]
    assert first.authors == ["Alice Example", "Bob Example"]
    assert first.doi == "10.1234/something"
    assert first.pdf_url == "http://arxiv.org/pdf/2301.00001v2"

    second = papers[1]
    assert second.arxiv_id == "1910.10683"
    assert second.doi is None
    assert second.pdf_url is None


def _single_entry_feed(total: int, arxiv_id: str) -> str:
    return f"""<?xml version="1.0"?>
    <feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"
          xmlns:arxiv="http://arxiv.org/schemas/atom">
      <opensearch:totalResults>{total}</opensearch:totalResults>
      <entry>
        <id>http://arxiv.org/abs/{arxiv_id}v1</id>
        <published>2026-01-01T00:00:00Z</published>
        <updated>2026-01-01T00:00:00Z</updated>
        <title>Title {arxiv_id}</title>
        <summary>Abstract {arxiv_id}</summary>
        <author><name>Someone</name></author>
        <arxiv:primary_category term="cs.CL"/>
        <category term="cs.CL"/>
        <link rel="alternate" href="http://arxiv.org/abs/{arxiv_id}v1"/>
      </entry>
    </feed>"""


def test_fetch_papers_paginates_within_a_window_and_sleeps_between_calls(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr("elt.arxiv_client.time.sleep", lambda s: sleeps.append(s))

    page1 = _single_entry_feed(total=2, arxiv_id="2601.00001")
    page2 = _single_entry_feed(total=2, arxiv_id="2601.00002")
    session = FakeSession([FakeResponse(text=page1), FakeResponse(text=page2)])
    config = ArxivConfig(page_size=1, request_delay_seconds=0)

    papers = list(fetch_papers(config, date(2026, 1, 1), date(2026, 1, 31), session=session))

    assert [p.arxiv_id for p in papers] == ["2601.00001", "2601.00002"]
    assert len(session.calls) == 2
    assert session.calls[0]["params"]["start"] == 0
    assert session.calls[0]["params"]["max_results"] == 1
    assert session.calls[1]["params"]["start"] == 1
    assert sleeps == [0, 0]

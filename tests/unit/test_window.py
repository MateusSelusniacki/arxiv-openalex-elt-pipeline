from datetime import date

from elt.window import resolve_window


def test_no_watermark_uses_lookback_months():
    start, end = resolve_window(None, lookback_months=6, today=date(2026, 8, 23))
    assert start == date(2026, 2, 23)
    assert end == date(2026, 8, 23)


def test_no_watermark_clamps_day_to_shorter_month():
    # Aug 31 minus 6 months lands in February, which has no 31st.
    start, end = resolve_window(None, lookback_months=6, today=date(2026, 8, 31))
    assert start == date(2026, 2, 28)
    assert end == date(2026, 8, 31)


def test_watermark_resumes_the_day_after():
    start, end = resolve_window("2026-08-20", lookback_months=6, today=date(2026, 8, 23))
    assert start == date(2026, 8, 21)
    assert end == date(2026, 8, 23)


def test_watermark_already_caught_up_today_yields_empty_but_valid_window():
    start, end = resolve_window("2026-08-23", lookback_months=6, today=date(2026, 8, 23))
    assert start == date(2026, 8, 23)
    assert end == date(2026, 8, 23)


def test_watermark_in_the_future_is_clamped_to_today():
    start, end = resolve_window("2026-09-01", lookback_months=6, today=date(2026, 8, 23))
    assert start == date(2026, 8, 23)
    assert end == date(2026, 8, 23)

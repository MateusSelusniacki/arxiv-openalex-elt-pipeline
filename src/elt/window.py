"""Resolves which [start_date, end_date] window the arXiv extraction should
cover on a given run: the stored watermark (if any) extended forward to
today, or a fixed lookback window on the very first run.

Pure function, no I/O -- the caller is responsible for reading the watermark
from `raw.etl_watermark` and passing it in.
"""

from __future__ import annotations

import calendar
from datetime import date, timedelta


def _subtract_months(d: date, months: int) -> date:
    month_index = d.month - 1 - months
    year = d.year + month_index // 12
    month = month_index % 12 + 1
    day = min(d.day, calendar.monthrange(year, month)[1])
    return date(year, month, day)


def resolve_window(
    last_watermark: str | None,
    lookback_months: int,
    today: date,
) -> tuple[date, date]:
    """
    * No watermark yet -> [today - lookback_months, today] (initial backfill).
    * Watermark present -> [watermark + 1 day, today] (incremental catch-up).
      If that range is empty (already caught up today), start == end == today
      so the run still executes and simply finds zero new papers.
    """
    if last_watermark is None:
        start_date = _subtract_months(today, lookback_months)
    else:
        start_date = date.fromisoformat(last_watermark) + timedelta(days=1)
        if start_date > today:
            start_date = today
    return start_date, today

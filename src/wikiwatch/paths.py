"""Which raw files a date range needs (pure Python, so it is tested without Spark).

Listing exact paths instead of globbing the whole bucket means a one-day test reads 24 files, not
2,209, and a missing file fails loudly instead of silently shrinking the data.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import List


def _d(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def pageview_paths(raw: str, start: str, end: str) -> List[str]:
    """Hourly files covering every hour of [start, end] (UTC days, inclusive).

    A file is named after the END of its hour, so the hour starting at H is in the file stamped H+1:
    day D needs D 01..23 and D+1 00.
    """
    raw = raw.rstrip("/")
    out = []
    h = datetime.combine(_d(start), datetime.min.time())
    last = datetime.combine(_d(end), datetime.min.time()) + timedelta(hours=23)
    while h <= last:
        f = h + timedelta(hours=1)
        out.append(f"{raw}/pageviews/{f:%Y}/{f:%Y-%m}/pageviews-{f:%Y%m%d}-{f:%H}0000.gz")
        h += timedelta(hours=1)
    return out


def history_paths(raw: str, start: str, end: str) -> List[str]:
    """One glob per month touched by [start, end]; the snapshot folder is whatever was downloaded."""
    raw = raw.rstrip("/")
    d, last, out = _d(start).replace(day=1), _d(end), []
    while d <= last:
        out.append(f"{raw}/mediawiki_history/*/enwiki/*.enwiki.{d:%Y-%m}.tsv.bz2")
        d = (d + timedelta(days=32)).replace(day=1)
    return out

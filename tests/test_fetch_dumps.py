"""Hand-checked tests for the dump downloader (no network)."""
import bz2
import gzip
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
import fetch_dumps as fd  # noqa: E402

# Copied from the real index pages on 2026-11-30 (trimmed).
PAGEVIEWS_INDEX = """
<a href="../">../</a>
<a href="pageviews-20261001-000000.gz">pageviews-20261001-000000.gz</a>                       12-Nov-2026 16:48            36784758
<a href="pageviews-20261001-010000.gz">pageviews-20261001-010000.gz</a>                       12-Nov-2026 16:54            36287871
<a href="pageviews-20261015-120000.gz">pageviews-20261015-120000.gz</a>                       12-Nov-2026 23:10            49798699
<a href="projectviews-20261001-000000">projectviews-20261001-000000</a>                       12-Nov-2026 16:48               61202
"""
HISTORY_INDEX = """
<a href="2026-10.enwiki.2026-09.tsv.bz2">2026-10.enwiki.2026-09.tsv.bz2</a>                     03-Nov-2026 10:01           557770750
<a href="2026-10.enwiki.2026-10.tsv.bz2">2026-10.enwiki.2026-10.tsv.bz2</a>                     03-Nov-2026 10:02           573546947
"""


def test_parse_listing_reads_name_and_exact_bytes_and_skips_parent_link():
    got = fd.parse_listing(PAGEVIEWS_INDEX)
    assert got["pageviews-20261001-000000.gz"] == 36784758
    assert got["projectviews-20261001-000000"] == 61202
    assert "../" not in got
    assert len(got) == 4


def test_pageview_items_keep_only_hourly_pageview_files_of_the_day():
    listing = fd.parse_listing(PAGEVIEWS_INDEX)
    month = fd.pageview_items(listing, "2026", "10")
    assert [i.rel.split("/")[-1] for i in month] == [
        "pageviews-20261001-000000.gz", "pageviews-20261001-010000.gz", "pageviews-20261015-120000.gz"]
    day = fd.pageview_items(listing, "2026", "10", day="20261015")
    assert len(day) == 1
    assert day[0].url == "https://dumps.wikimedia.org/other/pageviews/2026/2026-10/pageviews-20261015-120000.gz"
    assert day[0].size == 49798699


def test_history_items_and_missing_month_is_an_error():
    listing = fd.parse_listing(HISTORY_INDEX)
    (item,) = fd.history_items(listing, ["2026-10"])
    assert item.rel == "mediawiki_history/2026-10/enwiki/2026-10.enwiki.2026-10.tsv.bz2"
    assert item.size == 573546947
    with pytest.raises(SystemExit):
        fd.history_items(listing, ["2026-07"])


def test_backoff_has_jitter_floor_and_cap():
    for attempt in range(12):
        d = fd.backoff(attempt, base=5, cap=300)
        full = min(300, 5 * 2 ** attempt)
        assert full / 2 <= d <= full
    assert fd.backoff(20) <= 300


def test_verify_accepts_good_and_rejects_truncated_archives(tmp_path):
    good_gz, good_bz = tmp_path / "a.gz", tmp_path / "b.bz2"
    good_gz.write_bytes(gzip.compress(b"en Main_Page 5 0\n" * 1000))
    good_bz.write_bytes(bz2.compress(b"enwiki\trevision\n" * 1000))
    assert fd.verify(good_gz) and fd.verify(good_bz)
    bad = tmp_path / "c.gz"
    bad.write_bytes(good_gz.read_bytes()[:-20])
    assert not fd.verify(bad)


def test_user_agent_names_project_and_contact_url():
    assert fd.USER_AGENT.startswith("VandalReach/0.1 (https://github.com/jennylee0218/vandalreach")
    assert fd.MAX_WORKERS == 3


def test_next_hour_file_crosses_day_month_and_year_boundaries():
    assert fd.next_hour_file("20261015") == ("2026", "10", "pageviews-20261016-000000.gz")
    assert fd.next_hour_file("20261031") == ("2026", "11", "pageviews-20261101-000000.gz")
    assert fd.next_hour_file("20261231") == ("2027", "01", "pageviews-20270101-000000.gz")

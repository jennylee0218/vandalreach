import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from wikiwatch.paths import history_paths, pageview_paths  # noqa: E402


def test_one_day_needs_its_hours_01_to_23_plus_next_midnight_file():
    p = pageview_paths("gs://b/raw/", "2026-10-15", "2026-10-15")
    assert len(p) == 24
    assert p[0] == "gs://b/raw/pageviews/2026/2026-10/pageviews-20261015-010000.gz"     # 00:00-00:59
    assert p[-1] == "gs://b/raw/pageviews/2026/2026-10/pageviews-20261016-000000.gz"    # 23:00-23:59


def test_three_months_is_2208_files_ending_in_november():
    p = pageview_paths("/r", "2026-08-01", "2026-10-31")
    assert len(p) == (31 + 30 + 31) * 24 == 2208
    assert len(set(p)) == 2208
    assert p[-1] == "/r/pageviews/2026/2026-11/pageviews-20261101-000000.gz"
    assert "/r/pageviews/2026/2026-08/pageviews-20260801-000000.gz" not in p            # that is Jul 31 23:00


def test_history_paths_one_per_month():
    assert history_paths("/r", "2026-08-01", "2026-10-31") == [
        "/r/mediawiki_history/*/enwiki/*.enwiki.2026-08.tsv.bz2",
        "/r/mediawiki_history/*/enwiki/*.enwiki.2026-09.tsv.bz2",
        "/r/mediawiki_history/*/enwiki/*.enwiki.2026-10.tsv.bz2",
    ]
    assert history_paths("/r", "2026-10-15", "2026-10-15") == ["/r/mediawiki_history/*/enwiki/*.enwiki.2026-10.tsv.bz2"]

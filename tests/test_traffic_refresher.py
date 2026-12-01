import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
import traffic_refresher as tr  # noqa: E402


def test_file_url_names_the_end_of_the_hour():
    assert tr.file_url(datetime(2026, 10, 15, 0)).endswith("/2026/2026-10/pageviews-20261015-010000.gz")
    assert tr.file_url(datetime(2026, 10, 31, 23)).endswith("/2026/2026-11/pageviews-20261101-000000.gz")


def test_english_totals_adds_desktop_and_mobile_and_skips_other_projects():
    lines = [b"en Kinshasa 3 0\n", b"en.m Kinshasa 5 0\n", b"de Berlin 9 0\n", b"en.voy Paris 4 0\n",
             b"en broken\n", b"en.m Chicago x 0\n", b"en Chicago 2 0\n"]
    assert dict(tr.english_totals(lines)) == {"Kinshasa": 8, "Chicago": 2}


def test_write_hour_is_atomic_keeps_newest_and_updates_pointer(tmp_path):
    for h in range(4):
        tr.write_hour(tmp_path, datetime(2026, 12, 1, h), {"A": h, "B": 1}, keep=2)
    assert sorted(p.name for p in tmp_path.glob("*.tsv")) == ["20261201-02.tsv", "20261201-03.tsv"]
    assert not list(tmp_path.glob(".*.tmp"))
    latest = json.loads((tmp_path / "latest.json").read_text())
    assert latest["hour_start"] == "2026-12-01 03:00:00" and latest["titles"] == 2
    assert (tmp_path / "20261201-03.tsv").read_text() == "title\tviews\nA\t3\nB\t1\n"


def test_newest_available_skips_unpublished_hours_and_stops_at_what_we_have(monkeypatch):
    published = {datetime(2026, 12, 1, 7): {"A": 1}}
    monkeypatch.setattr(tr, "fetch", lambda h: published.get(h))
    h, totals = tr.newest_available(datetime(2026, 12, 1, 10, 20), have=None)
    assert h == datetime(2026, 12, 1, 7) and totals == {"A": 1}          # 09:00 and 08:00 not out yet
    assert tr.newest_available(datetime(2026, 12, 1, 10, 20), have="2026-12-01 08:00:00") == (None, None)

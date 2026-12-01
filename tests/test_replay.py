import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
import replay as rp  # noqa: E402


def rc(i, dt, ts):
    return {"meta": {"id": f"m{i}", "dt": dt, "stream": "mediawiki.recentchange"}, "timestamp": ts, "revision": {"new": i}}


def test_shift_moves_every_time_field_and_keeps_format():
    delta = timedelta(days=3, seconds=30)
    r = rp.shift("recentchange", rc(1, "2026-11-28T14:00:00.250Z", 1795960800), delta)
    assert r["meta"]["dt"] == "2026-12-01T14:00:30.250Z" and r["timestamp"] == 1795960800 + 3 * 86400 + 30
    assert r["meta"]["id"] == "replay-m1" and r["revision"]["new"] == 1          # real revision id kept
    t = {"meta": {"id": "t", "dt": "2026-11-28T14:05:00Z", "stream": "x"}, "rev_timestamp": "2026-11-28T14:00:00Z"}
    s = rp.shift("revert_tags", t, delta)
    assert s["rev_timestamp"] == "2026-12-01T14:00:30Z" and s["meta"]["dt"] == "2026-12-01T14:05:30Z"


def test_merged_orders_streams_by_event_time_within_window(tmp_path):
    (tmp_path / "recentchange").mkdir()
    (tmp_path / "revert_tags").mkdir()
    (tmp_path / "recentchange" / "a.jsonl").write_text(
        "\n".join(json.dumps(rc(i, f"2026-11-28T14:0{i}:00Z", 0)) for i in (1, 3, 9)) + "\n")
    (tmp_path / "revert_tags" / "b.jsonl").write_text(json.dumps(
        {"meta": {"id": "t2", "dt": "2026-11-28T14:02:00Z", "stream": "x"}, "rev_timestamp": "2026-11-28T14:01:00Z"}) + "\n")
    start = datetime(2026, 11, 28, 14, 0, tzinfo=timezone.utc)
    got = [(s, r["meta"]["id"]) for t, s, r in rp.merged(tmp_path, start, start + timedelta(minutes=5))]
    assert got == [("recentchange", "m1"), ("revert_tags", "t2"), ("recentchange", "m3")]   # 14:09 is outside

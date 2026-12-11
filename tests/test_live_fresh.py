import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
import live_fresh as lf  # noqa: E402

NOW = 1796400000.0                        # 2026-12-04 16:00 UTC


def write_state(landing: Path, parts):
    landing.mkdir(parents=True, exist_ok=True)
    (landing / "_state.json").write_text(json.dumps({"last_event_id": json.dumps(parts)}))


# the shape the collector saves: offsets for one datacenter, millisecond timestamps for the other
STALE = [{"topic": "eqiad.mediawiki.recentchange", "partition": 0, "offset": -1},
         {"topic": "codfw.mediawiki.recentchange", "partition": 0, "timestamp": (NOW - 600) * 1000},
         {"topic": "codfw.mediawiki.revision-create", "partition": 0, "timestamp": (NOW - 8 * 3600) * 1000}]


def test_oldest_position_is_the_most_behind_topic(tmp_path):
    write_state(tmp_path, STALE)
    assert lf.oldest_position(tmp_path / "_state.json") == NOW - 8 * 3600     # not the newest (10 min)
    assert lf.oldest_position(tmp_path / "missing.json") is None


def test_stale_state_moves_landing_and_output_aside(tmp_path):
    landing, out = tmp_path / "landing", tmp_path / "stream_out"
    write_state(landing, STALE)
    (out / "checkpoints").mkdir(parents=True)
    moved = lf.set_aside(landing, out, max_lag_min=30, now=NOW)
    assert [m.name for m in moved] == ["landing_old_20261204_160000", "stream_out_old_20261204_160000"]
    assert not landing.exists() and not out.exists()
    assert (tmp_path / "landing_old_20261204_160000" / "_state.json").exists()   # moved, not deleted
    assert (tmp_path / "stream_out_old_20261204_160000" / "checkpoints").is_dir()


def test_recent_or_missing_state_is_left_alone(tmp_path):
    landing, out = tmp_path / "landing", tmp_path / "stream_out"
    assert lf.set_aside(landing, out, max_lag_min=30, now=NOW) == []          # first run: no state yet
    write_state(landing, [{"topic": "codfw.mediawiki.recentchange", "partition": 0, "timestamp": (NOW - 60) * 1000}])
    assert lf.set_aside(landing, out, max_lag_min=30, now=NOW) == [] and landing.exists()


def test_offsets_only_fall_back_to_the_file_time(tmp_path):
    landing = tmp_path / "landing"
    write_state(landing, [{"topic": "eqiad.mediawiki.recentchange", "partition": 0, "offset": 42}])
    mtime = (landing / "_state.json").stat().st_mtime
    assert lf.oldest_position(landing / "_state.json") == mtime

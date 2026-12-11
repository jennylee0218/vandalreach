#!/usr/bin/env python3
"""Set aside stale live state, so `make live` starts from now.

The collector saves one resume position for its three streams: the Last-Event-ID, which holds a
timestamp per topic. After a break, EventStreams replays each topic from its own timestamp, and those
can be hours apart (one saved state held Dec 3 19:26, Dec 4 07:09 and Dec 4 15:03). The topics then
replay days of backlog out of step, a recentchange edit and its revision-create event arrive hours
apart, and the stream job's +-5 minute join matches nothing: the review queue stays empty.

For a live demo, start from now instead. If the oldest saved position is more than --max-lag-min
behind, move the landing folder and the stream job's output (with its checkpoints) to *_old_<time>.
Nothing is deleted.

  python3 ingest/live_fresh.py --landing data/landing --out data/stream_out --max-lag-min 30

Standard library only.
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional


def oldest_position(state_file: Path) -> Optional[float]:
    """Unix time of the oldest topic position in the collector's saved state; None if there is no state.
    Topics saved as an offset have no time: the file's own modification time stands in if none has one."""
    if not state_file.exists():
        return None
    try:
        parts = json.loads(json.loads(state_file.read_text())["last_event_id"])
        times = [p["timestamp"] / 1000 for p in parts if isinstance(p, dict) and p.get("timestamp")]
    except (ValueError, KeyError, TypeError):
        times = []
    return min(times) if times else state_file.stat().st_mtime


def set_aside(landing: Path, out: Path, max_lag_min: float, now: Optional[float] = None) -> list:
    """Move landing and out aside if the saved position is stale. Returns the new paths (empty if not)."""
    now = time.time() if now is None else now
    pos = oldest_position(landing / "_state.json")
    if pos is None or now - pos <= max_lag_min * 60:
        return []
    tag = "old_" + datetime.fromtimestamp(now, timezone.utc).strftime("%Y%m%d_%H%M%S")
    moved = []
    for d in (landing, out):
        if d.exists():
            dest = d.with_name(f"{d.name}_{tag}")
            d.rename(dest)
            moved.append(dest)
    return moved


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--landing", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--max-lag-min", type=float, default=30)
    a = ap.parse_args(argv)
    pos = oldest_position(a.landing / "_state.json")
    moved = set_aside(a.landing, a.out, a.max_lag_min)
    if moved:
        age_h = (time.time() - pos) / 3600
        print(f"live state is stale (oldest stream position {age_h:.1f} h ago): moved to "
              + ", ".join(str(m) for m in moved) + "; starting from now")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

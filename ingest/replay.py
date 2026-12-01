#!/usr/bin/env python3
"""Replay recorded EventStreams files into a landing folder, as if they were arriving now.

The fallback for a live demo when Wikimedia's stream is down: the stream job, Atlas and the dashboard
can't tell the difference. Timestamps are shifted so the first replayed event happens "now" and the
spacing between events is kept (or compressed by --speed). Revision ids stay real, so diff links and
Lift Wing scores still work.

  python3 ingest/replay.py --archive data/archive --landing data/landing --start 2026-11-28T14:00:00Z --minutes 30
  python3 ingest/replay.py ... --speed 10        # 10x faster

The archive layout is the collector's: <archive>/<stream>/*.jsonl[.gz]. Standard library only.
"""
from __future__ import annotations

import argparse
import gzip
import heapq
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Iterator, Tuple

STREAMS = ("recentchange", "revision_create", "revert_tags")


def parse_ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def fmt(t: datetime, like: str) -> str:
    """Format t the way the original string was written (with or without milliseconds)."""
    t = t.astimezone(timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z" if "." in like else t.strftime("%Y-%m-%dT%H:%M:%SZ")


def event_time(stream: str, r: dict) -> datetime:
    return parse_ts(r["meta"]["dt"])


def shift(stream: str, r: dict, delta: timedelta) -> dict:
    """Move every time field of a record by delta (the fields the stream job reads)."""
    r = json.loads(json.dumps(r))
    r["meta"]["dt"] = fmt(parse_ts(r["meta"]["dt"]) + delta, r["meta"]["dt"])
    if stream == "recentchange" and r.get("timestamp") is not None:
        r["timestamp"] = int(r["timestamp"] + delta.total_seconds())
    if r.get("rev_timestamp"):
        r["rev_timestamp"] = fmt(parse_ts(r["rev_timestamp"]) + delta, r["rev_timestamp"])
    r["meta"]["id"] = f"replay-{r['meta']['id']}"        # never collide with a real event id
    return r


def records(archive: Path, stream: str) -> Iterator[Tuple[datetime, str, dict]]:
    for f in sorted((archive / stream).glob("*.jsonl*")):
        opener = gzip.open if f.suffix == ".gz" else open
        with opener(f, "rt", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    r = json.loads(line)
                    yield event_time(stream, r), stream, r


def merged(archive: Path, start: datetime, end: datetime) -> Iterator[Tuple[datetime, str, dict]]:
    """All three streams in event-time order, within [start, end). Files are roughly time-ordered;
    a small heap repairs local disorder across streams."""
    its = [((t, s, r) for t, s, r in records(archive, s) if start <= t < end) for s in STREAMS]
    yield from heapq.merge(*its, key=lambda x: x[0])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--archive", type=Path, required=True)
    ap.add_argument("--landing", type=Path, required=True)
    ap.add_argument("--start", required=True, help="UTC time to replay from, e.g. 2026-11-28T14:00:00Z")
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--speed", type=float, default=1.0)
    ap.add_argument("--rotate", type=float, default=15, help="seconds of (replay) wall time per output file")
    a = ap.parse_args(argv)
    start = parse_ts(a.start)
    end = start + timedelta(minutes=a.minutes)
    wall0, delta = time.time(), datetime.now(timezone.utc) - start
    buf: Dict[str, list] = {s: [] for s in STREAMS}
    last_flush, n = time.time(), 0

    def flush():
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        for s, rows in buf.items():
            if rows:
                d = a.landing / s
                d.mkdir(parents=True, exist_ok=True)
                tmp, final = d / f".replay-{stamp}.jsonl.tmp", d / f"replay-{stamp}.jsonl"
                tmp.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows))
                tmp.replace(final)
                rows.clear()

    for t, s, r in merged(a.archive, start, end):
        due = wall0 + (t - start).total_seconds() / a.speed
        while time.time() < due:
            if time.time() - last_flush >= a.rotate:
                flush(); last_flush = time.time()
            time.sleep(min(0.5, max(0.0, due - time.time())))
        # with --speed, event times are compressed too, so "now" stays consistent
        buf[s].append(shift(s, r, delta - (t - start) * (1 - 1 / a.speed)))
        n += 1
    flush()
    print(json.dumps({"replayed": n, "from": a.start, "minutes": a.minutes, "speed": a.speed}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

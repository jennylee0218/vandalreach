#!/usr/bin/env python3
"""Collect English Wikipedia's live edit and revert events from Wikimedia EventStreams.

One SSE connection carries three public streams (no key needed):
  recentchange                    every edit, with old/new page length, bot flag, user, comment
  mediawiki.revision-create       every new revision, with the editor's edit count and account age
  mediawiki.revision-tags-change  tags added later; `mw-reverted` marks an edit as reverted

Events are filtered to enwiki, slimmed, and written as JSON-lines files that appear atomically
(write `.tmp`, then rename), so Spark Structured Streaming's file source never reads half a file:

  <out>/<stream>/<YYYYMMDD-HHMMSS>-<n>.jsonl[.gz]

Resilience: on disconnect it reconnects with exponential backoff + jitter and resumes from the last
SSE id (Last-Event-ID). The id is saved only after the file holding those events is closed, so a crash
can repeat a few events but never skips any; Spark drops repeats by `meta.id`. On the very first start,
`--since` replays history (EventStreams keeps about a week).

Standard library only.
  python3 stream_collector.py --out data/landing --rotate 30             # live demo, small files
  python3 stream_collector.py --out /var/ww/stream --rotate 600 --gzip --since 2026-11-24T00:00:00Z
"""
from __future__ import annotations

import argparse
import gzip
import http.client
import json
import random
import signal
import sys
import time
import urllib.error
import urllib.request
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

USER_AGENT = (
    "VandalReach/0.1 (https://github.com/jennylee0218/vandalreach; student research project) "
    f"python-urllib/{sys.version_info.major}.{sys.version_info.minor}"
)
BASE = "https://stream.wikimedia.org/v2/stream/"
STREAMS = ("recentchange", "mediawiki.revision-create", "mediawiki.revision-tags-change")
# URL names differ from the `meta.stream` names inside events (checked 2026-12-01).
SHORT = {"mediawiki.recentchange": "recentchange", "mediawiki.revision-create": "revision_create",
         "mediawiki.revision-tags-change": "revert_tags"}
WIKI = "enwiki"
REVERT_TAGS = {"mw-reverted", "mw-rollback", "mw-undo", "mw-manual-revert"}


# ---------------------------------------------------------------- SSE parsing
def sse_events(lines: Iterator[bytes]) -> Iterator[tuple[str | None, str]]:
    """Yield (id, data) for each server-sent event. Comment lines (':') are heartbeats."""
    event_id, data = None, []
    for raw in lines:
        line = raw.decode("utf-8", "replace").rstrip("\r\n")
        if not line:
            if data:
                yield event_id, "\n".join(data)
            event_id, data = None, []
        elif line.startswith(":"):
            continue
        else:
            field, _, value = line.partition(":")
            value = value[1:] if value.startswith(" ") else value
            if field == "data":
                data.append(value)
            elif field == "id":
                event_id = value
    if data:
        yield event_id, "\n".join(data)


# ---------------------------------------------------------------- filter + slim
def _meta(e: dict) -> dict:
    m = e.get("meta", {})
    return {"id": m.get("id"), "dt": m.get("dt"), "stream": m.get("stream")}


def slim(e: dict) -> tuple[str, dict] | None:
    """Return (short stream name, slim record) for enwiki events we keep, else None."""
    stream = e.get("meta", {}).get("stream")
    if stream == "mediawiki.recentchange":
        if e.get("wiki") != WIKI or e.get("type") not in ("edit", "new"):
            return None
        keep = ("id", "type", "namespace", "title", "comment", "timestamp", "user", "bot",
                "minor", "patrolled", "length", "revision")
        return SHORT[stream], {"meta": _meta(e), **{k: e.get(k) for k in keep}}
    if stream == "mediawiki.revision-create":
        if e.get("database") != WIKI:
            return None
        keep = ("page_id", "page_title", "page_namespace", "page_is_redirect", "rev_id", "rev_parent_id",
                "rev_timestamp", "rev_len", "rev_minor_edit", "rev_content_changed", "rev_sha1", "comment")
        p = e.get("performer", {})
        perf = {k: p.get(k) for k in ("user_text", "user_id", "user_is_bot", "user_edit_count",
                                      "user_registration_dt", "user_groups")}
        return SHORT[stream], {"meta": _meta(e), **{k: e.get(k) for k in keep}, "performer": perf}
    if stream == "mediawiki.revision-tags-change":
        if e.get("database") != WIKI:
            return None
        tags = e.get("tags") or []
        added = sorted(set(tags) - set((e.get("prior_state") or {}).get("tags") or []))
        if not REVERT_TAGS.intersection(added):
            return None
        keep = ("page_id", "page_title", "page_namespace", "rev_id", "rev_parent_id", "rev_timestamp")
        return SHORT[stream], {"meta": _meta(e), **{k: e.get(k) for k in keep},
                               "tags": tags, "added_tags": added}
    return None


# ---------------------------------------------------------------- output
class RotatingWriter:
    """One open file per stream; all are closed (renamed into place) together on rotate()."""

    def __init__(self, out: Path, use_gzip: bool) -> None:
        self.out, self.gz, self.seq = out, use_gzip, 0
        self.files: dict[str, tuple[Path, object]] = {}
        self.counts: dict[str, int] = {}

    def write(self, stream: str, rec: dict) -> None:
        if stream not in self.files:
            d = self.out / stream
            d.mkdir(parents=True, exist_ok=True)
            stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
            final = d / f"{stamp}-{self.seq:05d}.jsonl{'.gz' if self.gz else ''}"
            tmp = final.with_name("." + final.name + ".tmp")   # dot-prefix: Spark ignores hidden files
            fh = gzip.open(tmp, "wt", encoding="utf-8") if self.gz else open(tmp, "w", encoding="utf-8")
            self.files[stream] = (final, fh)
        self.files[stream][1].write(json.dumps(rec, separators=(",", ":")) + "\n")
        self.counts[stream] = self.counts.get(stream, 0) + 1

    def rotate(self) -> list[Path]:
        closed = []
        for final, fh in self.files.values():
            fh.close()
            final.with_name("." + final.name + ".tmp").replace(final)
            closed.append(final)
        self.files, self.seq = {}, self.seq + 1
        return closed


class Seen:
    """Small LRU of recent meta.ids, to drop the repeats a reconnect can replay."""

    def __init__(self, size: int = 200_000) -> None:
        self.size, self.d = size, OrderedDict()

    def add(self, key: str | None) -> bool:
        if key is None:
            return True
        if key in self.d:
            return False
        self.d[key] = None
        if len(self.d) > self.size:
            self.d.popitem(last=False)
        return True


def backoff(attempt: int, base: float = 2.0, cap: float = 120.0) -> float:
    d = min(cap, base * 2 ** attempt)
    return d / 2 + random.uniform(0, d / 2)


# ---------------------------------------------------------------- main loop
def run(out: Path, rotate_s: float, max_lines: int, use_gzip: bool, since: str | None,
        max_seconds: float | None = None) -> None:
    out.mkdir(parents=True, exist_ok=True)
    state_file, status_file = out / "_state.json", out / "_status.json"
    state = json.loads(state_file.read_text()) if state_file.exists() else {}
    writer, seen = RotatingWriter(out, use_gzip), Seen()
    last_id, attempt, reconnects, started = state.get("last_event_id"), 0, 0, time.time()
    pending_id, last_rotate, lines_open, last_dt = last_id, time.monotonic(), 0, None
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))

    def flush() -> None:
        nonlocal last_id, last_rotate, lines_open
        writer.rotate()
        last_id, last_rotate, lines_open = pending_id, time.monotonic(), 0
        state_file.write_text(json.dumps({"last_event_id": last_id}))
        status_file.write_text(json.dumps({
            "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "last_event_dt": last_dt, "written": writer.counts, "reconnects": reconnects,
            "uptime_min": round((time.time() - started) / 60, 1)}, indent=1))

    while not stop["flag"]:
        url = BASE + ",".join(STREAMS)
        if not last_id and since:
            url += f"?since={since}"
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        if last_id:
            headers["Last-Event-ID"] = last_id
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=60) as resp:
                connected_at = time.monotonic()
                for event_id, data in sse_events(resp):
                    if time.monotonic() - connected_at > 60:
                        attempt = 0                     # a healthy minute resets the backoff
                    if event_id:
                        pending_id = event_id
                    kept = None
                    if f'"{WIKI}"' in data:             # ~85% of events are other wikis: skip without parsing
                        try:
                            kept = slim(json.loads(data))
                        except json.JSONDecodeError:
                            kept = None
                    if kept and seen.add(kept[1]["meta"]["id"]):
                        writer.write(*kept)
                        lines_open += 1
                        last_dt = kept[1]["meta"]["dt"]
                    if time.monotonic() - last_rotate >= rotate_s or lines_open >= max_lines:
                        flush()
                    if stop["flag"] or (max_seconds and time.time() - started > max_seconds):
                        stop["flag"] = True
                        break
        # IncompleteRead (server closed mid-stream, seen every ~10 min on 2026-12-01) is an
        # http.client.HTTPException, not an OSError. Any other surprise also reconnects; the
        # flush below saves what was read, so a reconnect never loses or skips events.
        except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError, ValueError) as err:
            reconnects += 1
            wait = backoff(attempt)
            attempt += 1
            print(json.dumps({"event": "reconnect", "error": str(err)[:160], "wait_s": round(wait, 1),
                              "t": datetime.now(timezone.utc).isoformat(timespec="seconds")}), flush=True)
            flush()
            time.sleep(wait)
        else:
            flush()                                    # stream ended cleanly: save before reconnecting
    flush()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rotate", type=float, default=30, help="seconds per output file")
    ap.add_argument("--max-lines", type=int, default=50_000, help="also rotate after this many records")
    ap.add_argument("--gzip", action="store_true")
    ap.add_argument("--since", help="first start only: replay from this UTC time, e.g. 2026-11-24T00:00:00Z")
    ap.add_argument("--max-seconds", type=float, help="stop after this long (tests, demos)")
    a = ap.parse_args(argv)
    run(a.out, a.rotate, a.max_lines, a.gzip, a.since, a.max_seconds)
    return 0


if __name__ == "__main__":
    sys.exit(main())

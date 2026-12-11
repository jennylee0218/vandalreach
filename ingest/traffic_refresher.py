#!/usr/bin/env python3
"""Keep the newest hour of English Wikipedia page traffic on disk for the live stream job.

Wikimedia publishes each hour's pageview file 2-8+ hours late (3 h on 2026-11-30 afternoon, over 8 h
that night), so the live job uses the newest hour available and records how old it is. Every few minutes this checks for a newer
file; when one appears it downloads it, keeps `en` + `en.m`, adds desktop and mobile per title, and
writes  <out>/<YYYYMMDD-HH>.tsv  (columns: title, views; hour = the hour's START, UTC) plus latest.json.
Files appear atomically (write .tmp, rename). Only the newest --keep hours are kept.

Standard library only.
  python3 ingest/traffic_refresher.py --out data/live/traffic            # runs until stopped
  python3 ingest/traffic_refresher.py --out data/live/traffic --once     # one check, then exit
"""
from __future__ import annotations

import argparse
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Iterable, Optional, Tuple

USER_AGENT = (
    "VandalReach/0.1 (https://github.com/jennylee0218/vandalreach; student research project) "
    f"python-urllib/{sys.version_info.major}.{sys.version_info.minor}"
)
BASE = "https://dumps.wikimedia.org/other/pageviews"


def file_url(hour_start: datetime) -> str:
    """The file holding the hour that STARTS at hour_start is named after the hour's END."""
    f = hour_start + timedelta(hours=1)
    return f"{BASE}/{f:%Y}/{f:%Y-%m}/pageviews-{f:%Y%m%d}-{f:%H}0000.gz"


def english_totals(lines: Iterable[bytes]) -> Dict[str, int]:
    """Sum desktop (`en`) + mobile (`en.m`) views per title from raw dump lines."""
    totals: Dict[str, int] = defaultdict(int)
    for raw in lines:
        if not (raw.startswith(b"en ") or raw.startswith(b"en.m ")):
            continue
        parts = raw.split(b" ")
        if len(parts) != 4:
            continue
        try:
            totals[parts[1].decode("utf-8", "replace")] += int(parts[2])
        except ValueError:
            continue
    return totals


def fetch(hour_start: datetime, timeout: int = 120) -> Optional[Dict[str, int]]:
    req = urllib.request.Request(file_url(hour_start), headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = r.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None                       # not published yet
        raise
    return english_totals(io.BufferedReader(gzip.GzipFile(fileobj=io.BytesIO(data))))


def write_hour(out: Path, hour_start: datetime, totals: Dict[str, int], keep: int) -> Path:
    out.mkdir(parents=True, exist_ok=True)
    final = out / f"{hour_start:%Y%m%d-%H}.tsv"
    tmp = out / f".{final.name}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("title\tviews\n")
        for t, v in totals.items():
            if "\t" not in t:
                f.write(f"{t}\t{v}\n")
    tmp.replace(final)
    (out / "latest.json").write_text(json.dumps({"hour_start": hour_start.strftime("%Y-%m-%d %H:%M:%S"),
                                                 "file": final.name, "titles": len(totals),
                                                 "written": datetime.now(timezone.utc).isoformat(timespec="seconds")}))
    for old in sorted(out.glob("*.tsv"))[:-keep]:
        old.unlink()
    return final


def newest_available(now: datetime, have: Optional[str], look_back: int = 24) -> Tuple[Optional[datetime], Optional[Dict[str, int]]]:
    """Newest hour (within look_back hours) that is published and newer than what we have."""
    top = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    for k in range(look_back):
        h = top - timedelta(hours=k)
        if have and h.strftime("%Y-%m-%d %H:%M:%S") <= have:
            return None, None
        totals = fetch(h)
        if totals is not None:
            return h, totals
    return None, None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--every", type=float, default=300, help="seconds between checks")
    ap.add_argument("--keep", type=int, default=26)
    ap.add_argument("--once", action="store_true")
    a = ap.parse_args(argv)
    while True:
        latest = a.out / "latest.json"
        have = json.loads(latest.read_text())["hour_start"] if latest.exists() else None
        try:
            h, totals = newest_available(datetime.now(timezone.utc).replace(tzinfo=None), have)
            if h is not None:
                p = write_hour(a.out, h, totals, a.keep)
                print(json.dumps({"event": "traffic", "hour_start": str(h), "titles": len(totals), "file": p.name}), flush=True)
            else:
                print(json.dumps({"event": "no_newer_file", "have": have}), flush=True)
        except (urllib.error.URLError, OSError) as e:
            print(json.dumps({"event": "error", "error": str(e)[:200]}), flush=True)
        if a.once:
            return 0
        time.sleep(a.every)


if __name__ == "__main__":
    sys.exit(main())

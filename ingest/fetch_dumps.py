#!/usr/bin/env python3
"""Download Wikimedia hourly pageviews and English Wikipedia edit history, politely.

Wikimedia caps dump downloads at 3 connections per IP and enforces its User-Agent policy
(https://dumps.wikimedia.org/). So this script:
  * uses at most 3 worker threads and sends a User-Agent with a contact URL,
  * backs off on errors, and every worker pauses when the server sends 429/503,
  * verifies each file: exact byte size from the directory listing, then gzip/bzip2 integrity,
  * resumes: files already present and valid are skipped.

Standard library only (it runs on a bare Debian VM).

  python3 fetch_dumps.py --out data/raw --sample                       # 1 day + 1 month, for local runs
  python3 fetch_dumps.py --out /var/raw --months 2026-08 2026-09 2026-10
"""
from __future__ import annotations

import argparse
import bz2
import gzip
import json
import random
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

USER_AGENT = (
    "VandalReach/0.1 (https://github.com/jennylee0218/vandalreach; student research project) "
    f"python-urllib/{sys.version_info.major}.{sys.version_info.minor}"
)
BASE = "https://dumps.wikimedia.org/other"
HISTORY_SNAPSHOT = "2026-10"          # newest mediawiki_history snapshot on 2026-11-30
SAMPLE_DAY = "20261015"               # the one-day sample used by `make sample`
MAX_WORKERS = 3                       # Wikimedia's per-IP connection cap

# One row of an Apache-style index page:
# <a href="pageviews-20261001-000000.gz">pageviews-20261001-000000.gz</a>   12-Nov-2026 16:48   36784758
LISTING_ROW = re.compile(r'<a href="([^"?/][^"]*)">[^<]*</a>\s+\d{2}-\w{3}-\d{4} \d{2}:\d{2}\s+(\d+)')
PAGEVIEWS_FILE = re.compile(r"^pageviews-(\d{8})-(\d{6})\.gz$")


@dataclass(frozen=True)
class Item:
    url: str
    size: int      # bytes, from the listing
    rel: str       # path under --out, mirrors the dumps layout


def parse_listing(html: str) -> dict[str, int]:
    """Map file name -> size in bytes for every file row of a dumps index page."""
    return {name: int(size) for name, size in LISTING_ROW.findall(html)}


def pageview_items(listing: dict[str, int], year: str, month: str, day: str | None = None) -> list[Item]:
    """Hourly `pageviews-*.gz` files of one month (optionally one day), sorted by hour.

    The same folder also holds `projectviews-*` files (per-project totals); we skip them.
    """
    items = []
    for name, size in listing.items():
        m = PAGEVIEWS_FILE.match(name)
        if not m or (day and m.group(1) != day):
            continue
        rel = f"pageviews/{year}/{year}-{month}/{name}"
        items.append(Item(f"{BASE}/{rel}", size, rel))
    return sorted(items, key=lambda i: i.rel)


def history_items(listing: dict[str, int], months: list[str], snapshot: str = HISTORY_SNAPSHOT) -> list[Item]:
    """The enwiki edit-history file for each requested month (YYYY-MM)."""
    items = []
    for ym in months:
        name = f"{snapshot}.enwiki.{ym}.tsv.bz2"
        if name not in listing:
            raise SystemExit(f"edit history for {ym} not in snapshot {snapshot}")
        rel = f"mediawiki_history/{snapshot}/enwiki/{name}"
        items.append(Item(f"{BASE}/{rel}", listing[name], rel))
    return items


class Gate:
    """Shared pause: when the server says slow down, every worker waits."""

    def __init__(self) -> None:
        self._until = 0.0
        self._lock = threading.Lock()

    def pause(self, seconds: float) -> None:
        with self._lock:
            self._until = max(self._until, time.monotonic() + seconds)

    def wait(self) -> None:
        while (left := self._until - time.monotonic()) > 0:
            time.sleep(min(left, 5))


def backoff(attempt: int, base: float = 5.0, cap: float = 300.0) -> float:
    """Exponential backoff with equal jitter: never near zero, never above `cap`."""
    d = min(cap, base * 2 ** attempt)
    return d / 2 + random.uniform(0, d / 2)


def verify(path: Path) -> bool:
    """Integrity check: decompress the whole file and discard the output."""
    tool = {".gz": "gzip", ".bz2": "bzip2"}.get(path.suffix)
    if tool and shutil.which(tool):
        return subprocess.run([tool, "-t", str(path)], capture_output=True).returncode == 0
    opener = {".gz": gzip.open, ".bz2": bz2.open}.get(path.suffix)
    if opener is None:
        return True
    try:
        with opener(path, "rb") as f:
            while f.read(1 << 22):
                pass
        return True
    except (OSError, EOFError):
        return False


def fetch(item: Item, out: Path, gate: Gate, tries: int = 8) -> dict:
    dest = out / item.rel
    if dest.exists() and dest.stat().st_size == item.size and verify(dest):
        return {"file": item.rel, "status": "skip", "bytes": item.size}
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")
    last_error = ""
    for attempt in range(tries):
        gate.wait()
        t0 = time.monotonic()
        try:
            req = urllib.request.Request(item.url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=120) as r, open(part, "wb") as f:
                shutil.copyfileobj(r, f, 1 << 20)
            got = part.stat().st_size
            if got != item.size:
                raise OSError(f"size {got} != listing {item.size}")
            if not verify(part):
                raise OSError("integrity check failed")
            part.replace(dest)
            secs = time.monotonic() - t0
            return {"file": item.rel, "status": "ok", "bytes": got, "secs": round(secs, 1),
                    "MBps": round(got / 1e6 / max(secs, 1e-6), 1), "attempts": attempt + 1}
        except urllib.error.HTTPError as e:
            last_error = f"HTTP {e.code}"
            if e.code == 404:
                break
            wait = backoff(attempt)
            if e.code in (429, 503):
                retry_after = e.headers.get("Retry-After", "")
                wait = float(retry_after) if retry_after.isdigit() else max(wait, 60)
                gate.pause(wait)
        except (urllib.error.URLError, OSError, TimeoutError) as e:
            last_error = str(e)[:200]
            wait = backoff(attempt)
        print(json.dumps({"file": item.rel, "status": "retry", "attempt": attempt + 1,
                          "error": last_error, "wait_s": round(wait)}), flush=True)
        time.sleep(wait)
    part.unlink(missing_ok=True)
    return {"file": item.rel, "status": "failed", "error": last_error}


def get(url: str) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read().decode("utf-8", "replace")


def next_hour_file(stamp: str) -> tuple[str, str, str]:
    """(year, month, file name) of the file holding the last hour of day `stamp` (YYYYMMDD).

    A pageview file is named after the END of its hour (checked against the REST API on 2026-12-01):
    pageviews-20261016-000000.gz holds 2026-10-15 23:00-23:59 UTC. So a day's 24 hours span its own
    files 01..23 plus the next day's 00 file.
    """
    from datetime import date, timedelta
    d = date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:])) + timedelta(days=1)
    return f"{d:%Y}", f"{d:%m}", f"pageviews-{d:%Y%m%d}-000000.gz"


def build_manifest(months: list[str], day: str | None) -> list[Item]:
    items: list[Item] = []
    for ym in months:
        year, month = ym.split("-")
        listing = parse_listing(get(f"{BASE}/pageviews/{year}/{ym}/"))
        items += pageview_items(listing, year, month, day)
    # the boundary file holding the final hour of the range
    last_day = day or max(i.rel.split("pageviews-")[1][:8] for i in items)
    y, m, name = next_hour_file(last_day)
    listing = parse_listing(get(f"{BASE}/pageviews/{y}/{y}-{m}/"))
    if name in listing:
        rel = f"pageviews/{y}/{y}-{m}/{name}"
        items.append(Item(f"{BASE}/{rel}", listing[name], rel))
    hist = parse_listing(get(f"{BASE}/mediawiki_history/{HISTORY_SNAPSHOT}/enwiki/"))
    return items + history_items(hist, months)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--months", nargs="+", default=["2026-08", "2026-09", "2026-10"])
    ap.add_argument("--sample", action="store_true", help=f"only {SAMPLE_DAY} pageviews + that month's history")
    ap.add_argument("--workers", type=int, default=MAX_WORKERS)
    a = ap.parse_args(argv)
    workers = min(a.workers, MAX_WORKERS)
    months, day = (["2026-10"], SAMPLE_DAY) if a.sample else (a.months, None)

    items = build_manifest(months, day)
    a.out.mkdir(parents=True, exist_ok=True)
    with open(a.out / "manifest.tsv", "w") as f:
        f.write("url\tbytes\tpath\n")
        f.writelines(f"{i.url}\t{i.size}\t{i.rel}\n" for i in items)
    total = sum(i.size for i in items)
    print(json.dumps({"event": "start", "files": len(items), "GB": round(total / 1e9, 2),
                      "workers": workers, "user_agent": USER_AGENT}), flush=True)

    gate, done, t0, results = Gate(), 0, time.monotonic(), []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(fetch, i, a.out, gate) for i in items]
        for fut in as_completed(futures):
            r = fut.result()
            results.append(r)
            done += r.get("bytes", 0) if r["status"] in ("ok", "skip") else 0
            el = time.monotonic() - t0
            rate = done / 1e6 / max(el, 1e-6)
            r.update(progress=f"{len(results)}/{len(items)}", GB_done=round(done / 1e9, 2),
                     eta_min=round((total - done) / 1e6 / max(rate, 1e-6) / 60))
            print(json.dumps(r), flush=True)

    failed = [r["file"] for r in results if r["status"] == "failed"]
    summary = {"event": "end", "files": len(items), "failed": len(failed), "GB": round(done / 1e9, 2),
               "minutes": round((time.monotonic() - t0) / 60, 1), "failed_files": failed[:20]}
    print(json.dumps(summary), flush=True)
    (a.out / "fetch_summary.json").write_text(json.dumps(summary, indent=2))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

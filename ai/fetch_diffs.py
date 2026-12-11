#!/usr/bin/env python3
"""Fetch what each sampled edit removed and added, from the MediaWiki API, for Claude to judge.

  python3 ai/fetch_diffs.py --in data/ai/sample.jsonl --out data/ai/diffs.jsonl

Input lines need rev_id (plus anything else to carry through: title, editor_type, comment, ...).
Polite: one request at a time, a User-Agent with a contact URL, parent ids looked up 50 at a time.
Edits whose text Wikipedia has hidden (revision deletion, common for the worst vandalism) are kept
with available=false; that fact is itself a strong signal and is reported in the checks.
Standard library only.
"""
from __future__ import annotations

import argparse
import html
import json
import sys
import time
import urllib.parse
import urllib.request
from html.parser import HTMLParser
from pathlib import Path
from typing import Dict, List, Tuple

API = "https://en.wikipedia.org/w/api.php"
USER_AGENT = "VandalReach/0.1 (https://github.com/jennylee0218/vandalreach; student research project) python-urllib"
MAX_CHARS = 1500


def api(params: Dict[str, str]) -> dict:
    q = urllib.parse.urlencode({**params, "format": "json", "formatversion": "2"})
    req = urllib.request.Request(f"{API}?{q}", headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


class _DiffText(HTMLParser):
    """Collect the text of removed (diff-deletedline) and added (diff-addedline) cells of a MediaWiki diff."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.removed: List[str] = []
        self.added: List[str] = []
        self._target = None
        self._depth = 0
        self._buf: List[str] = []

    def handle_starttag(self, tag, attrs):
        if tag == "td":
            cls = dict(attrs).get("class", "") or ""
            if "diff-deletedline" in cls:
                self._target, self._buf = self.removed, []
            elif "diff-addedline" in cls:
                self._target, self._buf = self.added, []
            if self._target is not None:
                self._depth += 1

    def handle_endtag(self, tag):
        if tag == "td" and self._target is not None:
            self._depth -= 1
            if self._depth == 0:
                text = "".join(self._buf).strip()
                if text:
                    self._target.append(text)
                self._target = None

    def handle_data(self, data):
        if self._target is not None:
            self._buf.append(data)


def diff_text(body_html: str) -> Tuple[str, str]:
    p = _DiffText()
    p.feed(body_html or "")
    clip = lambda parts: html.unescape("\n".join(parts))[:MAX_CHARS]  # noqa: E731
    return clip(p.removed), clip(p.added)


def parents(rev_ids: List[int]) -> Dict[int, int]:
    out: Dict[int, int] = {}
    for i in range(0, len(rev_ids), 50):
        chunk = rev_ids[i:i + 50]
        d = api({"action": "query", "prop": "revisions", "revids": "|".join(map(str, chunk)), "rvprop": "ids"})
        for page in d.get("query", {}).get("pages", []):
            for r in page.get("revisions", []):
                out[r["revid"]] = r.get("parentid", 0)
        time.sleep(1)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--in", dest="inp", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    rows = [json.loads(line) for line in a.inp.open()]
    done = {json.loads(line)["rev_id"] for line in a.out.open()} if a.out.exists() else set()
    todo = [r for r in rows if r["rev_id"] not in done]
    par = parents([r["rev_id"] for r in todo])
    a.out.parent.mkdir(parents=True, exist_ok=True)
    with a.out.open("a") as f:
        for i, r in enumerate(todo):
            pid = par.get(r["rev_id"])
            rec = {**r, "parent_id": pid, "available": False, "removed": "", "added": ""}
            try:
                if pid is None:
                    rec["note"] = "revision not visible (deleted or suppressed)"
                elif pid == 0:
                    d = api({"action": "query", "prop": "revisions", "revids": str(r["rev_id"]),
                             "rvprop": "content", "rvslots": "main"})
                    text = d["query"]["pages"][0]["revisions"][0]["slots"]["main"].get("content", "")
                    rec.update(available=True, added=text[:MAX_CHARS], note="page creation")
                else:
                    d = api({"action": "compare", "fromrev": str(pid), "torev": str(r["rev_id"]), "prop": "diff"})
                    if "error" in d:
                        rec["note"] = d["error"].get("code", "error")
                    else:
                        removed, added = diff_text(d["compare"].get("body", ""))
                        rec.update(available=True, removed=removed, added=added)
            except Exception as e:  # noqa: BLE001 - record and move on
                rec["note"] = f"fetch failed: {str(e)[:120]}"
            f.write(json.dumps(rec) + "\n")
            f.flush()
            if i % 25 == 0:
                print(json.dumps({"progress": f"{i + 1}/{len(todo)}"}), flush=True)
            time.sleep(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())

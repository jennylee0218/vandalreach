"""Check our numbers against Wikimedia's own APIs, on random samples (independent of the dumps).

  PYTHONPATH=src .venv/bin/python -m wikiwatch.source_checks --lake data/lake_full --n 25

1. Page views: for random (page, day) pairs in gold/page_day, our desktop + mobile total must equal
   the REST API's daily count (access=all-access, agent=user). Exact match expected: the dumps are user
   traffic only, and our day boundaries were proved against this API.
2. Reverts: for random incidents, Wikipedia itself must show the first bad edit tagged `mw-reverted`, at
   our start time, and the reverting edit at our end time.
Writes docs/runs/source_checks.json.
"""
from __future__ import annotations

import argparse
import json
import time
import urllib.parse
import urllib.request
from pathlib import Path

import duckdb

UA = "VandalReach/0.1 (https://github.com/jennylee0218/vandalreach; student research project) python-urllib"
ROOT = Path(__file__).resolve().parents[2]


def get(url: str) -> dict:
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=30) as r:
        return json.load(r)


def rest_daily(title: str, day: str) -> int | None:
    d = day.replace("-", "")
    t = urllib.parse.quote(title, safe="")
    url = (f"https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/"
           f"{t}/daily/{d}00/{d}00")
    try:
        return get(url)["items"][0]["views"]
    except urllib.error.HTTPError as e:
        return 0 if e.code == 404 else None          # 404 = no views recorded that day


def revisions(rev_ids: list[int]) -> dict[int, dict]:
    out = {}
    for i in range(0, len(rev_ids), 50):
        q = urllib.parse.urlencode({"action": "query", "prop": "revisions", "revids": "|".join(map(str, rev_ids[i:i + 50])),
                                    "rvprop": "ids|timestamp|tags", "format": "json", "formatversion": "2"})
        d = get(f"https://en.wikipedia.org/w/api.php?{q}")
        for page in d.get("query", {}).get("pages", []):
            for r in page.get("revisions", []):
                out[r["revid"]] = r
        time.sleep(1)
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", default="data/lake_full")
    ap.add_argument("--n", type=int, default=25)
    a = ap.parse_args()
    con = duckdb.connect()
    lake = Path(a.lake).resolve()

    # filter first, then sample (DuckDB applies USING SAMPLE before WHERE in the same SELECT)
    pages = con.sql(f"""select * from (select title, cast(date as varchar) d, views
                                       from read_parquet('{lake}/gold/page_day/*.parquet') where views >= 10)
                        using sample reservoir({a.n} rows) repeatable (32030)""").fetchall()
    pv_rows = []
    for title, day, ours in pages:
        theirs = rest_daily(title, day)
        pv_rows.append({"title": title, "date": day, "ours": int(ours), "rest_api": theirs, "match": theirs == ours})
        time.sleep(0.2)

    inc = con.sql(f"""select incident_id, first_rev_id, title, strftime(start_ts, '%Y-%m-%dT%H:%M:%SZ') s,
                             strftime(end_ts, '%Y-%m-%dT%H:%M:%SZ') e
                      from read_parquet('{lake}/gold/incidents/*.parquet') using sample reservoir({a.n} rows) repeatable (32030)""").fetchall()
    revs = revisions([r[1] for r in inc] + [r[0] for r in inc])
    rv_rows = []
    for incident_id, first, title, s, e in inc:
        bad, fix = revs.get(first), revs.get(incident_id)
        rv_rows.append({
            "title": title, "first_bad_rev": first, "reverting_rev": incident_id,
            "bad_visible": bad is not None,
            "bad_tagged_mw_reverted": bool(bad and "mw-reverted" in bad.get("tags", [])),
            "start_matches": bool(bad and bad["timestamp"] == s),
            "end_matches": bool(fix and fix["timestamp"] == e),
        })

    visible = [r for r in rv_rows if r["bad_visible"]]
    summary = {
        "pageviews": {"checked": len(pv_rows), "exact_match": sum(r["match"] for r in pv_rows)},
        "reverts": {"checked": len(rv_rows), "bad_edit_visible": len(visible),
                    "tagged_mw_reverted": sum(r["bad_tagged_mw_reverted"] for r in visible),
                    "start_time_matches": sum(r["start_matches"] for r in visible),
                    "end_time_matches": sum(r["end_matches"] for r in rv_rows)},
        "note": "Hidden revisions (revision-deleted vandalism) are not visible to the public API; they are counted, not compared.",
    }
    out = ROOT / "docs" / "runs" / "source_checks.json"
    out.write_text(json.dumps({"lake": lake.name, "summary": summary, "pageviews": pv_rows, "reverts": rv_rows}, indent=1))
    print(json.dumps(summary, indent=1))
    for r in pv_rows:
        if not r["match"]:
            print("pageview mismatch:", r)
    for r in visible:
        if not (r["bad_tagged_mw_reverted"] and r["start_matches"] and r["end_matches"]):
            print("revert check:", r)


if __name__ == "__main__":
    main()

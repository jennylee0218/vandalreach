"""Load gold tables into MongoDB Atlas and build its indexes.

Why documents here: an incident is read whole (page, the bad stretch, the revert, its exposure) by the
dashboard, by Atlas Search and by Claude over MCP, and its parts vary (no revert comment, many editors,
many tags). One nested document per incident fits that access pattern; the wide analytical joins stay
in DuckDB/Parquet.

  python -m wikiwatch.atlas load --lake data/lake          # source env.sh first (MDB_URI, MDB_DB)
"""
from __future__ import annotations

import argparse
import datetime as dt
import math
import os
from typing import Any, Dict, Iterable, List

COMMENT_MAX = 300          # keep documents small: M0 holds 512 MB
BATCH = 5000

# Equality (editor type) -> Sort (exposure) -> Range (start): the ESR rule for
# "worst incidents by temporary accounts in October".
INDEXES = {
    "incidents": [
        ([("bad.editor_type", 1), ("exposure.views", -1), ("start", 1)], "esr_editor_exposure_start"),
        ([("page.title", 1), ("start", 1)], "page_start"),
        ([("revert.kind", 1), ("start", 1)], "reverter_start"),
    ],
}

SEARCH_INDEX = {
    "name": "incidents_search",
    "definition": {
        "mappings": {
            "dynamic": False,
            "fields": {
                "page": {"type": "document", "fields": {
                    "title": [{"type": "string", "analyzer": "lucene.standard"},
                              {"type": "autocomplete", "tokenization": "edgeGram", "minGrams": 2, "maxGrams": 15}]}},
                "bad": {"type": "document", "fields": {
                    "comment": {"type": "string", "analyzer": "lucene.english"},
                    "editor_type": {"type": "token"}}},
                "revert": {"type": "document", "fields": {
                    "comment": {"type": "string", "analyzer": "lucene.english"},
                    "kind": {"type": "token"}}},
                "start": {"type": "date"},
                "exposure": {"type": "document", "fields": {"views": {"type": "number"}}},
            },
        }
    },
}


def _clip(s: Any) -> Any:
    if s is None or (isinstance(s, float) and math.isnan(s)):
        return None
    s = str(s)
    return s if len(s) <= COMMENT_MAX else s[: COMMENT_MAX - 1] + "…"


def _num(x: Any) -> Any:
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return None
    return x


def _utc(t: Any) -> Any:
    if t is None:
        return None
    if hasattr(t, "to_pydatetime"):
        t = t.to_pydatetime()
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def incident_doc(r: Dict[str, Any]) -> Dict[str, Any]:
    """One gold/incidents row -> one Atlas document."""
    start = _utc(r["start_ts"])
    tags = r.get("revert_tags")
    return {
        "_id": int(r["incident_id"]),
        "page": {"id": _num(r.get("page_id")), "title": r["title"]},
        "start": start,
        "end": _utc(r["end_ts"]),
        "duration_s": int(r["duration_s"]),
        "day": start.strftime("%Y-%m-%d"),
        "bad": {
            "n_edits": int(r["n_bad_edits"]),
            "first_rev_id": int(r["first_rev_id"]),
            "editor_type": r["editor_type"],
            "first_editor": r.get("first_editor"),
            "n_editors": int(r["n_editors"]),
            "bytes_changed": _num(r.get("bytes_changed")),
            "comment": _clip(r.get("bad_comment")),
        },
        "revert": {
            "by": r.get("reverter"),
            "kind": r["reverter_kind"],
            "is_bot": bool(r["reverter_is_bot"]) if _num(r.get("reverter_is_bot")) is not None else None,
            "comment": _clip(r.get("revert_comment")),
            "tags": list(tags) if tags is not None else [],
        },
        "exposure": {
            "views": float(r["exposure_views"]),
            "hours": int(r["hours_spanned"]),
            "truncated": bool(r["truncated"]),
        },
    }


def daily_doc(r: Dict[str, Any]) -> Dict[str, Any]:
    d = r["date"]
    return {"_id": d.strftime("%Y-%m-%d"), **{k: _num(v) for k, v in r.items() if k != "date"}}


def _batches(rows: Iterable[Dict[str, Any]], n: int = BATCH) -> Iterable[List[Dict[str, Any]]]:
    buf: List[Dict[str, Any]] = []
    for r in rows:
        buf.append(r)
        if len(buf) == n:
            yield buf
            buf = []
    if buf:
        yield buf


def load(lake: str) -> Dict[str, int]:
    import duckdb
    import pymongo

    db = pymongo.MongoClient(os.environ["MDB_URI"])[os.environ.get("MDB_DB", "wikiwatch")]
    con = duckdb.connect()
    counts = {}
    sources = {
        "incidents": (f"select * from read_parquet('{lake}/gold/incidents/*.parquet')", incident_doc),
        "daily": (f"select * from read_parquet('{lake}/gold/daily/*.parquet') order by date", daily_doc),
    }
    for name, (sql, to_doc) in sources.items():
        cur = con.execute(sql)
        cols = [c[0] for c in cur.description]
        db[name].delete_many({})                         # keep the collection (and its search index)
        n = 0
        while True:
            chunk = cur.fetchmany(BATCH)
            if not chunk:
                break
            docs = [to_doc(dict(zip(cols, row))) for row in chunk]
            db[name].insert_many(docs, ordered=False)
            n += len(docs)
        counts[name] = n
        for keys, iname in INDEXES.get(name, []):
            db[name].create_index(keys, name=iname)
    return counts


def ensure_search_index() -> str:
    import pymongo
    from pymongo.operations import SearchIndexModel

    coll = pymongo.MongoClient(os.environ["MDB_URI"])[os.environ.get("MDB_DB", "wikiwatch")]["incidents"]
    existing = {i["name"] for i in coll.list_search_indexes()}
    if SEARCH_INDEX["name"] in existing:
        coll.update_search_index(SEARCH_INDEX["name"], SEARCH_INDEX["definition"])
        return "updated"
    coll.create_search_index(SearchIndexModel(definition=SEARCH_INDEX["definition"], name=SEARCH_INDEX["name"]))
    return "created"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["load", "search-index"])
    ap.add_argument("--lake", default="data/lake")
    a = ap.parse_args()
    if a.cmd == "load":
        print(load(a.lake))
    print("search index", ensure_search_index())


if __name__ == "__main__":
    main()

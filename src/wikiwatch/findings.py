"""Run the star schema + findings SQL in DuckDB (one place, used by the notebook, the dashboard and
the deck), and the "ask it twice" check against Atlas.

  python -m wikiwatch.findings --lake data/lake_full            # prints every query
  python -m wikiwatch.findings --lake data/lake_full --ask-twice # + SQL vs MQL (source env.sh first)
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
QUERIES = sorted((ROOT / "sql" / "findings").glob("q*.sql"))


def connect(lake: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET VARIABLE lake = ?", [str(Path(lake).resolve()) if "://" not in lake else lake])
    con.execute((ROOT / "sql" / "star_schema.sql").read_text())
    return con


def run(con: duckdb.DuckDBPyConnection, name: str):
    """Run sql/findings/<name>.sql (name like 'q4_capture_curves') and return a pandas DataFrame."""
    return con.sql((ROOT / "sql" / "findings" / f"{name}.sql").read_text()).df()


MQL_EXPOSURE_BY_EDITOR_TYPE = [
    {"$group": {"_id": "$bad.editor_type", "incidents": {"$sum": 1}, "exposure_views": {"$sum": "$exposure.views"}}},
    {"$project": {"_id": 0, "editor_type": "$_id", "incidents": 1, "exposure_views": {"$round": ["$exposure_views", 2]}}},
    {"$sort": {"editor_type": 1}},
]


def ask_twice(con: duckdb.DuckDBPyConnection) -> bool:
    """The same key number computed in DuckDB SQL (q6) and in MongoDB MQL over Atlas; must agree."""
    import pymongo

    sql = run(con, "q6_exposure_by_editor_type").set_index("editor_type")
    db = pymongo.MongoClient(os.environ["MDB_URI"])[os.environ.get("MDB_DB", "wikiwatch")]
    mql = {d["editor_type"]: d for d in db.incidents.aggregate(MQL_EXPOSURE_BY_EDITOR_TYPE)}
    ok = set(mql) == set(sql.index)
    print(f"{'editor_type':12s} {'SQL incidents':>14s} {'MQL incidents':>14s} {'SQL exposure':>16s} {'MQL exposure':>16s}")
    for t, r in sql.iterrows():
        m = mql.get(t, {})
        n_sql, x_sql = int(r["incidents"]), float(r["exposure_views"])
        n_mql, x_mql = int(m.get("incidents", -1)), float(m.get("exposure_views", -1))
        same = n_sql == n_mql and abs(x_sql - x_mql) < 0.01
        ok &= same
        print(f"{t:12s} {n_sql:14,d} {n_mql:14,d} {x_sql:16,.2f} {x_mql:16,.2f}{'' if same else '  <- DIFFERENT'}")
    print("AGREE" if ok else "DISAGREE")
    return ok


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", default="data/lake")
    ap.add_argument("--ask-twice", action="store_true")
    a = ap.parse_args()
    con = connect(a.lake)
    for q in QUERIES:
        print(f"\n== {q.stem}")
        df = run(con, q.stem)
        print(df.head(12).to_string(index=False) + (f"\n... {len(df)} rows" if len(df) > 12 else ""))
    if a.ask_twice:
        print("\n== ask it twice: exposure by editor type, DuckDB SQL vs MongoDB MQL")
        raise SystemExit(0 if ask_twice(con) else 1)


if __name__ == "__main__":
    main()

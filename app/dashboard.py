"""VandalReach dashboard: the live review queue, the findings, and incident search.

  source env.sh && .venv/bin/streamlit run app/dashboard.py

Reads MongoDB Atlas with the READ-ONLY user (MDB_READONLY_URI) and the gold Parquet tables with
DuckDB (LAKE, default data/lake_full, else the one-day sample in data/lake).
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import altair as alt
import pandas as pd
import pymongo
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from wikiwatch import findings, viz  # noqa: E402

LAKE = os.environ.get("LAKE") or str(ROOT / ("data/lake_full" if (ROOT / "data/lake_full").exists() else "data/lake"))
st.set_page_config(page_title="VandalReach", layout="wide")


# ---------------------------------------------------------------- data access
@st.cache_resource
def db():
    uri = os.environ.get("MDB_READONLY_URI") or os.environ.get("MDB_URI")
    return pymongo.MongoClient(uri, serverSelectionTimeoutMS=8000)[os.environ.get("MDB_DB", "wikiwatch")] if uri else None


@st.cache_resource
def duck():
    return findings.connect(LAKE)


@st.cache_data(ttl=3600)
def q(name: str) -> pd.DataFrame:
    return findings.run(duck(), name)


def style(chart: alt.Chart) -> alt.Chart:
    c = viz.altair_theme()["config"]
    return (chart.configure_view(stroke=None).configure_axis(**c["axis"]).configure_legend(**c["legend"])
                 .configure_title(**c["title"]))


# ---------------------------------------------------------------- live queue
def status_line(meta: dict | None) -> str:
    if not meta:
        return "⛔ **Stream not running**: no micro-batch has reached Atlas yet."
    now = dt.datetime.now(dt.timezone.utc)
    last = meta["last_batch_at"].replace(tzinfo=dt.timezone.utc)
    age_min = (now - last).total_seconds() / 60
    hour = meta.get("traffic_hour")
    t_age = (now.replace(tzinfo=None) - dt.datetime.fromisoformat(hour)).total_seconds() / 3600 if hour else None
    head = "✅ **Live**" if age_min < 3 else ("⚠️ **Behind**" if age_min < 15 else "⛔ **Stopped**")
    traffic = f"traffic hour {hour} UTC ({t_age:.0f} h old)" if hour else "no traffic file yet"
    return f"{head}: last micro-batch {age_min:.1f} min ago, {meta.get('last_batch_edits', 0)} edits; {traffic}."


@st.fragment(run_every="30s")
def live_tab():
    d = db()
    if d is None:
        st.info("Set MDB_READONLY_URI (source env.sh) to see the live queue.")
        return
    st.markdown(status_line(d.live_meta.find_one({"_id": "status"})))
    since = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=6)
    open_q = list(d.live_queue.find({"reverted_at": {"$exists": False}, "ts": {"$gte": since}})
                  .sort("priority", -1).limit(25))
    reverted = list(d.live_queue.find({"reverted_at": {"$exists": True}, "ts": {"$gte": since}}, {"secs_to_revert": 1}))
    stats = pd.DataFrame(list(d.live_stats.find({"_id": {"$gte": since}}).sort("_id", 1)))

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Open in queue (last 6 h)", f"{d.live_queue.count_documents({'reverted_at': {'$exists': False}, 'ts': {'$gte': since}}):,}")
    c2.metric("Queued edits since reverted", f"{len(reverted):,}")
    med = pd.Series([r.get("secs_to_revert") for r in reverted]).median() if reverted else None
    c3.metric("Median time to revert", f"{med / 60:.0f} min" if med == med and med is not None else "–")
    c4.metric("Edits, last 5-min window", f"{int(stats['edits'].iloc[-1]):,}" if len(stats) else "–")

    st.subheader("Review next: highest risk × traffic")
    if open_q:
        now = dt.datetime.now(dt.timezone.utc)
        rows = pd.DataFrame([{
            "page": r["title"].replace("_", " "), "diff": r.get("diff_url"), "editor": r["editor_type"],
            "bytes": r["bytes_diff"], "P(revert)": r["p_revert"], "views/hour": r["views_per_hour"],
            "priority": r["priority"], "Lift Wing": r.get("liftwing_p"),
            "age (min)": (now - r["ts"].replace(tzinfo=dt.timezone.utc)).total_seconds() / 60,
            "summary": (r.get("comment") or "")[:80]} for r in open_q])
        rows["Lift Wing"] = rows["Lift Wing"].map(lambda v: f"{v:.2f}" if pd.notna(v) else "–")
        st.dataframe(rows, hide_index=True, width="stretch", column_config={
            "diff": st.column_config.LinkColumn("diff", display_text="open"),
            "P(revert)": st.column_config.ProgressColumn("P(revert)", min_value=0, max_value=1, format="%.2f"),
            "Lift Wing": st.column_config.TextColumn("Lift Wing", help="Wikimedia's own revert-risk model; "
                                                     "called for the top 3 edits of each micro-batch, – = not called"),
            "priority": st.column_config.NumberColumn("priority", format="%.0f", help="P(revert) × views per hour"),
            "age (min)": st.column_config.NumberColumn("age (min)", format="%.0f")})
    else:
        st.write("Queue is empty for the last 6 hours.")
    if len(stats):
        stats = stats.rename(columns={"_id": "window_start"})
        line = alt.Chart(stats).mark_line(color=viz.BLUE, point=alt.OverlayMarkDef(size=40, color=viz.BLUE)).encode(
            x=alt.X("window_start:T", title=None), y=alt.Y("edits:Q", title="edits per 5 min"),
            tooltip=[alt.Tooltip("window_start:T", title="window"), alt.Tooltip("edits:Q"), alt.Tooltip("temporary_edits:Q", title="by temporary accounts")])
        st.altair_chart(style(line.properties(height=180, title="Article edits by people, per 5 minutes")), width="stretch")


# ---------------------------------------------------------------- findings
def findings_tab():
    h = q("q1_headline").iloc[0]
    days = pd.to_datetime(q("q5_daily").date)
    span = f"{days.min():%b %-d} – {days.max():%b %-d, %Y}" if days.min() != days.max() else f"{days.min():%b %-d, %Y}"
    st.markdown(f"<div style='font-size:52px;font-weight:600;line-height:1.1'>{h.exposure_views / 1e6:,.1f} million</div>"
                f"<div style='color:{viz.INK_2}'>reader views of versions that were later reverted, "
                f"English Wikipedia articles, {span}</div>", unsafe_allow_html=True)
    up = q("q7_exposure_by_time_up")
    fast = up[up.time_up < "5"]                                           # fixed within 48 h
    st.caption(f"Fixed within 48 h: {fast.exposure_views.sum() / 1e6:,.1f} million views (1 in "
               f"{h.views_total / fast.exposure_views.sum():,.0f} page views). The other "
               f"{100 - fast.pct_exposure.sum():.0f}% sits on the {100 - fast.pct_incidents.sum():.0f}% of incidents that stayed up "
               "for days or weeks, often content disputes rather than vandalism.")
    conc = q("q2_concentration")
    top1 = conc.loc[(conc.pct_of_incidents - 1).abs().idxmin(), "pct_of_exposure"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Reverted stretches (incidents)", f"{int(h.incidents):,}")
    c2.metric("Share of all page views", f"1 in {int(h.one_in_n_views):,}")
    c3.metric("Median time to revert", f"{h.median_revert_s / 60:.0f} min")
    c4.metric("Exposure on the top 1% of incidents", f"{top1:.0f}%")

    cap = q("q4_capture_curves")
    at5 = cap.loc[(cap.pct_reviewed - 5).abs().groupby(cap.strategy).idxmin()].set_index("strategy").pct_exposure_captured
    st.subheader("If patrollers review only the top 5% of edits, how much exposure do they reach?")
    base = alt.Chart(cap).encode(x=alt.X("pct_reviewed:Q", title="% of October edits reviewed", scale=alt.Scale(domain=[0, 25])),
                                 y=alt.Y("pct_exposure_captured:Q", title="% of reader exposure on those edits", scale=alt.Scale(domain=[0, 100])),
                                 color=alt.Color("strategy:N", scale=alt.Scale(domain=viz.STRATEGY_ORDER, range=list(viz.STRATEGY.values())),
                                                 legend=alt.Legend(title=None)))
    lines = base.transform_filter("datum.pct_reviewed <= 25").mark_line()
    nearest = alt.selection_point(nearest=True, on="pointerover", fields=["pct_reviewed"], empty=False)
    rule = alt.Chart(cap).transform_filter("datum.pct_reviewed <= 25").transform_pivot(
        "strategy", value="pct_exposure_captured", groupby=["pct_reviewed"]).mark_rule(color=viz.AXIS).encode(
        x="pct_reviewed:Q", opacity=alt.condition(nearest, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip("pct_reviewed:Q", title="% reviewed", format=".1f")] +
                [alt.Tooltip(f"{s}:Q", title=s, format=".1f") for s in viz.STRATEGY_ORDER]).add_params(nearest)
    five = alt.Chart(pd.DataFrame({"x": [5]})).mark_rule(color=viz.AXIS).encode(x="x:Q")
    lab = at5.reindex(viz.STRATEGY_ORDER).dropna().reset_index()
    lab["x"] = 5.0
    lab["label"] = lab.strategy + "  " + lab.pct_exposure_captured.round(0).astype(int).astype(str) + "%"
    labels = alt.Chart(lab).mark_text(align="left", dx=8, color=viz.INK, fontSize=12).encode(
        x="x:Q", y="pct_exposure_captured:Q", text="label:N")                  # direct labels at the 5% budget
    st.altair_chart(style((five + lines + labels + rule).properties(height=360)), width="stretch")
    st.caption(" · ".join(f"**{s}**: {v:.0f}% of exposure at a 5% review budget" for s, v in at5.reindex(viz.STRATEGY_ORDER).dropna().items()))
    with st.expander("Table: capture curves"):
        st.dataframe(cap[cap.pct_reviewed <= 25], hide_index=True, width="stretch")

    left, right = st.columns(2)
    with left:
        diag = alt.Chart(pd.DataFrame({"x": [0, 100], "y": [0, 100]})).mark_line(color=viz.AXIS, strokeWidth=1).encode(x="x:Q", y="y:Q")
        lc = alt.Chart(conc).mark_line(color=viz.BLUE).encode(
            x=alt.X("pct_of_incidents:Q", title="% of incidents, worst first"), y=alt.Y("pct_of_exposure:Q", title="% of all exposure"),
            tooltip=[alt.Tooltip("pct_of_incidents:Q", format=".1f"), alt.Tooltip("pct_of_exposure:Q", format=".1f")])
        st.altair_chart(style((diag + lc).properties(height=280, title="A few incidents carry most of the exposure")), width="stretch")
    with right:
        dec = q("q3_revert_speed_by_traffic")
        bars = alt.Chart(dec).mark_bar(size=22, color=viz.BLUE).encode(
            x=alt.X("traffic_decile:O", title="page traffic decile (10 = most read)", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("pct_of_exposure:Q", title="% of all exposure"),
            tooltip=["traffic_decile", "incidents", alt.Tooltip("median_minutes:Q", title="median minutes to revert"), "pct_of_exposure"])
        st.altair_chart(style(bars.properties(height=280, title="Exposure sits on the most-read pages")), width="stretch")
    with st.expander("Table: revert speed and exposure by traffic decile"):
        st.dataframe(dec, hide_index=True, width="stretch")

    daily = q("q5_daily")
    if len(daily) > 1:
        series = {"exposure_views": "all reverted versions", "exposure_fixed_48h": "fixed within 48 h"}
        long = daily.melt(id_vars=["date", "incidents"], value_vars=list(series), var_name="series", value_name="views")
        long["series"] = long.series.map(series)
        dl = alt.Chart(long).mark_line().encode(
            x=alt.X("date:T", title=None), y=alt.Y("views:Q", title="views (by start day)"),
            color=alt.Color("series:N", scale=alt.Scale(domain=list(series.values()), range=[viz.MUTED, viz.BLUE]),
                            legend=alt.Legend(title=None, orient="top-right")),
            tooltip=["date:T", "series:N", alt.Tooltip("views:Q", format=",.0f"), "incidents"])
        st.altair_chart(style(dl.properties(height=220, title="Exposure per day, by the day each incident started")), width="stretch")
        st.caption("The total falls toward the end only because reverts made after Oct 31 aren't in the data yet; "
                   "incidents fixed within 48 h are cut off only on the last two days.")


# ---------------------------------------------------------------- search
def search_tab():
    d = db()
    if d is None:
        st.info("Set MDB_READONLY_URI (source env.sh) to search.")
        return
    c1, c2 = st.columns([3, 1])
    text = c1.text_input("Search edit summaries and revert reasons (Atlas Search)", value="vandalism")
    who = c2.selectbox("First bad edit by", ["anyone", "temporary", "newcomer", "registered"])
    if not text.strip():
        return
    must = [{"text": {"query": text, "path": ["bad.comment", "revert.comment", "page.title"]}}]
    flt = [] if who == "anyone" else [{"equals": {"path": "bad.editor_type", "value": who}}]
    hits = list(d.incidents.aggregate([
        {"$search": {"index": "incidents_search", "compound": {"must": must, "filter": flt}}},
        {"$sort": {"exposure.views": -1}}, {"$limit": 50},
        {"$project": {"_id": 0, "page": "$page.title", "start": 1, "minutes": {"$round": [{"$divide": ["$duration_s", 60]}, 1]},
                      "views": {"$round": ["$exposure.views", 0]}, "first edit by": "$bad.editor_type",
                      "reverted by": "$revert.kind", "revert reason": "$revert.comment"}}]))
    meta = list(d.incidents.aggregate([{"$searchMeta": {"index": "incidents_search", "facet": {
        "operator": {"compound": {"must": must, "filter": flt}},
        "facets": {"kind": {"type": "string", "path": "revert.kind"}}}}}]))
    total = meta[0]["count"]["lowerBound"] if meta else 0
    st.write(f"**{total:,}** matching incidents; the 50 with the most exposure:")
    st.dataframe(pd.DataFrame(hits), hide_index=True, width="stretch")
    if meta and meta[0]["facet"]["kind"]["buckets"]:
        f = pd.DataFrame(meta[0]["facet"]["kind"]["buckets"]).rename(columns={"_id": "reverted by"})
        bars = alt.Chart(f).mark_bar(size=18, color=viz.BLUE).encode(
            y=alt.Y("reverted by:N", sort="-x", title=None), x=alt.X("count:Q", title="matching incidents"), tooltip=["reverted by", "count"])
        st.altair_chart(style(bars.properties(height=alt.Step(28), title="Who reverted them")), width="stretch")


st.title("VandalReach")
st.caption("How many readers see Wikipedia vandalism before it's fixed, and which edits patrollers should look at first.")
t1, t2, t3 = st.tabs(["Live review queue", "Findings", "Search incidents"])
with t1:
    live_tab()
with t2:
    findings_tab()
with t3:
    search_tab()

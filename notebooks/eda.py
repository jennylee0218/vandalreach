# %% [markdown]
# # VandalReach: exploratory data analysis
#
# **Question:** how many readers see Wikipedia vandalism before it is fixed?
#
# The data is three months (Aug–Oct 2026) of English Wikipedia: every hourly page view count, about 106 GB
# compressed, and every edit, with whether and when it was reverted. That doesn't fit on a laptop.
# So the profiling ran in Spark on Dataproc (`spark/eda_job.py`), which wrote small summary tables into
# `lake/eda/`. This notebook reads those summaries and the gold tables, and charts them.
#
# Each section ends with **what we did about it**: how the finding shaped the pipeline.

# %%
import os
import sys
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path.cwd()
sys.path.insert(0, str(ROOT / "src"))
from wikiwatch import viz  # noqa: E402

viz.mpl_style()
LAKE = Path(os.environ.get("LAKE", ROOT / "data" / "lake_full"))
FIG = ROOT / "docs" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
con = duckdb.connect()
pd.set_option("display.width", 160, "display.max_colwidth", 60)


def eda(name: str) -> pd.DataFrame:
    return con.sql(f"select * from read_parquet('{LAKE}/eda/{name}/*.parquet')").df()


def save(fig, name: str) -> None:
    fig.savefig(FIG / f"eda_{name}.png")
    plt.show()


print("lake:", LAKE.name)

# %% [markdown]
# ## 1. Shape
# Rows, columns and distinct pages in each table. The silver pageview table has one row per
# (page, hour, desktop or mobile). The distinct-page count is a HyperLogLog estimate (about ±2%):
# an exact count over billions of rows would shuffle every row.

# %%
shape = eda("shape")
shape

# %%
raw = eda("raw_lines").sort_values("lines", ascending=False)
raw["share_of_lines"] = (raw.lines / raw.lines.sum()).round(3)
raw["share_of_views"] = (raw.views / raw.views.sum()).round(3)
raw

# %% [markdown]
# **One raw day** (126 million lines in 24 files) has **no malformed lines**: every line has the documented
# 4 fields. English Wikipedia (`en` + `en.m`) is about 40% of the lines but over half of all Wikimedia views.
#
# **What we did:** the parser keeps only `en` and `en.m` at read time, so everything after it handles the
# English rows only. Malformed lines are still counted (`n_fields != 4`) rather than assumed away.

# %% [markdown]
# ## 2. Page views: mobile, the daily rhythm, and a very long tail

# %%
d = eda("pv_daily").sort_values("date")
fig, ax = plt.subplots(figsize=(9, 3.4))
for col, color, label in (("mobile", viz.BLUE, "mobile (web + apps)"), ("desktop", viz.ORANGE, "desktop")):
    ax.plot(pd.to_datetime(d.date), d[col] / 1e6, color=color)
    ax.annotate(label, (pd.to_datetime(d.date).iloc[-1], d[col].iloc[-1] / 1e6), xytext=(6, 0),
                textcoords="offset points", va="center", fontsize=10, color=viz.INK)
ax.set_ylabel("views per day (millions)")
ax.set_title("English Wikipedia views per day", loc="left")
ax.set_ylim(0)
save(fig, "views_daily")
d["mobile_share"] = (d.mobile / (d.mobile + d.desktop)).round(3)
print(f"mobile share of views: median {d.mobile_share.median():.0%}, range {d.mobile_share.min():.0%}–{d.mobile_share.max():.0%}")
d[["desktop", "mobile"]].describe().round(0)

# %%
h = eda("pv_hist").sort_values("log2_bin")
h["views_low"] = (2.0 ** (h.log2_bin - 1)).where(h.log2_bin > 0, 0).astype("int64")
h["share_page_hours"] = h.page_hours / h.page_hours.sum()
h["share_views"] = h.views / h.views.sum()
fig, ax = plt.subplots(figsize=(9, 3.4))
x = range(len(h))
ax.bar([i - 0.2 for i in x], h.share_page_hours * 100, width=0.38, color=viz.BLUE, label="share of page-hours")
ax.bar([i + 0.2 for i in x], h.share_views * 100, width=0.38, color=viz.ORANGE, label="share of views")
ax.set_xticks(list(x), ["0" if b == 0 else f"{v:,}" for b, v in zip(h.log2_bin, h.views_low)], rotation=45, ha="right", fontsize=9)
ax.set_xlabel("views of a page in one hour (bin starts at)")
ax.set_ylabel("% of total")
cum = h.set_index("views_low").share_views.cumsum()
half = int(cum[cum >= 0.5].index[0]) * 2                 # upper edge of the bin where views pass 50%
one_two = h[h.views_low.isin([1, 2])].share_page_hours.sum()
ax.set_title(f"{one_two:.0%} of page-hours get 1–3 views; half of all views are in page-hours under {half:,} views", loc="left")
ax.legend(loc="upper right")
ax.grid(axis="x", visible=False)
save(fig, "views_per_page_hour")
h[["views_low", "page_hours", "views", "share_page_hours", "share_views"]].round(4)

# %% [markdown]
# Traffic is **skewed** (one sample day, Oct 15). 79% of page-hours get 1–3 views and together carry 23% of
# views. The busiest 0.3% of page-hours (128+ views in the hour) carry about as much: 22%. Views are spread
# fairly evenly across the bins in between, so neither quiet nor busy pages can be ignored.
#
# **What we did:** treating every edit alike (the time-ordered review queue) ignores this. So VandalReach
# weights every edit by its page's traffic, and estimates exposure from **hourly** views, not daily.

# %%
top = eda("pv_top")
odd = eda("pv_odd")
odd_share = odd.groupby("kind").views.sum() / odd.views.sum()
print("share of views by kind of title:\n" + (odd_share.sort_values(ascending=False) * 100).round(2).astype(str).add(" %").to_string())
top.head(12)

# %% [markdown]
# **Outliers:** the most-viewed titles are not articles. `Main_Page`, `Special:Search`, `-` (requests with
# no title) and `Wikipedia:Featured_pictures` sit at the top, far above any article.
#
# **What we did:** incidents and the risk model use article-namespace edits only (namespace 0). Main_Page
# is fully protected, so it never becomes an incident and can't inflate exposure.

# %% [markdown]
# ## 3. Edits: who edits, who gets reverted

# %%
bt = eda("edits_by_type")
bt["revert_rate_pct"] = (bt.revert_rate * 100).round(1)
bt["median_minutes_to_revert"] = (bt.median_secs_to_revert / 60).round(1)
art = bt[bt.namespace == "article"].sort_values("revert_rate_pct")          # highest rate on top
rate = art.set_index("editor_type").revert_rate_pct
ratio = rate.get("temporary", float("nan")) / rate.get("registered", float("nan"))
fig, ax = plt.subplots(figsize=(8.5, 2.8))
ax.barh(art.editor_type, art.revert_rate_pct, height=0.5, color=viz.BLUE)
for y, v, n in zip(art.editor_type, art.revert_rate_pct, art.edits):
    ax.annotate(f"{v:.1f}%  ({n:,} edits)", (v, y), xytext=(5, 0), textcoords="offset points", va="center", fontsize=10)
ax.set_xlabel("% of article edits later reverted")
ax.set_title(f"Temporary-account edits are reverted {ratio:.0f}× as often as registered editors' edits", loc="left")
ax.set_xlim(0, art.revert_rate_pct.max() * 1.4)
ax.grid(axis="y", visible=False)
save(fig, "revert_rate_by_editor")
bt[["namespace", "editor_type", "edits", "revert_rate_pct", "median_minutes_to_revert"]]

# %% [markdown]
# **Surprise:** there are **no IP editors** in this window. Since 2025, English Wikipedia gives logged-out
# editors a *temporary account* (`~2026-12345-67`) instead of showing their IP address. The `ip` category
# that older vandalism research relies on is empty, and its role has passed to `temporary`.
#
# **What we did:** the editor types use the dump's own `event_user_is_temporary` flag, checked before
# `is_anonymous`. The live job uses the `~` name prefix, the same rule in stream form
# (`tests/spark/test_live.py`).

# %%
eh = eda("edit_hist")
piv = eh.pivot_table(index="signed_log2_bytes", columns="is_reverted", values="edits", aggfunc="sum").fillna(0)
piv.columns = ["kept", "reverted"]
share = piv.div(piv.sum())
fig, ax = plt.subplots(figsize=(9, 3.2))
ax.plot(share.index, share.kept * 100, color=viz.BLUE, marker="o", markersize=4)
ax.plot(share.index, share.reverted * 100, color=viz.ORANGE, marker="o", markersize=4)
gap = share.reverted - share.kept                     # label each line where it most clearly leads
for col, label, i in (("kept", "kept edits", gap.idxmin()), ("reverted", "reverted edits", gap[gap.index < 0].idxmax())):
    ax.annotate(label, (i, share.loc[i, col] * 100), xytext=(-8, 8) if col == "reverted" else (0, 9),
                textcoords="offset points", ha="right" if col == "reverted" else "center", fontsize=10)
ticks = [-14, -10, -6, -2, 0, 2, 6, 10, 14]
ax.set_xticks(ticks, [("−" if t < 0 else "+" if t > 0 else "") + (f"{2 ** (abs(t) - 1):,}" if t else "0") for t in ticks], fontsize=9)
ax.set_xlabel("bytes changed by the edit (log scale; left = removed, right = added)")
ax.set_ylabel("% of edits in group")
big = share[share.index <= -10].sum()                  # removed 512 bytes or more
ax.set_title(f"Reverted edits remove 512+ bytes {big.reverted / big.kept:.1f}× as often as kept edits", loc="left")
save(fig, "bytes_changed")
removed = share[share.index < 0].sum()
print(f"edits that remove any text: kept {removed.kept:.0%}, reverted {removed.reverted:.0%}; "
      f"remove 512+ bytes: kept {big.kept:.1%}, reverted {big.reverted:.1%}")

# %% [markdown]
# Small removals are just as common in kept edits (copy-editing), but large removals are much more common
# in reverted ones: blanking.
#
# **What we did:** bytes removed and bytes added go into the risk model as **two separate features**
# (`f_log_removed`, `f_log_added`), not one signed number, so blanking isn't blurred with large additions.

# %%
rh = eda("revert_hist").sort_values("log2_secs")
rh["from_seconds"] = (2.0 ** (rh.log2_secs - 1)).where(rh.log2_secs > 0, 0)
rh["share"] = rh.edits / rh.edits.sum()
fig, ax = plt.subplots(figsize=(9, 3.2))
ax.bar(range(len(rh)), rh.share * 100, width=0.7, color=viz.BLUE)
marks = {60: "1 min", 3600: "1 hour", 86400: "1 day", 604800: "1 week"}
labels = []
for s in rh.from_seconds:
    near = [v for k, v in marks.items() if k / 2 < s <= k]
    labels.append(near[0] if near else "")
ax.set_xticks(range(len(rh)), labels, fontsize=10)
ax.set_xlabel("time from bad edit to revert (log scale)")
ax.set_ylabel("% of reverted edits")
cum = rh.set_index("from_seconds").share.cumsum()
med_from = cum[cum >= 0.5].index[0]                                    # bin holding the median
fmt = lambda s: f"{s / 60:.0f} min" if s < 3600 else (f"{s / 3600:.0f} h" if s < 86400 else f"{s / 86400:.0f} days")  # noqa: E731
ax.set_title(f"{cum[cum.index <= 64].iloc[-1]:.0%} of reverts come within a minute; the median is {fmt(med_from)}–{fmt(2 * med_from)}", loc="left")
ax.grid(axis="x", visible=False)
save(fig, "time_to_revert")
print(f"reverted within ~1 min: {cum[cum.index <= 64].iloc[-1]:.0%}; within ~1 hour: {cum[cum.index <= 4096].iloc[-1]:.0%}; "
      f"within ~1 day: {cum[cum.index <= 131072].iloc[-1]:.0%}")

# %% [markdown]
# **What we did:**
# - **Model label:** the risk model's label is "reverted within **48 hours**". That catches nearly all
#   vandalism reverts and leaves out the slow content disputes in the long right tail.
# - **Live join window:** the stream joins edits to their editors within ±5 minutes, with a 10-minute
#   watermark. A revert can still arrive days later, so the live job stamps it on the queued edit in Atlas
#   rather than holding a days-long join in Spark state.

# %%
ed = eda("editor_top")
ed

# %% [markdown]
# **Outliers:** the busiest accounts are bots, plus a few humans with thousands of edits a day (tool-assisted
# maintenance). Bot edits are excluded from incidents and from the model, both as the bad edit and
# (counted separately) as the revert.

# %% [markdown]
# ## 4. Missing values

# %%
miss = eda("missing")
miss["missing_pct"] = (miss.missing_share * 100).round(2)
miss[miss.missing > 0].sort_values("missing_pct", ascending=False)[["table_name", "column_name", "missing", "rows", "missing_pct"]]

# %% [markdown]
# **Missing by design:**
# - `reverting_rev_id` and `secs_to_revert` are empty for every edit that was never reverted.
# - `user_groups` is empty for temporary accounts.
# - `bad_comment` is empty when the vandal left no edit summary. That's common, and it's a model feature
#   (`f_comment_empty`).
#
# **Actually missing:**
# - A few edits have no byte counts (`bytes_diff`). The model treats those as 0, and they are under 0.5% of rows.
# - Revert comments are missing where the reverting edit falls outside the three downloaded months.
#   Those reverters show as `unknown`.

# %% [markdown]
# ## 5. Incidents and their exposure

# %%
ih = eda("incident_hist").sort_values("log2_views")
ih["from_views"] = (2.0 ** (ih.log2_views - 1)).where(ih.log2_views > 0, 0).astype("int64")
ih["share_incidents"] = ih.incidents / ih.incidents.sum()
ih["share_exposure"] = ih.exposure / ih.exposure.sum()
fig, ax = plt.subplots(figsize=(9, 3.4))
x = range(len(ih))
ax.bar([i - 0.2 for i in x], ih.share_incidents * 100, width=0.38, color=viz.BLUE, label="share of incidents")
ax.bar([i + 0.2 for i in x], ih.share_exposure * 100, width=0.38, color=viz.ORANGE, label="share of exposure")
ax.set_xticks(list(x), ["<1" if b == 0 else f"{v:,}" for b, v in zip(ih.log2_views, ih.from_views)], rotation=45, ha="right", fontsize=9)
ax.set_xlabel("estimated reader views of the bad version (bin starts at)")
ax.set_ylabel("% of total")
ax.set_title("Most incidents are seen by almost nobody; a few are seen by thousands", loc="left")
ax.legend(loc="upper center")
ax.grid(axis="x", visible=False)
save(fig, "exposure_per_incident")
ih[["from_views", "incidents", "exposure", "share_incidents", "share_exposure"]].round(4)

# %%
it = eda("incident_top")
it[["title", "start_ts", "duration_s", "editor_type", "reverter_kind", "exposure_views", "truncated", "bad_comment"]].head(15)

# %% [markdown]
# **Outliers worth reading:** the biggest incidents are on pages in the news, and most of them stayed up
# for days or weeks before someone reverted them. Many are not vandalism: they are reverted good-faith
# edits or content disputes between registered editors. Reverted is not the same as vandalism. The
# findings therefore split out incidents fixed within 48 hours (the patrol window the model is trained
# on), and the AI step labels a sample and checks those labels against what really happened.

# %%
sp = eda("page_spikes")
sp[["title", "date", "views", "prev7_avg", "spike_ratio"]].head(12).round({"prev7_avg": 1, "spike_ratio": 1})

# %% [markdown]
# **Trending pages:** a page can jump to hundreds of times its usual traffic in a day, which is the
# moment vandalism is most visible. (Only days with a full trailing week of data, and only pages that
# already averaged 100+ views a day. Otherwise every page would look like a spike on the first 7 days of
# August.) The live score uses the page's views from **its newest hour**, not a long average, so a page
# that is trending now ranks high even if it was quiet last week.

# %% [markdown]
# ## 6. What surprised us, and what it changed
#
# | Finding | What we changed |
# |---|---|
# | Pageview file names mark the **end** of the hour (proved by matching the REST API exactly) | Every hour is shifted back by 1 h; the day's last hour is read from the next day's file |
# | **No IP editors**: temporary accounts replaced them | Editor types use the temporary-account flag in batch and the `~` prefix live |
# | Traffic is extremely skewed: a few pages get most views | Exposure is computed per page per hour, and the queue is ranked by risk × traffic |
# | Reverts are bimodal: seconds (bots) vs hours (people) | Label = reverted within 48 h; revert outcomes are stamped in Atlas, not held in Spark state |
# | Reverted edits remove text much more often | Bytes removed and added are separate model features |
# | Pageview files publish 3–8+ h late | Live traffic = newest available hour; the model trains on views 3 h before the edit |
# | The top "pages" are not articles (Main_Page, Special:Search) | Incidents and the model are article-namespace only |

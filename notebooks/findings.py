# %% [markdown]
# # WikiWatch: findings
#
# Four questions, each answered from the three-month gold tables with the SQL in `sql/findings/`.
# The dashboard and the deck use the same queries.
#
# 1. How many reader views did reverted edits get?
# 2. Where is that exposure concentrated?
# 3. If patrollers review only a few percent of edits, how much exposure do they reach by ranking edits on
#    **risk × traffic** instead of time?
# 4. How good is the risk model, and does the same number come out of SQL and MQL?

# %%
import json
import os
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path.cwd()
sys.path.insert(0, str(ROOT / "src"))
from wikiwatch import findings, viz  # noqa: E402

viz.mpl_style()
LAKE = Path(os.environ.get("LAKE", ROOT / "data" / "lake_full"))
FIG = ROOT / "docs" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
con = findings.connect(str(LAKE))
q = lambda name: findings.run(con, name)  # noqa: E731
pd.set_option("display.width", 160, "display.max_colwidth", 70)


def save(fig, name):
    fig.savefig(FIG / f"findings_{name}.png")
    plt.show()


print("lake:", LAKE.name)

# %% [markdown]
# ## 1. How many reader views did reverted edits get?

# %%
h = q("q1_headline").iloc[0]
daily = q("q5_daily")
days = len(daily)
print(f"{h.exposure_views / 1e6:,.1f} million reader views of versions that were later reverted, over {days} days")
print(f"= {h.exposure_views / days:,.0f} views a day; 1 in {h.one_in_n_views:,.0f} English Wikipedia page views")
print(f"{int(h.incidents):,} incidents (stretches of bad edits undone by one revert); median time to revert {h.median_revert_s / 60:.0f} min")
q("q1_headline")

# %%
fig, ax = plt.subplots(figsize=(9, 3.2))
ax.plot(pd.to_datetime(daily.date), daily.exposure_views / 1e3, color=viz.BLUE)
peak = daily.loc[daily.exposure_views.idxmax()]
ax.annotate(f"peak {peak.exposure_views / 1e3:,.0f}K on {pd.to_datetime(peak.date):%b %-d}",
            (pd.to_datetime(peak.date), peak.exposure_views / 1e3), xytext=(8, 0), textcoords="offset points", va="center")
ax.set_ylabel("views of reverted versions (thousands)")
ax.set_ylim(0)
ax.set_title("Reader views of reverted versions, per day", loc="left")
save(fig, "exposure_daily")
daily.describe().round(1)

# %% [markdown]
# ## 2. Where is it concentrated?

# %%
conc = q("q2_concentration")
at = lambda pct: conc.loc[(conc.pct_of_incidents - pct).abs().idxmin(), "pct_of_exposure"]  # noqa: E731
fig, ax = plt.subplots(figsize=(6.2, 4.2))
ax.plot([0, 100], [0, 100], color=viz.AXIS, linewidth=1)
ax.plot(conc.pct_of_incidents, conc.pct_of_exposure, color=viz.BLUE)
for pct in (1, 10):
    ax.plot([pct], [at(pct)], "o", color=viz.BLUE, markersize=7, markeredgecolor=viz.SURFACE, markeredgewidth=2)
    ax.annotate(f"top {pct}% of incidents: {at(pct):.0f}% of exposure", (pct, at(pct)), xytext=(10, -12),
                textcoords="offset points")
ax.annotate("if every incident were seen equally", (60, 60), xytext=(4, -14), textcoords="offset points",
            color=viz.INK_2, fontsize=9, rotation=33)
ax.set_xlabel("% of incidents, most-seen first")
ax.set_ylabel("% of all exposure")
ax.set_title(f"The top 1% of incidents hold {at(1):.0f}% of all exposure", loc="left")
save(fig, "concentration")

# %%
dec = q("q3_revert_speed_by_traffic")
fig, axes = plt.subplots(1, 2, figsize=(11, 3.4))
ax = axes[0]
ax.bar(dec.traffic_decile, dec.pct_of_exposure, width=0.6, color=viz.BLUE)
top = dec.iloc[-1]
ax.annotate(f"{top.pct_of_exposure:.0f}%", (top.traffic_decile, top.pct_of_exposure), xytext=(0, 4),
            textcoords="offset points", ha="center")
ax.set_xticks(dec.traffic_decile)
ax.set_xlabel("page traffic decile (10 = most-read tenth)")
ax.set_ylabel("% of all exposure")
ax.set_title("Exposure sits on the most-read pages", loc="left")
ax.grid(axis="x", visible=False)
ax = axes[1]
ax.bar(dec.traffic_decile, dec.median_minutes, width=0.6, color=viz.BLUE)
ax.set_yscale("log")
ax.set_xticks(dec.traffic_decile)
ax.set_xlabel("page traffic decile")
ax.set_ylabel("median minutes to revert (log)")
ax.set_title("…even though busy pages are fixed faster", loc="left")
ax.grid(axis="x", visible=False)
save(fig, "by_traffic_decile")
dec

# %% [markdown]
# Busy pages *are* patrolled faster, with a median of minutes against hours or days for obscure pages.
# They still carry most of the exposure, because even a few minutes on a page read thousands of times an
# hour adds up. Speed alone is not enough. The **order** in which edits get looked at is what matters.

# %% [markdown]
# ## 3. Review only 5% of edits: which 5%?
#
# Same October edits, four orderings. The model was trained on August–September and never saw October.
# The y-axis is the share of all exposure that sits on the edits reviewed. It's an upper bound on what
# reviewing them could prevent: a revert at review time stops exposure from then on, not retroactively.

# %%
cap = q("q4_capture_curves")
at5 = cap[(cap.pct_reviewed - 5).abs() < 0.3].groupby("strategy").pct_exposure_captured.max()
fig, ax = plt.subplots(figsize=(9, 4.6))
ax.axvline(5, color=viz.AXIS, linewidth=1)
for s in viz.STRATEGY_ORDER:
    c = cap[(cap.strategy == s) & (cap.pct_reviewed <= 25)]
    ax.plot(c.pct_reviewed, c.pct_exposure_captured, color=viz.STRATEGY[s],
            linewidth=1.2 if s.startswith("perfect") else 2)
    if s in at5:
        ax.plot([5], [at5[s]], "o", color=viz.STRATEGY[s], markersize=7, markeredgecolor=viz.SURFACE, markeredgewidth=2)
        top = s.startswith("perfect")
        ax.annotate(f"{s.replace(' x ', ' × ')}: {at5[s]:.0f}%", (5, at5[s]), xytext=(9, -11 if top else 0),
                    textcoords="offset points", va="top" if top else "center",
                    bbox=dict(boxstyle="round,pad=0.25", fc=viz.SURFACE, ec="none"))   # readable over the lines
ax.set_xlim(0, 25)
ax.set_ylim(0, 105)
ax.set_xlabel("% of October edits reviewed, highest-ranked first")
ax.set_ylabel("% of reader exposure on those edits")
gain = at5.get("risk x traffic", float("nan")) / at5.get("time order (today)", float("nan"))
ax.set_title(f"At a 5% review budget, risk × traffic reaches {at5.get('risk x traffic', float('nan')):.0f}% of exposure, "
             f"{gain:.0f}× time order", loc="left")
save(fig, "capture_curves")
at5.reindex(viz.STRATEGY_ORDER).round(1).to_frame("% of exposure at a 5% budget")

# %% [markdown]
# **Reading it:**
# - **time order** is today's queue. It reaches about as much exposure as it reviews edits (5% → ~5%).
# - **model risk** alone finds edits that get reverted, but many of them are on pages nobody reads.
# - **risk × traffic** finds the reverted edits that readers actually see.
# - **perfect** needs hindsight. The gap between it and risk × traffic is what a better model could still win.

# %% [markdown]
# ## 4. The risk model, and the same number two ways

# %%
rep_files = sorted((LAKE / "models" / "risk_report").glob("part-*"))
if rep_files:
    rep = json.loads(rep_files[0].read_text().strip())
    print("split:", rep["split"], "| chosen:", rep["chosen"], "| train rows:", f"{rep['train_rows']:,}", "| test rows:", rep["test_rows"])
    print(pd.DataFrame({m: rep[m] for m in ("logistic_regression", "gradient_boosted_trees")}).drop("weights_per_sd", errors="ignore").T)
    w = pd.Series(rep["logistic_regression"]["weights_per_sd"]).sort_values()
    nice = {"f_temporary": "temporary account", "f_newcomer": "newcomer (≤10 edits)", "f_log_edits": "edits so far (log)",
            "f_log_age_days": "account age (log)", "f_log_added": "bytes added (log)", "f_log_removed": "bytes removed (log)",
            "f_log_page_bytes": "page size (log)", "f_minor": "marked minor", "f_comment_empty": "no edit summary",
            "f_comment_section_only": "summary is just a section name", "f_log_views_lag3h": "page views 3 h earlier (log)"}
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.barh([nice.get(k, k) for k in w.index], w.values, height=0.55, color=[viz.BLUE if v < 0 else "#ec4647" for v in w.values])
    ax.axvline(0, color=viz.AXIS, linewidth=1)
    ax.set_xlabel("logistic-regression weight per standard deviation (− = less likely reverted, + = more)")
    ax.set_title("What makes an edit likely to be reverted", loc="left")
    ax.grid(axis="y", visible=False)
    save(fig, "model_weights")
else:
    print("no model report under", LAKE / "models")

# %%
if os.environ.get("MDB_URI"):
    findings.ask_twice(con)
else:
    print("source env.sh before building this notebook to run the SQL vs MQL check")

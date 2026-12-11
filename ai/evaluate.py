#!/usr/bin/env python3
"""Check the three automated judges against what really happened to live edits.

First replay the recording through the stream job. Traffic is one fixed hour, the last before the live
recording (data/eval_traffic holds 20261130-18.tsv from the traffic refresher, plus its latest.json):
  spark/run_local.sh spark-submit --driver-memory 6g /work/spark/stream_job.py --landing /work/data/archive \
    --traffic /work/data/eval_traffic --model /work/data/lake_full/models/risk --out /work/data/stream_eval \
    --available-now --no-atlas --max-files 300
Then:
  .venv/bin/python ai/evaluate.py sample   --stream data/stream_eval --out data/ai    # settled edits -> sample.jsonl
  .venv/bin/python ai/evaluate.py liftwing --out data/ai                               # Wikimedia's model on the sample
  python3 ai/fetch_diffs.py --in data/ai/sample.jsonl --out data/ai/diffs.jsonl
  python3 ai/label_edits.py --in data/ai/diffs.jsonl --out data/ai/claude_labels.jsonl  # Claude Code, headless
  .venv/bin/python ai/evaluate.py report   --stream data/stream_eval --out data/ai     # -> docs/runs/ai_checks.json

Ground truth: an edit counts as reverted if Wikipedia tagged it `mw-reverted` within 48 hours (seen on the
revision-tags-change stream). Only edits at least 48 h older than the end of the recording are "settled".
The model, Lift Wing and Claude never see the outcome.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LIFTWING = "https://api.wikimedia.org/service/lw/inference/v1/models/revertrisk-language-agnostic:predict"
UA = "VandalReach/0.1 (https://github.com/jennylee0218/vandalreach; student research project) python-urllib"
SETTLE_H = 48


def settled(stream: Path) -> pd.DataFrame:
    con = duckdb.connect()
    return con.sql(f"""
      WITH e AS (SELECT * FROM read_parquet('{stream}/edits_scored/*/*.parquet')
                 QUALIFY row_number() OVER (PARTITION BY rev_id ORDER BY scored_at) = 1),
           r AS (SELECT rev_id, min(reverted_at) AS reverted_at FROM read_parquet('{stream}/reverts/*/*.parquet') GROUP BY 1),
           horizon AS (SELECT max(reverted_at) AS seen_until FROM r)
      SELECT e.*, r.reverted_at,
             coalesce(epoch(r.reverted_at) - epoch(e.ts) <= {SETTLE_H} * 3600, false) AS reverted_48h
      FROM e LEFT JOIN r USING (rev_id), horizon
      WHERE e.ts <= horizon.seen_until - INTERVAL {SETTLE_H} HOURS""").df()


def auc(score: pd.Series, y: pd.Series) -> float:
    """Area under the ROC curve = P(random reverted edit scores above random kept edit) (Mann-Whitney)."""
    r = score.rank()
    n1, n0 = int(y.sum()), int((~y).sum())
    return float((r[y].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)) if n1 and n0 else float("nan")


def precision_at(score: pd.Series, y: pd.Series, frac: float) -> float:
    k = max(1, int(len(score) * frac))
    return float(y.loc[score.sort_values(ascending=False).index[:k]].mean())


def cmd_sample(a) -> None:
    df = settled(a.stream)
    rev = df[df.reverted_48h].sample(n=min(a.n // 2, int(df.reverted_48h.sum())), random_state=32030)
    kept = df[~df.reverted_48h].sample(n=a.n - len(rev), random_state=32030)
    s = pd.concat([rev, kept]).sample(frac=1, random_state=32030)
    cols = ["rev_id", "title", "editor_type", "bytes_diff", "comment", "p_revert", "views_per_hour", "reverted_48h"]
    a.out.mkdir(parents=True, exist_ok=True)
    s[cols].to_json(a.out / "sample.jsonl", orient="records", lines=True)
    print(json.dumps({"settled_edits": len(df), "reverted_48h": int(df.reverted_48h.sum()), "sample": len(s),
                      "sample_reverted": int(s.reverted_48h.sum())}))


def cmd_liftwing(a) -> None:
    out = a.out / "liftwing.jsonl"
    done = {json.loads(l)["rev_id"] for l in out.open()} if out.exists() else set()
    rows = [json.loads(l) for l in (a.out / "sample.jsonl").open()]
    with out.open("a") as f:
        for r in rows:
            if r["rev_id"] in done:
                continue
            body = json.dumps({"rev_id": int(r["rev_id"]), "lang": "en"}).encode()
            req = urllib.request.Request(LIFTWING, data=body, headers={"User-Agent": UA, "Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=15) as resp:
                    p = float(json.load(resp)["output"]["probabilities"]["true"])
            except Exception as e:  # noqa: BLE001
                p = None
                print(json.dumps({"rev_id": r["rev_id"], "error": str(e)[:100]}), flush=True)
            f.write(json.dumps({"rev_id": r["rev_id"], "liftwing_p": p}) + "\n")
            time.sleep(0.5)
    print("lift wing scores:", sum(1 for _ in out.open()))


def cmd_report(a) -> None:
    df = settled(a.stream)
    y = df.reverted_48h.astype(bool)
    live = {"settled_edits": len(df), "reverted_48h": int(y.sum()), "base_rate": round(float(y.mean()), 4),
            "model_auc": round(auc(df.p_revert, y), 4),
            "model_precision_top5pct": round(precision_at(df.p_revert, y, 0.05), 4),
            "window": [str(df.ts.min()), str(df.ts.max())]}
    s = pd.read_json(a.out / "sample.jsonl", lines=True)
    lw = pd.read_json(a.out / "liftwing.jsonl", lines=True) if (a.out / "liftwing.jsonl").exists() else pd.DataFrame(columns=["rev_id", "liftwing_p"])
    cl = pd.read_json(a.out / "claude_labels.jsonl", lines=True) if (a.out / "claude_labels.jsonl").exists() else pd.DataFrame(columns=["rev_id", "label", "confidence", "reason"])
    dif = pd.read_json(a.out / "diffs.jsonl", lines=True)[["rev_id", "available", "removed", "added"]] if (a.out / "diffs.jsonl").exists() else None
    # the sample is fixed by rev_id; the model's scores come from the latest replay (a retrained model
    # re-scores the same edits without re-sampling, re-fetching diffs or re-labelling)
    s = s.drop(columns=["p_revert"]).merge(df[["rev_id", "p_revert"]], on="rev_id", how="left")
    m = s.merge(lw, on="rev_id", how="left").merge(cl[["rev_id", "label", "confidence", "reason"]], on="rev_id", how="left")
    if dif is not None:
        m = m.merge(dif, on="rev_id", how="left")
    yy = m.reverted_48h.astype(bool)
    has_lw = m.liftwing_p.notna()
    sample = {"n": len(m), "reverted": int(yy.sum()),
              "model_auc": round(auc(m.p_revert, yy), 4),
              "liftwing_scored": int(has_lw.sum()),
              "liftwing_auc": round(auc(m.liftwing_p[has_lw], yy[has_lw]), 4) if has_lw.any() else None}
    if m.label.notna().any():
        lab = m[m.label.notna()]
        ct = pd.crosstab(lab.label, lab.reverted_48h.map({True: "reverted", False: "kept"}))
        vand = lab.label == "vandalism"
        sample.update({
            "claude_labelled": len(lab),
            "claude_crosstab": ct.to_dict(),
            "claude_vandalism_precision": round(float(lab.reverted_48h[vand].mean()), 4) if vand.any() else None,
            "claude_vandalism_recall": round(float(vand[lab.reverted_48h.astype(bool)].mean()), 4),
            "claude_vs_liftwing_agree": round(float(((lab.liftwing_p >= 0.5) == vand)[lab.liftwing_p.notna()].mean()), 4)
            if lab.liftwing_p.notna().any() else None,
        })
        # disagreements for a human to read: Claude says vandalism but kept, or good_faith but reverted
        dis = lab[(vand & ~lab.reverted_48h.astype(bool)) | ((lab.label == "good_faith") & lab.reverted_48h.astype(bool))]
        lines = ["# Claude vs reality: disagreements to read by hand\n",
                 "Each row: Claude's label, what happened (reverted within 48 h or kept), Lift Wing's score, and the diff.\n"]
        for _, r in dis.head(40).iterrows():
            lines.append(f"\n## {r.title} ({r.editor_type}, {r.bytes_diff:+} bytes): Claude **{r.label}** {r.confidence:.2f}, "
                         f"really **{'reverted' if r.reverted_48h else 'kept'}**, Lift Wing {r.liftwing_p if pd.notna(r.liftwing_p) else 'n/a'}\n")
            lines.append(f"- Claude: {r.reason}\n- summary: `{(r.comment or '')[:120]}`\n- diff: https://en.wikipedia.org/w/index.php?diff={r.rev_id}\n")
            if dif is not None and isinstance(r.get("removed"), str):
                lines.append(f"- removed: `{r.removed[:200]}`\n- added: `{(r.added or '')[:200]}`\n")
        (ROOT / "docs" / "ai_disagreements.md").write_text("".join(lines))
    report = {"live_model_check": live, "sample_checks": sample}
    (ROOT / "docs" / "runs" / "ai_checks.json").write_text(json.dumps(report, indent=1, default=str))
    print(json.dumps(report, indent=1, default=str))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["sample", "liftwing", "report"])
    ap.add_argument("--stream", type=Path, default=ROOT / "data" / "stream_eval")
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "ai")
    ap.add_argument("--n", type=int, default=300)
    a = ap.parse_args(argv)
    {"sample": cmd_sample, "liftwing": cmd_liftwing, "report": cmd_report}[a.cmd](a)
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env bash
# The three-month run on Dataproc, start to finish: cluster -> batch -> EDA profiles -> model -> delete.
# The cluster is deleted even if a step fails (trap), so a failed night never keeps billing.
#   infra/full_run.sh                     2026-08-01 .. 2026-10-31, train Aug-Sep, test October
# Timings go to docs/runs/full_run.json (raw logs stay local: they can contain account emails).
set -euo pipefail
cd "$(dirname "$0")/.."; source infra/config.sh
START="${START:-2026-08-01}"; END="${END:-2026-10-31}"; TEST_FROM="${TEST_FROM:-2026-10-01}"
LAKE="gs://$BUCKET/lake"; RAW="gs://$BUCKET/raw"; LOG=docs/runs; mkdir -p "$LOG"
trap 'infra/dataproc.sh delete >/dev/null 2>&1 || true; echo "[full_run] cluster deleted"' EXIT
stamp() { date -u +%FT%TZ; }
t0=$(date +%s); infra/dataproc.sh create > "$LOG/full_create.log" 2>&1; T_CREATE=$(( $(date +%s) - t0 ))
echo "[full_run] $(stamp) cluster up (${T_CREATE} s)"
t0=$(date +%s); infra/dataproc.sh submit "$START" "$END" > "$LOG/full_batch.log" 2>&1; T_BATCH=$(( $(date +%s) - t0 ))
echo "[full_run] $(stamp) batch done (${T_BATCH} s)"
t0=$(date +%s); infra/dataproc.sh job spark/eda_job.py --lake "$LAKE" --raw "$RAW" --sample-day 2026-10-15 > "$LOG/full_eda.log" 2>&1; T_EDA=$(( $(date +%s) - t0 ))
echo "[full_run] $(stamp) eda done (${T_EDA} s)"
t0=$(date +%s); infra/dataproc.sh job spark/train_model.py --lake "$LAKE" --test-from "$TEST_FROM" > "$LOG/full_train.log" 2>&1; T_TRAIN=$(( $(date +%s) - t0 ))
echo "[full_run] $(stamp) model done (${T_TRAIN} s)"
python3 - "$LOG" "$T_CREATE" "$T_BATCH" "$T_EDA" "$T_TRAIN" <<'PY'
import json, re, sys
log, create, batch, eda, train = sys.argv[1], *map(int, sys.argv[2:])
def grab(path, key):
    for line in open(path):
        if key in line:
            return json.loads(line.split(key, 1)[1])
out = {"window": [__import__("os").environ.get("START", "2026-08-01"), __import__("os").environ.get("END", "2026-10-31")],
       "cluster": "Dataproc 2.2, 1 x n2-standard-4 + 3 x n2-standard-8 (28 vCPU)",
       "wall_seconds": {"create": create, "batch": batch, "eda": eda, "train": train},
       "batch_stage_seconds": grab(f"{log}/full_batch.log", "[wikiwatch] timings "),
       "model": grab(f"{log}/full_train.log", "[wikiwatch] model report ")}
open(f"{log}/full_run.json", "w").write(json.dumps(out, indent=2))
print(json.dumps(out["wall_seconds"]))
PY

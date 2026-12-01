#!/bin/bash
# Boot script for the one-off download VM (runs as root on every boot; the download resumes).
# Downloads the dumps to the local disk with ingest/fetch_dumps.py, mirrors them to GCS every
# 10 minutes and once more at the end, then powers the VM off. infra/fetch_vm.sh deletes it.
set -uo pipefail
md() { curl -sf -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"; }
BUCKET="$(md bucket)"; MONTHS="$(md months)"
WORK=/var/wikiwatch; mkdir -p "$WORK/raw"; cd "$WORK"
md fetch-script > fetch_dumps.py
LOG="$WORK/fetch.log"

mirror() {
  gcloud storage rsync -r "$WORK/raw" "gs://$BUCKET/raw" --exclude='.*\.part$' --quiet >> "$WORK/rsync.log" 2>&1
  gcloud storage cp "$LOG" "gs://$BUCKET/logs/fetch.log" --quiet >/dev/null 2>&1
}
( while sleep 600; do mirror; done ) &
TICKER=$!

# shellcheck disable=SC2086  # MONTHS is a space-separated list on purpose
python3 fetch_dumps.py --out "$WORK/raw" --months $MONTHS --workers 3 >> "$LOG" 2>&1
status=$?
kill "$TICKER" 2>/dev/null
echo "{\"event\": \"fetch_exit\", \"status\": $status}" >> "$LOG"
mirror
gcloud storage cp "$WORK/raw/fetch_summary.json" "gs://$BUCKET/logs/fetch_summary.json" --quiet
[ "$status" -eq 0 ] && echo "ok $(date -u +%FT%TZ)" | gcloud storage cp - "gs://$BUCKET/logs/DONE" --quiet
shutdown -h now

#!/usr/bin/env bash
# Always-on VM that records English Wikipedia's live edits and reverts into GCS (stream/).
#   infra/collector_vm.sh create    start it (backfills from $SINCE, then follows live)
#   infra/collector_vm.sh status    VM state + the collector's own status file
#   infra/collector_vm.sh log       last lines of the collector log
#   infra/collector_vm.sh delete    delete it (after the final submission)
# Cost: e2-micro + 30 GB standard disk are in the free tier; the external IPv4 is ~$0.005/h.
set -euo pipefail
cd "$(dirname "$0")/.."; source infra/config.sh
COLLECTOR_VM="${COLLECTOR_VM:-wikiwatch-collector}"
SINCE="${SINCE:-2026-11-24T00:00:00Z}"

case "${1:-}" in
  create)
    gcloud compute instances create "$COLLECTOR_VM" --project "$PROJECT" --zone "$ZONE" \
      --machine-type e2-micro --image-family debian-12 --image-project debian-cloud \
      --boot-disk-size 30GB --boot-disk-type pd-standard \
      --scopes storage-rw --labels app=wikiwatch,job=collector \
      --metadata "bucket=$BUCKET,since=$SINCE" \
      --metadata-from-file startup-script=infra/collector_vm_startup.sh,collector-script=ingest/stream_collector.py,sync-script=infra/collector_sync.sh
    ;;
  status)
    gcloud compute instances list --project "$PROJECT" --filter "name=$COLLECTOR_VM" --format 'table(name,status)'
    gcloud storage cat "gs://$BUCKET/stream_status/_status.json" 2>/dev/null || echo "no status in GCS yet (first copy within ~10 min)"
    ;;
  log)
    gcloud storage cat "gs://$BUCKET/stream_status/collector.log" 2>/dev/null | tail -n 20
    ;;
  delete)
    gcloud compute instances delete "$COLLECTOR_VM" --project "$PROJECT" --zone "$ZONE" --quiet
    ;;
  *) sed -n '2,8p' "$0"; exit 1 ;;
esac

#!/usr/bin/env bash
# One-off VM that copies the Wikimedia dumps into GCS (the laptop has no room for ~107 GB).
#   infra/fetch_vm.sh bucket    create the data bucket (once)
#   infra/fetch_vm.sh create    start the download VM (auto-deleted after 12 h as a safety net)
#   infra/fetch_vm.sh status    VM state + progress from the log in GCS
#   infra/fetch_vm.sh delete    delete the VM once logs/DONE exists
# Cost: e2-standard-2 ~$0.07/h + 160 GB balanced disk ~$0.02/h, for ~2-4 h. GCS ~$0.02/GB-month.
set -euo pipefail
cd "$(dirname "$0")/.."; source infra/config.sh

case "${1:-}" in
  bucket)
    gcloud storage buckets create "gs://$BUCKET" --project "$PROJECT" --location "$REGION" \
      --default-storage-class STANDARD --uniform-bucket-level-access --public-access-prevention
    ;;
  create)
    gcloud compute instances create "$FETCH_VM" --project "$PROJECT" --zone "$ZONE" \
      --machine-type e2-standard-2 --image-family debian-12 --image-project debian-cloud \
      --boot-disk-size 160GB --boot-disk-type pd-balanced \
      --scopes storage-rw --labels app=wikiwatch,job=fetch \
      --max-run-duration 12h --instance-termination-action DELETE \
      --metadata "bucket=$BUCKET,months=$MONTHS" \
      --metadata-from-file startup-script=infra/fetch_vm_startup.sh,fetch-script=ingest/fetch_dumps.py
    ;;
  status)
    gcloud compute instances list --project "$PROJECT" --filter "name=$FETCH_VM" \
      --format 'table(name,status,creationTimestamp.date("%H:%M"))'
    gcloud storage cat "gs://$BUCKET/logs/fetch.log" 2>/dev/null | grep -v '"status": "retry"' | tail -n 2 || echo "no log in GCS yet (first copy after ~10 min)"
    echo "retries so far: $(gcloud storage cat "gs://$BUCKET/logs/fetch.log" 2>/dev/null | grep -c '"status": "retry"' || true)"
    gcloud storage ls "gs://$BUCKET/logs/DONE" >/dev/null 2>&1 && echo "DONE marker present"
    ;;
  delete)
    gcloud compute instances delete "$FETCH_VM" --project "$PROJECT" --zone "$ZONE" --quiet
    ;;
  *) sed -n '2,8p' "$0"; exit 1 ;;
esac

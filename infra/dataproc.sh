#!/usr/bin/env bash
# Spark on Dataproc for the batch job (the three months don't fit on one laptop: ~380 GB uncompressed).
#   infra/dataproc.sh create                     1 x n2-standard-4 master + 3 x n2-standard-8 workers = 28 vCPUs
#                                                (quota is 32); deletes itself after 30 idle minutes
#   infra/dataproc.sh submit START END [STAGES]  e.g. 2026-10-15 2026-10-15        (one-day smoke test)
#                                                     2026-08-01 2026-10-31        (the real run)
#   infra/dataproc.sh job SCRIPT ARGS...         any other Spark script (EDA, model training)
#   infra/dataproc.sh ui                         Spark History Server + YARN links (component gateway)
#   infra/dataproc.sh delete
# Cost while the cluster exists: ~$1.70/h (VMs ~$1.36 + Dataproc fee $0.28 + disks ~$0.09).
# Standard disks: balanced ones count against the 500 GB SSD quota. 500 GB per worker gives
# ~60 MB/s of disk throughput each for shuffle files (standard disks scale with size).
set -euo pipefail
cd "$(dirname "$0")/.."; source infra/config.sh
CLUSTER="${DATAPROC_CLUSTER:-wikiwatch-spark}"

case "${1:-}" in
  create)
    gcloud dataproc clusters create "$CLUSTER" --project "$PROJECT" --region "$REGION" --zone "$ZONE" \
      --image-version 2.2-debian12 \
      --master-machine-type n2-standard-4 --master-boot-disk-type pd-standard --master-boot-disk-size 100 \
      --num-workers 3 --worker-machine-type n2-standard-8 \
      --worker-boot-disk-type pd-standard --worker-boot-disk-size 500 \
      --bucket "$BUCKET" --temp-bucket "$BUCKET" \
      --enable-component-gateway --max-idle 30m --labels app=wikiwatch \
      --properties "spark:spark.sql.session.timeZone=UTC"
    ;;
  submit)
    START="$2"; END="$3"; STAGES="${4:-silver,gold}"
    mkdir -p build && rm -f build/wikiwatch.zip
    (cd src && zip -qr ../build/wikiwatch.zip wikiwatch -x '*__pycache__*')
    gcloud dataproc jobs submit pyspark spark/batch_job.py --project "$PROJECT" --region "$REGION" \
      --cluster "$CLUSTER" --py-files build/wikiwatch.zip --labels app=wikiwatch \
      --properties "spark.sql.session.timeZone=UTC,spark.driver.memory=8g,spark.driver.maxResultSize=2g,spark.sql.adaptive.coalescePartitions.initialPartitionNum=800" \
      -- --raw "gs://$BUCKET/raw" --lake "gs://$BUCKET/lake" --start "$START" --end "$END" --stages "$STAGES"
    ;;
  job)
    # any other Spark script: infra/dataproc.sh job spark/eda_job.py --lake gs://... --raw gs://...
    SCRIPT="$2"; shift 2
    mkdir -p build && rm -f build/wikiwatch.zip
    (cd src && zip -qr ../build/wikiwatch.zip wikiwatch -x '*__pycache__*')
    gcloud dataproc jobs submit pyspark "$SCRIPT" --project "$PROJECT" --region "$REGION" \
      --cluster "$CLUSTER" --py-files build/wikiwatch.zip --labels app=wikiwatch \
      --properties "spark.sql.session.timeZone=UTC,spark.driver.memory=8g" -- "$@"
    ;;
  ui)
    gcloud dataproc clusters describe "$CLUSTER" --project "$PROJECT" --region "$REGION" \
      --format 'yaml(config.endpointConfig.httpPorts)'
    ;;
  delete)
    gcloud dataproc clusters delete "$CLUSTER" --project "$PROJECT" --region "$REGION" --quiet
    ;;
  *) sed -n '2,9p' "$0"; exit 1 ;;
esac

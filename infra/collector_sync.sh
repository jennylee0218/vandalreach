#!/bin/bash
# Runs on the collector VM: mirror closed stream files and the status to GCS every 10 minutes.
# Hidden files (.<name>.tmp) are still being written, so they are excluded.
BUCKET="$1"
while true; do
  gcloud storage rsync -r /var/wikiwatch/stream "gs://$BUCKET/stream" --exclude='(^|.*/)\..*' --quiet
  gcloud storage cp /var/wikiwatch/stream/_status.json /var/wikiwatch/collector.log \
    "gs://$BUCKET/stream_status/" --quiet
  sleep 600
done

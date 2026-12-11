#!/bin/bash
# Boot script for the always-on collector VM (e2-micro, free tier). Idempotent: safe on every boot.
# Installs two systemd services:
#   wikiwatch-collector  ingest/stream_collector.py, restarted if it ever exits
#   wikiwatch-sync       infra/collector_sync.sh: closed files + status to GCS every 10 minutes
set -euo pipefail
md() { curl -sf -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"; }
BUCKET="$(md bucket)"; SINCE="$(md since)"
id -u wikiwatch >/dev/null 2>&1 || useradd --system --create-home --shell /usr/sbin/nologin wikiwatch
mkdir -p /opt/wikiwatch /var/wikiwatch/stream
md collector-script > /opt/wikiwatch/stream_collector.py
md sync-script > /opt/wikiwatch/sync.sh
chmod +x /opt/wikiwatch/sync.sh
chown -R wikiwatch: /var/wikiwatch

cat > /etc/systemd/system/wikiwatch-collector.service <<UNIT
[Unit]
Description=VandalReach EventStreams collector
After=network-online.target
Wants=network-online.target
[Service]
User=wikiwatch
ExecStart=/usr/bin/python3 /opt/wikiwatch/stream_collector.py --out /var/wikiwatch/stream --rotate 600 --gzip --since ${SINCE}
Restart=always
RestartSec=15
StandardOutput=append:/var/wikiwatch/collector.log
StandardError=append:/var/wikiwatch/collector.log
[Install]
WantedBy=multi-user.target
UNIT

cat > /etc/systemd/system/wikiwatch-sync.service <<UNIT
[Unit]
Description=VandalReach: mirror collected files to GCS every 10 minutes
After=network-online.target
[Service]
ExecStart=/opt/wikiwatch/sync.sh ${BUCKET}
Restart=always
RestartSec=30
[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable --now wikiwatch-collector.service wikiwatch-sync.service

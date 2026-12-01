#!/usr/bin/env bash
# Run a command in local Spark (Docker image wikiwatch-spark:1), with the repo mounted at /work.
# Runs as the image's own spark user (uid 185): an arbitrary host uid has no /etc/passwd entry and
# Hadoop's UserGroupInformation fails at startup. Docker Desktop maps file ownership back to you.
#   spark/run_local.sh spark-submit --driver-memory 6g /work/spark/batch_job.py --raw ... --lake ...
#   spark/run_local.sh python3 -m pytest -q /work/tests/spark
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${IMAGE:-wikiwatch-spark:1}"
docker image inspect "$IMAGE" >/dev/null 2>&1 || docker build -q -t "$IMAGE" "$ROOT/spark" >/dev/null
TTY=(); [ -t 0 ] && TTY=(-it)
exec docker run --rm ${TTY[@]+"${TTY[@]}"} \
  -v "$ROOT:/work" -w /work \
  -e HOME=/tmp -e PYTHONDONTWRITEBYTECODE=1 \
  -e PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/work/src \
  -e SPARK_LOCAL_IP=127.0.0.1 -e SPARK_LOCAL_DIRS=/tmp/spark-local \
  -e PATH=/opt/spark/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
  ${DOCKER_ARGS:-} "$IMAGE" "$@"

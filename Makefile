# VandalReach: one command per step. Spark runs in Docker (spark/run_local.sh) or on Dataproc (infra/).
# Secrets: `infra/atlas_setup.sh` writes env.sh (gitignored); targets that touch Atlas source it.
SHELL := /bin/bash
PY    := .venv/bin/python
SPARK := spark/run_local.sh spark-submit --master 'local[8]' --driver-memory 6g --conf spark.ui.showConsoleProgress=false
LAKE  ?= data/lake_full
ENV   := source env.sh &&

.PHONY: help venv test sample sample-data cloud-download cloud-run pull atlas findings checks notebooks dashboard live-fresh live replay clean-cloud

help:            ## list targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*## /\t/' | expand -t 18

venv:            ## laptop tools (DuckDB, pymongo, Streamlit, notebooks) into .venv
	../.venv/bin/uv venv -q --python 3.11 .venv 2>/dev/null || uv venv -q --python 3.11 .venv
	../.venv/bin/uv pip install -q --python $(PY) -r requirements.txt 2>/dev/null || uv pip install -q --python $(PY) -r requirements.txt

test:            ## every test: laptop subset in .venv, everything (incl. Spark) in Docker
	$(PY) -m pytest -q tests
	spark/run_local.sh python3 -m pytest -q -p no:cacheprovider tests

sample-data:     ## download the one-day sample (2026-10-15, 1.7 GB)
	python3 ingest/fetch_dumps.py --out data/raw --sample

sample: sample-data  ## whole batch pipeline on one day, locally (~5 min)
	$(SPARK) /work/spark/batch_job.py --raw /work/data/raw --lake /work/data/lake --start 2026-10-15 --end 2026-10-15
	$(SPARK) /work/spark/eda_job.py --raw /work/data/raw --lake /work/data/lake --sample-day 2026-10-15
	$(SPARK) /work/spark/train_model.py --lake /work/data/lake

cloud-download:  ## GCS bucket + download VM (2-3 h; the VM powers off when done)
	infra/fetch_vm.sh bucket || true
	infra/fetch_vm.sh create

cloud-run:       ## three months on Dataproc: batch, EDA, model; cluster deleted afterwards
	infra/full_run.sh

pull:            ## mirror the gold tables, EDA summaries and model from GCS to $(LAKE) (not page_hour: too big)
	source infra/config.sh && mkdir -p $(LAKE)/gold && \
	for t in incidents edits edits_scored page_day daily; do gcloud storage rsync -r -q --delete-unmatched-destination-objects gs://$$BUCKET/lake/gold/$$t $(LAKE)/gold/$$t; done && \
	for t in eda models runs; do gcloud storage rsync -r -q --delete-unmatched-destination-objects gs://$$BUCKET/lake/$$t $(LAKE)/$$t; done

atlas:           ## load incidents + daily into Atlas and (re)build the search index
	$(ENV) PYTHONPATH=src $(PY) -m wikiwatch.atlas load --lake $(LAKE)

findings:        ## every findings query + the SQL vs MQL check (must print AGREE)
	$(ENV) PYTHONPATH=src $(PY) -m wikiwatch.findings --lake $(LAKE) --ask-twice

checks:          ## our numbers vs Wikimedia's own APIs, on random samples
	PYTHONPATH=src $(PY) -m wikiwatch.source_checks --lake $(LAKE) --n 25

notebooks:       ## rebuild and execute the EDA and findings notebooks
	$(ENV) LAKE=$(LAKE) $(PY) notebooks/build.py notebooks/eda.py
	$(ENV) LAKE=$(LAKE) $(PY) notebooks/build.py notebooks/findings.py

dashboard:       ## Streamlit dashboard on http://localhost:8501
	$(ENV) LAKE=$(LAKE) .venv/bin/streamlit run app/dashboard.py

live-fresh:      ## set aside live state more than 30 min behind, so `make live` starts from now
	@python3 ingest/live_fresh.py --landing data/landing --out data/stream_out --max-lag-min 30

live: live-fresh ## live pipeline: collector + traffic refresher + Spark stream job (Ctrl-C stops the job)
	mkdir -p data/live &&(python3 ingest/stream_collector.py --out data/landing --rotate 30 >> data/live/collector.log 2>&1 &) && \
	(python3 ingest/traffic_refresher.py --out data/live/traffic >> data/live/traffic.log 2>&1 &) && \
	$(ENV) DOCKER_ARGS="-e MDB_URI -e MDB_DB" spark/run_local.sh spark-submit --driver-memory 4g \
	  /work/spark/stream_job.py --landing /work/data/landing --traffic /work/data/live/traffic \
	  --model /work/$(LAKE)/models/risk --out /work/data/stream_out

replay:          ## demo fallback: replay 30 min of the recorded stream into data/landing (START=...)
	python3 ingest/replay.py --archive data/archive --landing data/landing --start $(START) --minutes 30

clean-cloud:     ## delete the billable cloud resources (cluster, VMs); the bucket stays
	-infra/dataproc.sh delete
	-infra/fetch_vm.sh delete
	-infra/collector_vm.sh delete

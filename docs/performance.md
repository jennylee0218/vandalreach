# Performance: why it scales out, and what crosses the shuffle

All numbers are measured, not estimated. The batch job asks the Spark driver's own REST API for per-stage
metrics at the end of each run (`stage_metrics()` in `spark/batch_job.py`) and saves them to
`lake/runs/`. Every stage carries the name of its pipeline step (`setJobDescription`).

## Why one machine is not enough

| | Laptop | Needed for Aug–Oct 2026 |
|---|---|---|
| Free disk | 39 GB | 107 GB of raw input + ~42 GB of silver Parquet |
| Memory | 16 GB | the gold joins work over an hourly-views table of ~1 billion rows |
| CPU | 8 fast cores | 23 core-hours of parsing (parts 1 + 1b), which an 8-core laptop could do in ~1 h |

The binding constraint is **storage and memory, not CPU**. Per core, the laptop's Apple-silicon cores are
about 2.5 times faster than Dataproc's n2 vCPUs: one hourly file takes ~18 s to parse locally and ~45 s on
the cluster. The three months simply can't be held on the laptop. Scaling out also lets parsing overlap
with the download (parts 1 and 1b ran while October was still arriving).

## Cluster

Dataproc 2.2 (Spark 3.5.3, the same version as the local Docker image): 1 × n2-standard-4 master and
3 × n2-standard-8 workers, giving 24 executor cores (the project's quota is 32 vCPUs). Disks are 500 GB
standard. Balanced disks would have used up the project's 500 GB SSD quota, and standard-disk throughput
grows with size. The cluster deletes itself after 30 idle minutes.

## Stage by stage

| Run | Wall time | Tasks | Read | Written | Shuffle write | Executor time |
|---|---|---|---|---|---|---|
| Parse Aug–Sep pageviews (1,464 files) | 44.7 min | 2,143 | 71.1 GB gz | 28.4 GB Parquet | **0.00 GB** | 17.4 core-h |
| Parse Oct 1–22 pageviews (528 files) | 15.3 min | 764 | 24.4 GB gz | 9.7 GB Parquet | **0.00 GB** | 5.8 core-h |
| Parse Oct 23–31, edits, gold | *(part 2)* | | | | | |

## What crosses the shuffle, and why it's small

| Step | What moves between machines | How it's kept small |
|---|---|---|
| Parse pageviews | **nothing** (map-only; measured 0 bytes) | A gzip file can't be split, so one task reads whole files (Spark packs about two 48 MB files per task). The English filter runs before the write. |
| Parse edit history | nothing | bz2 *is* splittable, so each monthly file is read by several tasks in parallel |
| Hourly views of edited pages | pageview rows of **edited** pages only, keyed by (title, hour) | The ~2 M distinct edited titles are **broadcast** to every task, and a left-semi join drops all other pages before anything moves. On the sample day the step read 469 MB and shuffled 26 MB. |
| Incidents | reverted edits (about 7% of edits) by reverting revision, then the reverting edits by id | filter to reverted, human, article edits first |
| Exposure | incident-hours meet hourly views on (title, hour) | incident titles are broadcast to prune hourly views before the join |
| 7-day traffic | daily rows by title for the window function | aggregate hours to days first (24× fewer rows) |
| Model table | edits meet hourly views (3 h earlier), 7-day averages, incidents | each side filtered to the human article edits in the window |
| EDA profiles | per-day or per-kind partial aggregates; HyperLogLog sketches | no exact distinct over billions of rows; the top-25 pages come from a broadcast candidate list (titles with ≥ 1,000 views in some hour) |

## Other choices that mattered

- **Exact file lists instead of globs** (`src/wikiwatch/paths.py`): a one-day test reads 24 files, not 2,209,
  and a missing file fails loudly.
- **Dynamic partition overwrite** for silver tables: months can be parsed in separate runs, and a rerun
  replaces only its own dates. Gold tables are always fully rewritten (static).
- **Parquet with zstd**, partitioned by date. 95.5 GB of gzip text became 38 GB of columnar data, and later
  stages read only the columns they need.
- **Atlas:** the compound index follows the ESR rule (Equality `bad.editor_type`, Sort `exposure.views`, Range
  `start`). On the sample, "worst incidents by temporary accounts since 06:00" used it directly:
  IXSCAN → FETCH → LIMIT, 5 documents examined to return 5, and no in-memory sort.
- **Streaming:** micro-batches every 30 s, state bounded by 10-minute watermarks, and the stream-stream join
  bounded to ±5 minutes so Spark can drop old state. Revert outcomes, which can arrive days later, are
  stamped in Atlas rather than held as join state.

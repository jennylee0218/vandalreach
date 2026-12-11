# Performance: why it scales out, and what crosses the shuffle

All numbers are measured, not estimated. The batch job asks the Spark driver's own REST API for per-stage
metrics at the end of each run (`stage_metrics()` in `spark/batch_job.py`) and saves them to
`lake/runs/`. Every stage carries the name of its pipeline step (`setJobDescription`).

## Why one machine is not enough

| | Laptop | Needed for Aug–Oct 2026 |
|---|---|---|
| Free disk | 35–39 GB | 107 GB of raw input + 42 GB of silver Parquet + **188 GB of shuffle files** for the gold joins |
| Memory | 16 GB | the gold joins work over 4.6 billion page-hour rows, 1.7 billion of them on edited pages |
| CPU | 8 fast cores | 47 core-hours in total (26 parsing, 21 for the gold tables), which 8 laptop cores could do in a few hours |

The binding constraint is **storage and memory, not CPU**. Per core, the laptop's Apple-silicon cores are
about 2.5 times faster than Dataproc's n2 vCPUs: one hourly file takes ~18 s to parse locally and ~45 s on
the cluster. The three months simply can't be held on the laptop, and the shuffle files alone are five
times its free disk. Scaling out also lets parsing overlap with the download (parts 1 and 1b ran while
October was still arriving).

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
| Parse Oct 23–31 pageviews (216 files) | 6.4 min | 313 | 10.1 GB gz | 3.8 GB Parquet | **0.00 GB** | 2.4 core-h |
| Parse edit history (3 monthly bz2 files) | 2.3 min | 419 | 1.7 GB bz2 | 0.76 GB Parquet | **0.00 GB** | 0.5 core-h |
| Gold: hourly views of edited pages | 18.6 min | 1,254 | 42.1 GB | 21.4 GB | 56.7 GB | 7.2 core-h |
| Gold: page-day views + 7-day window | 12.7 min | 3,364 | 19.9 GB | 1.0 GB | 54.9 GB | 5.0 core-h |
| Gold: incidents + exposure | 8.2 min | 2,839 | 21.0 GB | 0.05 GB | 11.9 GB | 3.1 core-h |
| Gold: model table (one row per human article edit) | 12.3 min | 3,536 | 21.1 GB | 0.57 GB | 64.1 GB | 4.8 core-h |
| Gold: daily summary | 0.8 min | 564 | 2.2 GB | 0.00 GB | 0.00 GB | 0.3 core-h |
| EDA profiles (`spark/eda_job.py`) | 9.6 min | | | 35 KB of summaries | | |
| Model training (`spark/train_model.py`, LR + GBT) | 3.8 min | | 5.9 M train rows, 2.7 M test rows | | | |

No stage spilled to memory or disk. Parsing and the gold tables took **2 h 2 min** of wall time and
**46.6 core-hours** on the cluster. EDA and training add 13 minutes.

**Dec 11 rerun** of the edit parse and every gold stage, after the page-title fix
(`docs/runs/rerun_titles_run.json`): 64.5 minutes of batch wall time, 23.4 core-hours, 188 GB shuffled, no
spills. The new title step (`gold_resolve_titles`) took 17 s: 178 tasks, 1.5 GB read, 0.15 GB shuffled.
Spark evaluates it lazily, so the incidents and model-table steps run it again and read 2–4 GB more than
in the table above. EDA took 11.4 minutes and training 4.1.

## What crosses the shuffle, and why it's small

| Step | What moves between machines | How it's kept small |
|---|---|---|
| Parse pageviews | **nothing** (map-only; measured 0 bytes) | A gzip file can't be split, so one task reads whole files (Spark packs about two 48 MB files per task). The English filter runs before the write. |
| Parse edit history | nothing | bz2 *is* splittable, so each monthly file is read by several tasks in parallel |
| Hourly views of edited pages | pageview rows of **edited** pages only, keyed by (title, hour) | The 2.5 M distinct edited titles are **broadcast** to every task, and a left-semi join drops all other pages before anything moves: 1.7 B of 4.6 B rows survive (edited pages are the popular ones). Measured: 42 GB read, 57 GB shuffled. On the sample day: 469 MB read, 26 MB shuffled. |
| Resolve vandal titles | article edits whose historical title differs from the page's current title (a small fraction), joined to page-day views on (title, date) under each name | those two sets of titles are broadcast to prune page-day views first; every other edit skips the join. The hourly-views step also keeps the current titles of those pages, so the exposure join can find them |
| Incidents | reverted edits (about 7% of edits) by reverting revision, then the reverting edits by id | filter to reverted, human, article edits first |
| Exposure | incident-hours meet hourly views on (title, hour) | incident titles are broadcast to prune hourly views before the join |
| 7-day traffic | hourly rows by (title, date) for the daily sum, then daily rows by title for the window | aggregate hours to days first (24× fewer rows into the window). Measured: 55 GB shuffled in total. Most of it is the first shuffle. See below. |
| Model table | edits meet hourly views (3 h earlier), 7-day averages, incidents | each side filtered to the human article edits in the window |
| EDA profiles | per-day or per-kind partial aggregates; HyperLogLog sketches | no exact distinct over billions of rows; the top-25 pages come from a broadcast candidate list (titles with ≥ 1,000 views in some hour) |

**What I'd change next:** the page-day step shuffles twice, once by (title, date) for the daily sum and
once by title for the window. Repartitioning the hourly table by title once would satisfy both, because
rows that share a title are already together for any (title, date) group. That removes one of the two
shuffles. It wasn't worth another cluster run for this project.

## Other choices that mattered

- **Exact file lists instead of globs** (`src/wikiwatch/paths.py`): a one-day test reads 24 files, not 2,208,
  and a missing file fails loudly.
- **Dynamic partition overwrite** for silver tables: months can be parsed in separate runs, and a rerun
  replaces only its own dates. Gold tables are always fully rewritten (static).
- **Parquet with zstd**, partitioned by date. 95.5 GB of gzip text became 38 GB of columnar data, and later
  stages read only the columns they need.
- **Atlas:** the compound index follows the ESR rule (Equality `bad.editor_type`, Sort `exposure.views`, Range
  `start`). On all 437,025 incidents, "worst incidents by temporary accounts since 06:00" uses it directly:
  IXSCAN → FETCH → LIMIT, 53 index keys and 5 documents examined to return 5, no in-memory sort, 0 ms.
- **Streaming:** micro-batches every 30 s, state bounded by 10-minute watermarks, and the stream-stream join
  bounded to ±5 minutes so Spark can drop old state. Revert outcomes, which can arrive days later, are
  stamped in Atlas rather than held as join state.

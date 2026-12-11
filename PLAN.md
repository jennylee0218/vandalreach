# VandalReach: build plan

How many readers see Wikipedia vandalism before it's fixed, and would a smarter review queue catch it sooner?

Final submission due **Friday, December 11, 2026, 11:59 PM CT**: GitHub link, zip of materials (no data), ~10 min recorded presentation.
Plan written and approved 2026-11-30. Every source below was tested that day.

## 1. Problem (rubric 1, 20 pts)
- **Who has it:** English Wikipedia's volunteer patrollers, and the Wikimedia team that builds their review tools.
- **The problem:** the review queue is in time order. A bad edit on a page read 50 times an hour looks the same as one on a page read 50,000 times an hour.
- **Questions:**
  1. How many reader views did reverted edits get in Aug–Oct 2026?
  2. Where is it concentrated (pages, hours, editor types)? Are high-traffic pages fixed faster?
  3. If patrollers could review only 5% of edits, how much exposure would they catch by ranking on risk × traffic, compared with time order?
  4. How well do the AI scorers flag the edits that really get reverted?
- **What a good answer changes:** reorder the queue by risk × traffic, with a measured gain.

## 2. Data (rubric 2, 20 pts)

| Source | Size / rate (measured 2026-11-30) | How we get it |
|---|---|---|
| Hourly pageviews, every article | ~35 GB gz/month; Aug–Oct ≈ 106 GB gz (~380 GB uncompressed) | Polite downloader (≤ 3 connections, Wikimedia's cap) → GCS |
| Edit history, English Wikipedia (`mediawiki_history`) | ~570 MB bz2/month, 78 columns, includes revert time | Same |
| Live edits + revert tags (EventStreams) | ~3.5 edits/s, ~1 revert/s | Public streams, no key |
| Revert-risk model (Lift Wing) | Per-edit score | Free API |

- **Big-data proof:** the laptop has 16 GB RAM and 39 GB free disk. It can't even download the three months.
- **Challenges and their fixes:**
  - Mobile + desktop views must be added together.
  - Page renames and redirects.
  - Pageviews are hourly, so exposure is an estimate within the hour.
  - The history only catches exact reverts.
  - Temporary accounts have replaced IP editors.
  - Bots must be excluded.
  - gzip files can't be split across Spark workers.
  - Stream disconnects and duplicates.
  - API rate limits.
  - Atlas free tier holds only 512 MB.

## 3. Pipeline (rubric 5, 40 pts)
```
Wikimedia dumps ──► GCS ──► Spark on Dataproc (batch) ──► gold Parquet ──┬─► DuckDB (star schema)
                              exposure join · windows · Spark ML risk model └─► MongoDB Atlas (+ Atlas Search)
Live streams ──► collector ──► Spark Structured Streaming ─────────────────────► Atlas: live review queue
                               edits ⋈ reverts (watermark) ⋈ latest traffic, same model scores each edit
Serve: Streamlit dashboard · Claude Code + MongoDB MCP (read-only)
```
- **Four tools that count, each with one job:**
  - **Spark:** batch and streaming processing.
  - **Atlas + Atlas Search:** edit/revert documents and text search.
  - **DuckDB:** star-schema SQL over Parquet.
  - **Claude + MongoDB MCP:** plain-English questions over Atlas.
- `make sample` runs everything locally on one day of data in Docker. `make cloud` runs the full three months.
- pytest covers every transform. The README holds the architecture diagram and a "why this tool" note for each piece.

## 4. EDA and queries (rubric 3 + 4, 80 pts)
- **EDA notebook:** shape; distributions (traffic per page, time to revert, editor types); missing values by column; outliers (Main_Page, Special: pages, bot spikes); what surprised us, and the design decision each surprise drove.
- **Queries:**
  - Spark SQL exposure join and windows (traffic in the hour before each edit, spike detection).
  - A self-join to find who did each revert (human, tool, ClueBot NG).
  - DuckDB star-schema SQL.
  - MongoDB aggregation pipelines and Atlas Search with filters and facets.
- **Checked against the source:** daily views for sampled pages vs. the pageviews REST API; sampled reverts vs. the MediaWiki API.
- **Ask it twice:** total exposure in DuckDB SQL and in MQL must agree.
- **Performance:** Spark UI timings, query plans, what crosses the shuffle, Atlas index explains.
- **AI step, checked:**
  - Spark ML risk model trained on Aug–Sep, tested on Oct.
  - Lift Wing and Claude each label ~300 live edits.
  - All of them are checked against the reverts that actually happened (confusion matrix, agreement).

## 5. Findings and demo (rubric 6, 40 pts)
- Charts that answer Q1–Q4; the headline is the "review only 5%" comparison.
- Live demo: the Streamlit queue filling as edits arrive, Atlas Search, and Claude answering a question over MCP, then checked against DuckDB.
- Deck, speaker script and demo runbook are written for the ~10 min recording, which Jenny records.

## Schedule

| Day | Work |
|---|---|
| Dec 1 | Repo scaffold, start week-long live collector, start bulk download, sample pipeline + tests |
| Dec 2–3 | Full Spark batch on Dataproc, Parquet tables, source checks, start EDA |
| Dec 4 | Risk model + "5%" comparison, Atlas load, Atlas Search, SQL vs MQL |
| Dec 5 | Structured Streaming job, Lift Wing scoring, replay fallback |
| Dec 6–7 | Dashboard, MCP demo, Claude labels + AI checks |
| Dec 8–9 | Finish EDA and findings, README + diagram, deck + script, fresh-clone test run |
| Dec 10 | Jenny records; zip, GitHub, secrets scan |
| Dec 11 | Buffer, submit |

**Cost:** ~$5–10 of trial credits (GCS storage, a few Dataproc hours). The collector VM (e2-micro) and Atlas M0 are free tier. Never upgrade to a billing account.

## Decisions (2026-11-30)
1. **Cloud:** gcloud installed on the Mac, and Jenny logs in. Claude runs the cloud commands and says before each one that costs money.
2. **Data range:** Aug–Oct 2026.
3. **Claude labels:** Claude Code on Jenny's subscription (subagent or `claude -p`), not the paid API.
4. **GitHub:** public repo `wikiwatch`.
5. **Atlas:** the Week 4 cluster is paused. Jenny resumes it, then we reconnect (new database `wikiwatch`). The connection string stays out of the repo.

## Download time (measured 2026-11-30)
Wikimedia caps dumps at 3 connections per IP. We measured ~5 MB/s per connection (10.4 MB/s with 2 in parallel).

| Connections | Throughput | 106 GB pageviews + 1.7 GB history |
|---|---|---|
| 3 (the cap) | ~15 MB/s | **~2 h** |
| 2 | ~10 MB/s | ~3 h |
| 1 | ~5 MB/s | ~6 h |

It runs on a small GCP VM straight into GCS, not on the laptop, so the laptop can sleep. Expect 2–4 h with retries.

## Repo layout (filled in as we build)
```
wikiwatch/
  PLAN.md          this file
  README.md        problem, architecture, how to run
  infra/           gcloud scripts: bucket, download VM, Dataproc, cleanup
  ingest/          dump downloader, live stream collector
  src/wikiwatch/   shared parsing + schema code
  spark/           batch jobs, streaming job, local Docker runner
  sql/             DuckDB SQL and MQL pipelines
  notebooks/       EDA and query notebooks
  ai/              Lift Wing scoring, Claude labelling, checks
  app/             Streamlit dashboard
  tests/           pytest on hand-checked samples
  docs/            architecture diagram, performance notes, demo runbook, script
  slides/          deck generator (deck files are not committed)
  data/            raw/ and out/, never committed
```

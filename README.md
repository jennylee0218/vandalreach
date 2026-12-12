# VandalReach: how many readers see Wikipedia vandalism before it's fixed?

**Jenny Lee · ADSP 32030 Scalable Data Systems · final project, Autumn 2026**

## The problem

English Wikipedia's volunteer patrollers review recent edits in **time order**. A bad edit to a page read
50 times an hour looks the same in that queue as one to a page read 50,000 times an hour. Some vandalism
is therefore seen by thousands of readers before anyone reverts it.

- **Who has the problem:** the patrollers, and the Wikimedia Foundation team that builds their review tools
  (Moderator Tools). Also the public, whose trust in the encyclopedia rests on it.
- **Questions:**
  1. How many reader views did reverted edits get?
  2. Where is that exposure concentrated?
  3. If patrollers could review only a few percent of edits, how much exposure would they reach by ranking
     edits on **risk × page traffic** instead of time?
  4. How well do automated judges (our Spark ML model, Wikimedia's own model, Claude) spot the edits that
     really get reverted?
- **What a good answer changes:** the order of the review queue. VandalReach shows the gain on three months
  of history, and runs that queue live.

## Results

Three months of English Wikipedia, Aug 1 – Oct 31, 2026: 4.6 billion page-hour rows and 16.0 million
edits. Every number below comes from a query in `sql/findings/`, run in
[`notebooks/findings.ipynb`](notebooks/findings.ipynb); run metrics are in `docs/runs/full_run.json`.

**1. How many reader views did reverted edits get?**
- **437,025 incidents.** An incident is a stretch of human edits to an article that a single revert undid.
- Readers viewed those versions **199.2 million times**. That is **1 in 92** of all 18.4 billion English
  Wikipedia page views.
- **Not all of that is vandalism.** Two-thirds of it (66%) sits on the 14% of incidents that stayed up for
  more than 2 days, many of them content disputes. Versions **fixed within 48 hours** (the patrol window)
  were seen **67.3 million times, 1 in 274 views**, a steady ~700 K a day.
- The median incident is fixed in **31 minutes**, and 36% are fixed within 5 minutes (ClueBot NG's median
  is 5 seconds). Those fast fixes hold only 0.8% of the exposure.

**2. Where is it concentrated?**
- The **top 1% of incidents hold 51%** of the exposure, and the top 10% hold 92%.
- **The most-read tenth of pages hold 93%**, even though they are fixed fastest: a median of 19 minutes,
  against 2 to 4 hours on the quietest pages.
- **Temporary-account edits** are reverted **8× as often** as registered editors' edits (26.8% vs 3.4%).
  There are **no IP edits at all**: temporary accounts replaced them in 2025.

**3. Review only 5% of edits: which 5%?** (October edits, which the model never saw)

| Rank edits by | Share of exposure on the top 5% | Same, incidents fixed within 48 h only |
|---|---|---|
| time (today's queue) | 4.9% | 4.9% |
| model risk, P(reverted) | 29.7% | 34.2% |
| **risk × page traffic** (VandalReach) | **49.9%** | **68.0%** |
| perfect hindsight (upper bound) | 100% | 100% |

Ranking by risk × traffic puts **10× as much exposure** in front of patrollers as time order does, for
the same work.

**4. How good is the model?** Gradient-boosted trees on 11 features, trained on 5.9 M August–September
edits and tested on 2.7 M October edits (6.2% reverted). It reaches **AUC 0.855** (PR-AUC 0.356);
logistic regression reaches 0.848. The strongest signals are few prior edits, a young account, page
traffic and bytes removed (`docs/figures/findings_model_weights.png`).

**Limits:**
- Exposure counts views of the whole page while a reverted version was live, whether or not the reader
  saw the changed part.
- Overlapping incidents on one page double-count about 3% of exposure.
- Reverts made after Oct 31 aren't in the October snapshot, so late-October incidents are undercounted.
- Views of redirects are missed.

**5. Do the automated judges match what really happened?** The collector recorded EventStreams from
Nov 24 to Dec 11 (a week of history at the start, then ten days live). The stream job replayed the
recording through the model, and each edit was checked against whether Wikipedia reverted it within
48 hours (`ai/evaluate.py`, results in `docs/runs/ai_checks.json`).
- **Our model, on 1.34 M settled edits** (5.5% reverted): **AUC 0.868**. 40% of its top 5% were reverted,
  7× the base rate.
- **On a sample of 300 edits, half of them reverted:** our model AUC 0.893, Wikimedia's **Lift Wing
  0.879** (294 scored; it refuses some edits).
- **Claude** (headless Claude Code reading each diff) called 53 edits vandalism, and **all 53** were
  reverted. But it called only **35%** of the reverted edits vandalism: 80 it judged good faith, which
  fits "reverted ≠ vandalism" (examples in `docs/ai_disagreements.md`). Claude and Lift Wing agree on 64%.
- The replay uses one traffic hour (Nov 30, 18:00 UTC) for every edit. Live, the job uses the newest hour.

Run metrics for the Dec 11 rerun of the edit and gold stages (after the page-title fix below) are in
`docs/runs/rerun_titles_run.json`.

## Architecture

```mermaid
flowchart LR
  subgraph Sources["Wikimedia (public, CC0 / CC BY-SA)"]
    PV["Hourly pageview dumps<br/>~35 GB gz / month"]
    MH["Edit history (mediawiki_history)<br/>~570 MB bz2 / month"]
    ES["EventStreams (live)<br/>~3.5 edits/s, ~1 revert/s"]
    LW["Lift Wing revert-risk API"]
  end
  subgraph GCP["Google Cloud (us-central1)"]
    VM1["fetch VM<br/>polite downloader, 3 connections"]
    GCS[("GCS bucket<br/>raw/  lake/silver  lake/gold")]
    DP["Spark on Dataproc<br/>28 vCPU: parse, join, windows, ML"]
    VM2["collector VM (free tier)<br/>records the live streams"]
  end
  subgraph Laptop["Laptop (Docker)"]
    SS["Spark Structured Streaming<br/>dedup, stream-stream join, model scoring"]
    TR["traffic refresher<br/>newest pageview hour"]
    DUCK[("DuckDB<br/>star schema over gold Parquet")]
    APP["Streamlit dashboard"]
    CC["Claude Code<br/>+ MongoDB MCP (read-only)<br/>+ headless labelling"]
  end
  ATLAS[("MongoDB Atlas M0<br/>incidents, live_queue<br/>+ Atlas Search")]

  PV --> VM1 --> GCS
  MH --> VM1
  GCS --> DP --> GCS
  GCS -- gold Parquet --> DUCK
  GCS -- gold incidents --> ATLAS
  ES --> VM2 --> GCS
  ES --> SS
  TR --> SS
  LW --> SS
  SS --> ATLAS
  DUCK --> APP
  ATLAS --> APP
  ATLAS --> CC
```

| Tool (counts toward the three) | Its one job | Why this tool |
|---|---|---|
| **Spark** on Dataproc (batch) | Parse 2,208 hourly files, join every reverted edit to the hours it was live, window functions, train the risk model | Three months is about 106 GB compressed and ~380 GB uncompressed. That's more than the laptop's 16 GB of RAM *and* its 39 GB of free disk, so the work has to scale out. |
| **Spark** Structured Streaming (live) | Score each new edit within a minute: de-duplicate, join edit to editor (stream-stream), join to page traffic (stream-static), apply the model | Same engine and the same feature code as the batch job, so live scores mean the same as historical ones |
| **MongoDB Atlas** (+ Atlas Search) | Store incidents and the live queue as documents; full-text search over edit summaries and revert reasons | An incident is read whole and its parts vary (one or many bad edits, tags, a missing revert reason). Documents fit that, and Atlas Search provides facets and relevance for free |
| **DuckDB** | Star schema and every analytic query over the gold Parquet tables | Wide scans and window functions over a few GB of columnar files on one machine, with no server |
| **Claude** + MongoDB MCP server | Answer questions over Atlas in plain English (read-only); label a sample of edits as vandalism or good faith | Checked both ways: MCP answers against DuckDB, labels against real reverts |

**Where each piece of data lives**
- **Parquet on GCS** is the lake. It's written once by Spark, read by Spark, DuckDB and the Atlas loader, and
  partitioned by date so reruns replace only what changed.
- **Atlas** holds only what is served: incidents, plus the live queue with a 48-hour TTL. That keeps it
  inside the free tier's 512 MB.

## Data

| Source | Size / rate | How we get it | Licence |
|---|---|---|---|
| Hourly pageviews (`dumps.wikimedia.org/other/pageviews`) | 2,208 files, 105.6 GB gz for Aug–Oct 2026 | `ingest/fetch_dumps.py` on a one-off VM straight into GCS (~2–3 h) | CC0 |
| Edit history (`mediawiki_history`, snapshot 2026-10, enwiki) | 3 files, 1.70 GB bz2; ~5.3 M edits / month (all namespaces, October: 5,344,733) | same | CC0 (dataset); edit text CC BY-SA 4.0 |
| EventStreams: `recentchange`, `revision-create`, `revision-tags-change` | ~3.5 edits/s and ~1 revert tag/s on enwiki | `ingest/stream_collector.py` (SSE, resumes with Last-Event-ID; `?since=` backfills ~7 days) | CC BY-SA 4.0 |
| Lift Wing `revertrisk-language-agnostic` | one call per edit scored | the live job calls it for the top 3 edits per micro-batch | Wikimedia API terms |
| MediaWiki API (`action=compare`) | one call per labelled edit | `ai/fetch_diffs.py`, one request per second | CC BY-SA 4.0 |

Every client sends a User-Agent with this repo's URL, as Wikimedia's policy asks. Downloads stay within
Wikimedia's cap of 3 connections per IP.

### What made it hard, and what we did

| Challenge | Handling |
|---|---|
| A pageview file is named after the **end** of its hour (undocumented on the dumps page) | Proved by matching our sums to the REST API exactly for 5 pages. Every hour is shifted back 1 h; a day's last hour comes from the next day's file (`tests/test_paths.py`) |
| The dumps count only human traffic; `en` = desktop, `en.m` = mobile web + apps | Also checked against the REST API. Desktop and mobile are added per page-hour |
| gzip files can't be split; 2,208 files of ~48 MB | One Spark task per file; parsed once into Parquet (silver), so later stages read columns, not text |
| Wikimedia throttles downloads (3 connections per IP; speed fell from ~5 to ~2 MB/s per connection mid-run) | Polite downloader: 3 workers, backoff, verifies every file's exact size and integrity, resumable |
| Pageview files appear 3–8+ hours late | The live job uses the newest available hour and records how old it is; the model trains on traffic 3 h before each edit |
| The live stream drops the connection about every 10 minutes | Collector catches it, saves, and resumes from the last event id. A test reproduces the crash (`tests/test_stream_collector.py`) |
| The stream repeats events after a reconnect | De-duplicated by event id inside a 10-minute watermark |
| IP editing is gone: temporary accounts replaced it in 2025 | Editor types use the temporary-account flag (batch) and the `~` name prefix (live) |
| "Reverted" ≠ "vandalism"; identity reverts miss partial reverts | Measured exposure covers *reverted* versions. The AI step separates vandalism from good-faith reverts on a sample |
| Exposure is hourly; views within an hour are unknown | Pro-rated by the minutes each bad version was live (a uniform-within-hour assumption) |
| Views of a redirect are counted under the redirect's title | Exposure undercounts pages reached mainly by redirects (a known limitation) |
| **Page-move vandalism.** The edit history files each edit under the page's title *at that moment*, and the dumps count views by title. When a vandal moves a page to a slogan title, the edits made under it seem to have almost no readers. On the sample day, a biography's vandal titles hid 434,771 views | Each article edit whose title then differs from the page's current title takes whichever of the two had more views that day (`resolve_titles` in `src/wikiwatch/batch.py`, tests in `tests/spark/test_batch.py`). Over three months this moved **21,913 edits on 6,902 pages** to the title readers were using |
| After a break, the collector resumes each live stream from its own saved point, days and hours apart, so edits never meet their revision-create events | `make live` first checks the saved position and, if it's more than 30 minutes behind, sets the old files aside and starts from now (`ingest/live_fresh.py`) |
| Atlas free tier is 512 MB | Comments clipped to 300 characters; the live queue keeps only risky edits, with a 48 h TTL |

## How to run

Everything runs from this repo. The secrets file `env.sh` is created by `infra/atlas_setup.sh` and is
never committed. See `env.example.sh` for the variable names.

**1. One-day sample on a laptop (~5 min, needs Docker)**

```bash
python3 ingest/fetch_dumps.py --out data/raw --sample
spark/run_local.sh spark-submit --driver-memory 6g /work/spark/batch_job.py --raw /work/data/raw --lake /work/data/lake --start 2026-10-15 --end 2026-10-15
spark/run_local.sh spark-submit --driver-memory 6g /work/spark/train_model.py --lake /work/data/lake
spark/run_local.sh python3 -m pytest -q tests
```

**2. Three months on Google Cloud**

```bash
infra/fetch_vm.sh bucket
infra/fetch_vm.sh create
infra/full_run.sh
```

The first two commands create the bucket and start the download VM (2–3 h). `infra/full_run.sh` then
creates the Dataproc cluster, runs the batch job, the EDA profiles and model training, and deletes the
cluster even if a step fails.

**3. Atlas, DuckDB and the dashboard**

```bash
infra/atlas_setup.sh
source env.sh
PYTHONPATH=src .venv/bin/python -m wikiwatch.atlas load --lake data/lake_full
PYTHONPATH=src .venv/bin/python -m wikiwatch.findings --lake data/lake_full --ask-twice
.venv/bin/streamlit run app/dashboard.py
```

**4. Live pipeline**

`make live` runs these three commands, after setting aside a resume position that's too old
(`ingest/live_fresh.py`):

```bash
python3 ingest/stream_collector.py --out data/landing --rotate 30 &
python3 ingest/traffic_refresher.py --out data/live/traffic &
source env.sh && DOCKER_ARGS="-e MDB_URI -e MDB_DB" spark/run_local.sh spark-submit /work/spark/stream_job.py --landing /work/data/landing --traffic /work/data/live/traffic --model /work/data/lake_full/models/risk --out /work/data/stream_out
```

**5. Claude:** see [`docs/mcp_demo.md`](docs/mcp_demo.md) for the MCP demo, and `ai/` for labelling.

## Checks

- **Tests:** `spark/run_local.sh python3 -m pytest -q tests` runs every Spark transform on hand-worked
  examples (the exposure arithmetic is written out in `tests/spark/test_batch.py`) plus the ingestion code.
  The non-Spark subset also runs in `.venv`.
- **Same answer twice:** exposure by editor type in DuckDB SQL and in MongoDB MQL must agree
  (`python -m wikiwatch.findings --ask-twice` prints AGREE / DISAGREE).
- **Same answer on two machines:** the one-day job gives identical rows on the laptop and on Dataproc
  (`docs/runs/smoke_2026-10-15.json`).
- **Against the source** (`python -m wikiwatch.source_checks`, random samples from the three-month tables;
  `docs/runs/source_checks.json`):
  - **Pageviews:** 25 of 25 page-days match Wikimedia's REST API exactly.
  - **Reverts:** 25 of 25 incidents match MediaWiki's own revision history on start and end time.
  - **Tags:** 24 of 25 carry Wikipedia's `mw-reverted` tag. The other one was a Twinkle revert that undid
    16 edits at once, and MediaWiki tags at most 15 (`$wgRevertedTagMaxDepth`). The history dump still
    records it as a revert.
- **Claude's MCP answers** match DuckDB (`docs/mcp_demo.md`).

## Repo layout

The project was renamed from its working name, WikiWatch, on Dec 11. The code still uses the working
name: the Python package `wikiwatch`, the Docker image, the GCS bucket and the Atlas database.

```
ingest/        downloader, live collector, traffic refresher (standard library only)
spark/         batch, EDA, model training and stream jobs; local Docker runner
src/wikiwatch/ shared transforms, features, Atlas loader, findings runner, chart style
sql/           DuckDB star schema and the findings queries
ai/            Claude labelling (headless Claude Code) and diff fetcher
app/           Streamlit dashboard
notebooks/     EDA and findings notebooks (.py source and executed .ipynb)
infra/         gcloud / Atlas scripts: bucket, VMs, Dataproc, full run
docs/          MCP demo, run timings, figures
tests/         pytest (laptop) and tests/spark (Docker)
```

## Cost and clean-up

Everything runs on free tiers and trial credits:
- Atlas M0, and the collector's e2-micro VM, are free.
- Dataproc costs about $1.70 per hour while the cluster exists (a few hours in total).
- GCS storage is about $2 per month for the raw dumps.

Clean up with `infra/dataproc.sh delete`, `infra/collector_vm.sh delete` and `infra/fetch_vm.sh delete`.
Deleting the bucket after grading removes the rest.

## Project history

My Week 8 check-in proposed a different project: predicting missed connections at O'Hare from live
flight positions (adsb.lol), BTS on-time data and weather. In mid-November the adsb.lol live API kept
timing out, and its daily archives had multi-hour gaps. Without a reliable live feed, the core idea
(spotting at-risk connections as they happen) couldn't work. On Nov 30 I switched to VandalReach, whose
sources (Wikimedia's dumps and EventStreams) I checked for reliability before starting.

I originally named it WikiWatch at the suggestion of Claude, but realized that the name overlapped with
another student's project, which also uses Wikipedia data but is a different project. So on Dec 11 I
renamed it VandalReach.

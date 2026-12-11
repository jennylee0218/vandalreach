"""VandalReach live: score every human English Wikipedia article edit as it arrives, and rank the review
queue by risk x traffic. Spark Structured Streaming over the collector's landing folders.

  Query "score"   recentchange (dedup by event id within a 10-min watermark)
                  JOIN revision_create on rev_id within +/-5 min      (stream-stream)
                  per micro-batch: JOIN newest page traffic (stream-static), risk model -> p_revert,
                  priority = p_revert x views/hour; Lift Wing scores the top few
                  -> Parquet stream_out/edits_scored/batch=N  (idempotent on retry)
                  -> Atlas live_queue (upsert by rev_id; TTL 48 h)
  Query "reverts" revision-tags-change, newly added mw-reverted
                  -> Parquet stream_out/reverts/batch=N, Atlas: stamps reverted_at on queued edits
  Query "stats"   5-minute tumbling windows of edits (watermark 10 min) -> Atlas live_stats

  spark/run_local.sh spark-submit /work/spark/stream_job.py --landing /work/data/landing \
      --traffic /work/data/live/traffic --model /work/data/lake/models/risk --out /work/data/stream_out
  add --available-now to process what has landed and stop (tests, replays); --no-atlas to skip Atlas.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time
import urllib.request
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from wikiwatch import live as L

LIFTWING = "https://api.wikimedia.org/service/lw/inference/v1/models/revertrisk-language-agnostic:predict"
USER_AGENT = "VandalReach/0.1 (https://github.com/jennylee0218/vandalreach; student research project) python-urllib"


def liftwing(rev_id: int):
    """Wikimedia's own revert-risk model for one revision; None if it can't answer quickly."""
    body = json.dumps({"rev_id": int(rev_id), "lang": "en"}).encode()
    req = urllib.request.Request(LIFTWING, data=body, headers={"User-Agent": USER_AGENT, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return float(json.load(r)["output"]["probabilities"]["true"])
    except Exception:  # noqa: BLE001 - a second opinion; never stop the stream for it
        return None


class Traffic:
    """The newest hour written by ingest/traffic_refresher.py, cached until a newer one appears."""

    def __init__(self, spark: SparkSession, folder: str):
        self.spark, self.folder, self.key, self.df, self.hour = spark, folder, None, None, None

    def get(self):
        latest = Path(self.folder) / "latest.json"
        meta = json.loads(latest.read_text()) if latest.exists() else None
        key = meta["file"] if meta else None
        if key != self.key:
            if self.df is not None:
                self.df.unpersist()
            if meta:
                self.df = (self.spark.read.csv(str(Path(self.folder) / key), sep="\t", header=True,
                                               schema="title string, views long").cache())
                self.hour = meta["hour_start"]
            else:
                self.df, self.hour = self.spark.createDataFrame([], "title string, views long"), None
            self.key = key
        return self.df, self.hour


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    ap.add_argument("--traffic", required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--trigger-seconds", type=int, default=30)
    ap.add_argument("--max-files", type=int, default=20, help="files per stream per micro-batch")
    ap.add_argument("--available-now", action="store_true")
    ap.add_argument("--no-atlas", action="store_true")
    ap.add_argument("--queue-min-p", type=float, default=0.05, help="only edits this risky go to Atlas")
    ap.add_argument("--queue-max-age-h", type=float, default=48, help="older edits skip Atlas (TTL would drop them)")
    ap.add_argument("--liftwing-per-batch", type=int, default=3)
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("wikiwatch-stream")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    model = PipelineModel.load(a.model)
    traffic = Traffic(spark, a.traffic)
    out = a.out.rstrip("/")
    for s in ("recentchange", "revision_create", "revert_tags"):
        Path(a.landing, s).mkdir(parents=True, exist_ok=True)

    db = None
    if not a.no_atlas and os.environ.get("MDB_URI"):
        import pymongo
        db = pymongo.MongoClient(os.environ["MDB_URI"])[os.environ.get("MDB_DB", "wikiwatch")]
        db.live_queue.create_index("ts", expireAfterSeconds=48 * 3600, name="ttl_48h")
        db.live_queue.create_index([("reverted_at", 1), ("priority", -1)], name="open_by_priority")
    print(f"[wikiwatch-stream] atlas={'on' if db is not None else 'off'} model={a.model}", flush=True)

    def read(name, schema):
        return (spark.readStream.schema(schema).option("maxFilesPerTrigger", a.max_files)
                .json(f"{a.landing}/{name}"))

    def trigger(w):
        return w.trigger(availableNow=True) if a.available_now else w.trigger(processingTime=f"{a.trigger_seconds} seconds")

    # ---------------------------------------------------------------- score
    def score_sink(batch, batch_id):
        if batch.isEmpty():
            return
        t0 = time.time()
        tdf, hour = traffic.get()
        scored = L.score(batch, tdf, model, hour or "none").cache()
        scored.write.mode("overwrite").parquet(f"{out}/edits_scored/batch={batch_id:06d}")
        n, queued = scored.count(), 0
        if db is not None:
            from pymongo import UpdateOne
            cutoff = dt.datetime.utcnow() - dt.timedelta(hours=a.queue_max_age_h)
            rows = [r.asDict() for r in scored.where((F.col("p_revert") >= a.queue_min_p) & (F.col("ts") >= F.lit(cutoff)))
                    .orderBy(F.desc("priority")).collect()]
            for r in rows[: a.liftwing_per_batch]:
                r["liftwing_p"] = liftwing(r["rev_id"])
            ops = []
            for r in rows:
                doc = {k: v for k, v in r.items() if k != "rev_id"}
                doc["ts"] = doc["ts"].replace(tzinfo=dt.timezone.utc)
                doc["diff_url"] = f"https://en.wikipedia.org/w/index.php?diff={r['rev_id']}"
                ops.append(UpdateOne({"_id": int(r["rev_id"])}, {"$set": doc}, upsert=True))
            if ops:
                db.live_queue.bulk_write(ops, ordered=False)
            queued = len(ops)
            db.live_meta.update_one({"_id": "status"}, {"$set": {
                "last_batch_at": dt.datetime.now(dt.timezone.utc), "traffic_hour": hour,
                "last_batch_edits": n, "last_batch_queued": queued}}, upsert=True)
        scored.unpersist()
        print(json.dumps({"query": "score", "batch": batch_id, "edits": n, "queued": queued, "traffic_hour": hour,
                          "secs": round(time.time() - t0, 1)}), flush=True)

    edits = L.prepare_edits(read("recentchange", L.RECENTCHANGE)) \
        .withWatermark("ts", "10 minutes").dropDuplicatesWithinWatermark(["event_id"])
    editors = L.prepare_editors(read("revision_create", L.REVISION_CREATE)).withWatermark("c_ts", "10 minutes")
    q_score = trigger(L.join_editors(edits, editors).writeStream.foreachBatch(score_sink)
                      .option("checkpointLocation", f"{out}/checkpoints/score")).start()

    # ---------------------------------------------------------------- reverts
    def revert_sink(batch, batch_id):
        if batch.isEmpty():
            return
        batch.write.mode("overwrite").parquet(f"{out}/reverts/batch={batch_id:06d}")
        matched = 0
        if db is not None:
            from pymongo import UpdateOne
            utc = dt.timezone.utc
            ops = [UpdateOne({"_id": int(r.rev_id), "reverted_at": {"$exists": False}},
                             [{"$set": {"reverted_at": t, "secs_to_revert": {
                                 "$dateDiff": {"startDate": "$ts", "endDate": t, "unit": "second"}}}}])
                   for r in batch.select("rev_id", "reverted_at").collect()
                   for t in [r.reverted_at.replace(tzinfo=utc)]]
            if ops:
                matched = db.live_queue.bulk_write(ops, ordered=False).matched_count
        print(json.dumps({"query": "reverts", "batch": batch_id, "reverts": batch.count(), "matched_in_queue": matched}), flush=True)

    reverts = L.prepare_reverts(read("revert_tags", L.REVERT_TAGS)) \
        .withWatermark("reverted_at", "10 minutes").dropDuplicatesWithinWatermark(["event_id"])
    q_rev = trigger(reverts.writeStream.foreachBatch(revert_sink)
                    .option("checkpointLocation", f"{out}/checkpoints/reverts")).start()

    # ---------------------------------------------------------------- stats
    def stats_sink(batch, batch_id):
        rows = batch.collect()
        if db is not None and rows:
            from pymongo import UpdateOne
            db.live_stats.bulk_write([UpdateOne({"_id": r.window_start.replace(tzinfo=dt.timezone.utc)},
                                                {"$set": {"end": r.window_end.replace(tzinfo=dt.timezone.utc), "edits": r.edits,
                                                          "temporary_edits": r.temporary_edits, "big_removals": r.big_removals}},
                                                upsert=True) for r in rows], ordered=False)

    stats_edits = L.prepare_edits(read("recentchange", L.RECENTCHANGE)).withWatermark("ts", "10 minutes")
    q_stats = trigger(L.window_stats(stats_edits).writeStream.outputMode("update").foreachBatch(stats_sink)
                      .option("checkpointLocation", f"{out}/checkpoints/stats")).start()

    for q in (q_score, q_rev, q_stats):
        q.awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()

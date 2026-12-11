"""VandalReach batch job: raw Wikimedia dumps -> silver Parquet -> gold Parquet.

  silver/pageviews   every English Wikipedia (title, hour, access) view count       partitioned by date
  silver/edits       every edit, typed (all namespaces)                             partitioned by date
  gold/page_hour     hourly views of the titles edited in the window
  gold/page_day      daily views + trailing 7-day average + spike ratio (window function)
  gold/incidents     reverted stretches with duration, who reverted, estimated reader exposure
  gold/edits         human article edits with model features, label, exposure
  gold/daily         one row per day

Local sample (one day):
  spark/run_local.sh spark-submit /work/spark/batch_job.py --raw /work/data/raw --lake /work/data/lake \
      --start 2026-10-15 --end 2026-10-15
Dataproc (three months): see infra/dataproc.sh
"""
from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from wikiwatch import batch as B
from wikiwatch.paths import history_paths, pageview_paths


def timed(label: str, log: dict):
    class _T:
        def __enter__(self):
            self.t = time.time()
            # every stage started in this block carries the label, so the saved metrics name their step
            SparkSession.getActiveSession().sparkContext.setJobDescription(label)
            print(f"[wikiwatch] {label} ...", flush=True)

        def __exit__(self, *exc):
            log[label] = round(time.time() - self.t, 1)
            print(f"[wikiwatch] {label}: {log[label]} s", flush=True)
    return _T()


def stage_metrics(spark: SparkSession) -> list:
    """Per-stage metrics from the driver's own Spark UI REST API: what crossed the shuffle, measured."""
    import urllib.request
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            stages = json.load(r)
    except Exception as e:  # noqa: BLE001 - metrics are a bonus, never fail the job for them
        print(f"[wikiwatch] stage metrics unavailable: {e}", flush=True)
        return []
    keep = ("stageId", "description", "name", "numTasks", "executorRunTime", "inputBytes", "inputRecords", "outputBytes",
            "outputRecords", "shuffleReadBytes", "shuffleReadRecords", "shuffleWriteBytes", "shuffleWriteRecords",
            "memoryBytesSpilled", "diskBytesSpilled")
    return [{k: st.get(k) for k in keep} for st in sorted(stages, key=lambda x: x["stageId"])]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True, help="root holding pageviews/ and mediawiki_history/")
    ap.add_argument("--lake", required=True, help="output root for silver/ and gold/")
    ap.add_argument("--start", required=True, help="first day (UTC) of the analysis window, YYYY-MM-DD")
    ap.add_argument("--end", required=True, help="last day (UTC), inclusive")
    ap.add_argument("--stages", default="silver,gold",
                    help="comma list: silver_pageviews, silver_edits, gold ('silver' = both silver stages)")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("wikiwatch-batch")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))
             # silver writes replace only the date partitions they produce, so months can be parsed in
             # separate runs (e.g. while later months are still downloading)
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    lake, log = a.lake.rstrip("/"), {}
    stages = set(a.stages.split(","))
    if "silver" in stages:
        stages |= {"silver_pageviews", "silver_edits"}

    if "silver_pageviews" in stages:
        with timed("silver_pageviews", log):
            lines = B.read_pageview_lines(spark, pageview_paths(a.raw, a.start, a.end))
            pv = B.parse_pageviews(lines).where(F.col("date").between(a.start, a.end))
            pv.write.mode("overwrite").partitionBy("date").parquet(f"{lake}/silver/pageviews")
    if "silver_edits" in stages:
        with timed("silver_edits", log):
            hist = B.read_history(spark, history_paths(a.raw, a.start, a.end))
            B.silver_edits(hist).write.mode("overwrite").partitionBy("date").parquet(f"{lake}/silver/edits")

    if "gold" in stages:
        pv = spark.read.parquet(f"{lake}/silver/pageviews")
        edits = spark.read.parquet(f"{lake}/silver/edits")
        data_end_hour = pv.agg(F.max("hour_start")).first()[0].strftime("%Y-%m-%d %H:%M:%S")
        human_articles = edits.where((F.col("ns") == 0) & ~F.col("is_bot")
                                     & F.col("date").between(a.start, a.end))
        with timed("gold_page_hour", log):
            B.page_hour(pv, B.titles_needed(human_articles)).write.mode("overwrite").option("partitionOverwriteMode", "static") \
                .partitionBy("date").parquet(f"{lake}/gold/page_hour")
        ph = spark.read.parquet(f"{lake}/gold/page_hour")
        with timed("gold_page_day", log):
            B.page_day(ph).write.mode("overwrite").option("partitionOverwriteMode", "static").parquet(f"{lake}/gold/page_day")
        pd_ = spark.read.parquet(f"{lake}/gold/page_day")
        with timed("gold_resolve_titles", log):
            edits = B.resolve_titles(edits, pd_)
            moved = edits.where("retitled").groupBy("page_id").count().collect()
            log["edits_retitled"], log["pages_retitled"] = sum(r["count"] for r in moved), len(moved)
        with timed("gold_incidents", log):
            inc = B.build_incidents(edits, a.start, a.end)
            B.incident_exposure(inc, ph, data_end_hour).write.mode("overwrite").option("partitionOverwriteMode", "static").parquet(f"{lake}/gold/incidents")
        inc = spark.read.parquet(f"{lake}/gold/incidents")
        with timed("gold_edits", log):
            B.edit_features(edits, ph, pd_, inc, a.start, a.end).write.mode("overwrite").option("partitionOverwriteMode", "static") \
                .partitionBy("date").parquet(f"{lake}/gold/edits")
        with timed("gold_daily", log):
            eg = spark.read.parquet(f"{lake}/gold/edits")
            B.daily_summary(pv, eg, inc).coalesce(1).write.mode("overwrite").option("partitionOverwriteMode", "static").parquet(f"{lake}/gold/daily")

    log.update(window=[a.start, a.end], spark=spark.version,
               executors=spark.sparkContext.defaultParallelism)
    print("[wikiwatch] timings " + json.dumps(log), flush=True)
    stages_out = stage_metrics(spark)
    if stages_out:
        spark.createDataFrame([(json.dumps({"timings": log, "stages": stages_out}),)], ["value"]) \
            .coalesce(1).write.mode("overwrite").text(f"{lake}/runs/batch_{a.start}_{a.end}_{'-'.join(sorted(stages))}")
        print(f"[wikiwatch] saved metrics for {len(stages_out)} stages", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()

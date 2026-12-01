"""EDA at scale: Spark profiles the full silver/gold tables into small summary tables; the notebook
(notebooks/eda.py) charts them on a laptop. Nothing here is sampled unless it says so.

  <lake>/eda/<name>/   one small Parquet table per profile:
    shape              rows / columns / distinct keys per table
    missing            null (and empty) share for every column of silver/edits and gold/incidents
    pv_daily           views per day by access (desktop / mobile)
    pv_hist            distribution of views per (page, hour): log2 bins          (sampled: 1 day)
    pv_top             the 25 most-viewed titles (outliers: Main_Page, Special:Search, "-")
    pv_odd             views to non-article titles (Special:, File:, "-", ...) per day
    raw_lines          one raw day: lines by project family + malformed lines   (sampled: 1 day)
    edits_by_type      edits, revert rate, median time to revert by namespace x editor type
    edit_hist          bytes added/removed per edit: signed log2 bins, by reverted or not
    revert_hist        time to revert: log2 bins of seconds
    incident_hist      incident exposure: log2 bins of views
    incident_top       the 50 incidents with the most exposure
    editor_top         the 25 busiest editors (are they bots?)
    page_spikes        the 50 biggest one-day traffic spikes (spike ratio vs trailing week)

  spark-submit spark/eda_job.py --lake gs://.../lake --raw gs://.../raw --sample-day 2026-10-15
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from wikiwatch.paths import pageview_paths


def log2_bin(col):
    """x < 1 -> 0; otherwise floor(log2(x)) + 1, so bin k holds [2^(k-1), 2^k).
    (Exposure is fractional: a bad version live for minutes on a quiet page may be seen 0.3 times.)"""
    return F.when(col < 1, F.lit(0)).otherwise(F.floor(F.log2(col)).cast("int") + 1)


def spikes(pday: DataFrame, n: int = 50, min_views: int = 10000, min_prev7_avg: float = 100.0) -> DataFrame:
    """The n biggest one-day jumps over the trailing week.

    Only days with a full trailing week inside the data: on the first 7 days every page has prev7_avg 0
    and would look like a spike. Only pages that already averaged >= min_prev7_avg views/day, so a
    brand-new article (no history at all) isn't ranked as a spike.
    """
    first = pday.agg(F.min("date")).first()[0]
    return (pday.where((F.col("date") >= F.date_add(F.lit(first), 7)) & (F.col("views") >= min_views)
                       & (F.col("prev7_avg") >= min_prev7_avg))
            .orderBy(F.desc("spike_ratio")).limit(n))


def missing(df: DataFrame, table: str) -> DataFrame:
    """Share of nulls (and empty strings / empty arrays) per column. One pass, one row out."""
    n = F.count(F.lit(1))
    exprs = []
    for f in df.schema.fields:
        c = F.col(f.name)
        empty = c.isNull()
        t = f.dataType.simpleString()
        if t == "string":
            empty = empty | (F.length(c) == 0)
        elif t.startswith("array"):
            empty = empty | (F.size(c) == 0)
        exprs.append(F.sum(empty.cast("long")).alias(f.name))
    row = df.agg(n.alias("_rows"), *exprs).first().asDict()
    rows = [(table, k, row[k], row["_rows"]) for k in row if k != "_rows"]
    return df.sparkSession.createDataFrame(rows, "table_name string, column_name string, missing long, rows long") \
        .withColumn("missing_share", F.col("missing") / F.col("rows"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--raw", required=True)
    ap.add_argument("--sample-day", default="2026-10-15")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("wikiwatch-eda").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    lake = a.lake.rstrip("/")
    pv = spark.read.parquet(f"{lake}/silver/pageviews")
    ed = spark.read.parquet(f"{lake}/silver/edits")
    inc = spark.read.parquet(f"{lake}/gold/incidents")
    pday = spark.read.parquet(f"{lake}/gold/page_day")
    window = ed.agg(F.min("date"), F.max("date")).first()
    w_edits = ed.where(F.col("date").between(pv.agg(F.min("date")).first()[0], pv.agg(F.max("date")).first()[0]))

    def save(name: str, df: DataFrame) -> None:
        df.coalesce(1).write.mode("overwrite").parquet(f"{lake}/eda/{name}")
        print(f"[wikiwatch-eda] {name}", flush=True)

    save("shape", spark.createDataFrame([
        # approx (HyperLogLog, ~2% error): an exact distinct over 4.6B rows would shuffle all of them
        ("silver/pageviews", pv.count(), len(pv.columns), pv.agg(F.approx_count_distinct("title")).first()[0]),
        ("silver/edits (window)", w_edits.count(), len(ed.columns), w_edits.select("page_id").distinct().count()),
        ("gold/incidents", inc.count(), len(inc.columns), inc.select("page_id").distinct().count()),
        ("gold/page_day", pday.count(), len(pday.columns), pday.select("title").distinct().count()),
    ], "table_name string, rows long, columns int, distinct_pages long"))
    save("missing", missing(w_edits, "silver/edits").unionByName(missing(inc, "gold/incidents")))

    save("pv_daily", pv.groupBy("date").pivot("access", ["desktop", "mobile"]).agg(F.sum("views")).orderBy("date"))
    # one day (a full 3-month page-hour histogram would shuffle every row to merge desktop + mobile)
    save("pv_hist", pv.where(F.col("date") == a.sample_day).groupBy("title", "hour_start").agg(F.sum("views").alias("v"))
         .groupBy(log2_bin(F.col("v")).alias("log2_bin")).agg(F.count("*").alias("page_hours"), F.sum("v").alias("views"))
         .orderBy("log2_bin"))
    # exact top 25 without shuffling 4.6B rows: candidates = titles with >= 1,000 views in some hour
    # (a tiny set; any 3-month top-25 title clears that easily), then exact sums for candidates only
    cand = pv.where(F.col("views") >= 1000).select("title").distinct()
    save("pv_top", pv.join(F.broadcast(cand), "title", "left_semi").groupBy("title")
         .agg(F.sum("views").alias("views")).orderBy(F.desc("views")).limit(25))
    kind = (F.when(F.col("title") == "Main_Page", "Main_Page").when(F.col("title") == "-", "'-' (no title)")
             .when(F.col("title").startswith("Special:"), "Special:")
             .when(F.col("title").rlike("^(File|Category|Wikipedia|Template|Help|Portal|Talk|User|User_talk):"), "other namespaces")
             .otherwise("articles"))
    save("pv_odd", pv.groupBy("date", kind.alias("kind")).agg(F.sum("views").alias("views")).orderBy("date", "kind"))

    raw = spark.read.text(pageview_paths(a.raw, a.sample_day, a.sample_day))
    parts = F.split("value", " ")
    fam = (F.when(F.size(parts) != 4, "malformed").when(parts[0] == "en", "en (desktop)")
            .when(parts[0] == "en.m", "en.m (mobile)").when(parts[0].startswith("en."), "other English projects")
            .otherwise("other languages"))
    save("raw_lines", raw.groupBy(fam.alias("family")).agg(F.count("*").alias("lines"),
         F.sum(F.when(F.size(parts) == 4, parts[2].cast("long"))).alias("views")))

    save("edits_by_type", w_edits.groupBy(F.when(F.col("ns") == 0, "article").otherwise("other").alias("namespace"), "editor_type")
         .agg(F.count("*").alias("edits"), F.avg(F.col("is_reverted").cast("double")).alias("revert_rate"),
              F.expr("percentile_approx(secs_to_revert, 0.5)").alias("median_secs_to_revert"))
         .orderBy("namespace", F.desc("edits")))
    signed = F.when(F.col("bytes_diff") < 0, -log2_bin(-F.col("bytes_diff"))).otherwise(log2_bin(F.col("bytes_diff")))
    arts = w_edits.where((F.col("ns") == 0) & ~F.col("is_bot"))
    save("edit_hist", arts.groupBy(signed.alias("signed_log2_bytes"), "is_reverted").agg(F.count("*").alias("edits"))
         .orderBy("signed_log2_bytes"))
    save("revert_hist", arts.where(F.col("is_reverted")).groupBy(log2_bin(F.col("secs_to_revert")).alias("log2_secs"))
         .agg(F.count("*").alias("edits")).orderBy("log2_secs"))
    save("incident_hist", inc.groupBy(log2_bin(F.col("exposure_views")).alias("log2_views"))
         .agg(F.count("*").alias("incidents"), F.sum("exposure_views").alias("exposure")).orderBy("log2_views"))
    save("incident_top", inc.orderBy(F.desc("exposure_views")).limit(50).select(
        "incident_id", "title", "start_ts", "duration_s", "editor_type", "n_bad_edits", "reverter_kind",
        "exposure_views", "truncated", F.substring("bad_comment", 1, 120).alias("bad_comment"),
        F.substring("revert_comment", 1, 120).alias("revert_comment")))
    save("editor_top", w_edits.groupBy("user_text", "is_bot", "editor_type").agg(F.count("*").alias("edits"))
         .orderBy(F.desc("edits")).limit(25))
    save("page_spikes", spikes(pday))
    print(f"[wikiwatch-eda] done; edit dates {window[0]}..{window[1]}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()

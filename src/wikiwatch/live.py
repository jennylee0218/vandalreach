"""Transforms for the live stream job (spark/stream_job.py). They take DataFrames, so the same code
runs on streams and, in tests, on small static DataFrames.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BooleanType, IntegerType, LongType, StringType, StructField,
                               StructType)

from wikiwatch.features import add_features

META = StructType([StructField("id", StringType()), StructField("dt", StringType()), StructField("stream", StringType())])
RECENTCHANGE = StructType([
    StructField("meta", META), StructField("id", LongType()), StructField("type", StringType()),
    StructField("namespace", IntegerType()), StructField("title", StringType()), StructField("comment", StringType()),
    StructField("timestamp", LongType()), StructField("user", StringType()), StructField("bot", BooleanType()),
    StructField("minor", BooleanType()), StructField("patrolled", BooleanType()),
    StructField("length", StructType([StructField("old", LongType()), StructField("new", LongType())])),
    StructField("revision", StructType([StructField("old", LongType()), StructField("new", LongType())])),
])
REVISION_CREATE = StructType([
    StructField("meta", META), StructField("page_id", LongType()), StructField("page_title", StringType()),
    StructField("page_namespace", IntegerType()), StructField("rev_id", LongType()),
    StructField("rev_timestamp", StringType()), StructField("rev_len", LongType()),
    StructField("performer", StructType([
        StructField("user_text", StringType()), StructField("user_id", LongType()),
        StructField("user_is_bot", BooleanType()), StructField("user_edit_count", LongType()),
        StructField("user_registration_dt", StringType()), StructField("user_groups", ArrayType(StringType()))])),
])
REVERT_TAGS = StructType([
    StructField("meta", META), StructField("page_title", StringType()), StructField("page_namespace", IntegerType()),
    StructField("rev_id", LongType()), StructField("rev_timestamp", StringType()),
    StructField("tags", ArrayType(StringType())), StructField("added_tags", ArrayType(StringType())),
])

IP_RE = r"^(\d{1,3}(\.\d{1,3}){3}|[0-9A-Fa-f:]+:[0-9A-Fa-f:]*)$"
NEWCOMER_MAX_EDITS = 10   # same cut as the batch job


def prepare_edits(rc: DataFrame) -> DataFrame:
    """recentchange -> human article edits with bytes +/-. Event time = the edit's timestamp."""
    return (rc.where(F.col("type").isin("edit", "new") & (F.col("namespace") == 0)
                     & ~F.coalesce(F.col("bot"), F.lit(False)) & F.col("revision.new").isNotNull())
              .select(F.col("meta.id").alias("event_id"),
                      F.col("revision.new").alias("rev_id"),
                      F.regexp_replace("title", " ", "_").alias("title"),   # pageview titles use underscores
                      F.col("user").alias("user_text"), "comment",
                      F.coalesce(F.col("minor"), F.lit(False)).alias("minor"),
                      F.col("length.new").alias("bytes"),
                      (F.col("length.new") - F.coalesce(F.col("length.old"), F.lit(0))).alias("bytes_diff"),
                      F.timestamp_seconds("timestamp").alias("ts")))


def prepare_editors(rcr: DataFrame) -> DataFrame:
    """revision-create -> the editor's experience at the moment of the edit."""
    return (rcr.where(F.col("page_namespace") == 0)
               .select(F.col("rev_id").alias("c_rev_id"),
                       F.to_timestamp("rev_timestamp").alias("c_ts"),
                       F.col("performer.user_edit_count").alias("user_rev_count"),
                       F.to_timestamp("performer.user_registration_dt").alias("user_reg_ts"),
                       F.coalesce(F.col("performer.user_is_bot"), F.lit(False)).alias("c_is_bot")))


def join_editors(edits: DataFrame, editors: DataFrame) -> DataFrame:
    """Stream-stream inner join on rev_id; the time bound lets Spark drop state older than the watermark."""
    j = edits.join(editors, F.expr("rev_id = c_rev_id AND c_ts BETWEEN ts - INTERVAL 5 MINUTES AND ts + INTERVAL 5 MINUTES"))
    return j.where(~F.col("c_is_bot")).withColumn("editor_type", editor_type_expr()).withColumn(
        "account_age_days",
        F.when(F.col("user_reg_ts").isNull(), F.lit(None).cast("double"))
         .otherwise((F.unix_timestamp("ts") - F.unix_timestamp("user_reg_ts")) / 86400.0),
    ).drop("c_rev_id", "c_ts", "c_is_bot")


def editor_type_expr():
    u = F.coalesce(F.col("user_text"), F.lit(""))
    return (F.when(u.startswith("~"), "temporary")              # temporary accounts: "~2026-12345-67"
             .when(u.rlike(IP_RE), "ip")
             .when(F.coalesce(F.col("user_rev_count"), F.lit(0)) <= NEWCOMER_MAX_EDITS, "newcomer")
             .otherwise("registered"))


def score(batch: DataFrame, traffic: DataFrame, model, traffic_hour: str) -> DataFrame:
    """One micro-batch: + newest page traffic (stream-static join) + model -> p_revert and priority.

    priority = p_revert x views in the newest traffic hour: the reader views per hour a bad edit would
    collect if nobody looked at it. That is the number the review queue sorts on.
    """
    j = batch.join(traffic.select("title", F.col("views").alias("views_lag3h")), "title", "left") \
             .withColumn("views_lag3h", F.coalesce(F.col("views_lag3h"), F.lit(0)))
    p1 = F.udf(lambda v: float(v[1]), "double")
    out = model.transform(add_features(j)).withColumn("p_revert", p1("probability"))
    return out.select(
        "rev_id", "title", "ts", "user_text", "editor_type", "user_rev_count", "account_age_days",
        "bytes", "bytes_diff", "minor", "comment", F.col("views_lag3h").alias("views_per_hour"),
        F.lit(traffic_hour).alias("traffic_hour"), "p_revert",
        (F.col("p_revert") * F.col("views_lag3h")).alias("priority"),
        F.current_timestamp().alias("scored_at"),
    )


def prepare_reverts(rt: DataFrame) -> DataFrame:
    """revision-tags-change -> (reverted rev_id, when it was reverted)."""
    return (rt.where(F.array_contains("added_tags", "mw-reverted") & (F.col("page_namespace") == 0))
              .select(F.col("meta.id").alias("event_id"), "rev_id",
                      F.regexp_replace("page_title", " ", "_").alias("title"),
                      F.to_timestamp("rev_timestamp").alias("edit_ts"),
                      F.to_timestamp("meta.dt").alias("reverted_at")))


def window_stats(edits: DataFrame, minutes: int = 5) -> DataFrame:
    """Tumbling windows of edit activity (append-only after the watermark closes a window)."""
    return (edits.groupBy(F.window("ts", f"{minutes} minutes").alias("w"))
                 .agg(F.count("*").alias("edits"),
                      F.sum((F.col("user_text").startswith("~")).cast("int")).alias("temporary_edits"),
                      F.sum((F.col("bytes_diff") <= -500).cast("int")).alias("big_removals"))
                 .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                         "edits", "temporary_edits", "big_removals"))

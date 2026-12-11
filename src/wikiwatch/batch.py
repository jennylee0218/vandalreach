"""Spark transforms for the batch pipeline (raw dumps -> silver -> gold).

Every function takes and returns DataFrames, so each one is tested on a small hand-checked sample in
tests/spark/test_batch.py. Each docstring says what crosses the shuffle.

Runs on Spark 3.5 with Python 3.8 (local Docker image) and 3.11 (Dataproc 2.2). The session time zone
must be UTC.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from wikiwatch.history_schema import HISTORY_COLUMNS

PV_FILE = r"pageviews-(\d{8})-(\d{2})0000\.gz"
NEWCOMER_MAX_EDITS = 10          # "newcomer" = an account with at most this many edits so far
REVERT_WINDOW_S = 48 * 3600      # model label: reverted within 48 hours


# ---------------------------------------------------------------- readers
def read_pageview_lines(spark: SparkSession, paths) -> DataFrame:
    """One row per dump line + the file it came from. gzip is not splittable: one task per file."""
    return spark.read.text(paths).withColumn("path", F.input_file_name())


def read_history(spark: SparkSession, paths) -> DataFrame:
    """78 tab-separated string columns, no header, no quoting (tabs/newlines inside text are escaped).
    bz2 IS splittable, so Spark reads each ~570 MB monthly file with many tasks."""
    schema = StructType([StructField(c, StringType(), True) for c in HISTORY_COLUMNS])
    return spark.read.csv(paths, schema=schema, sep="\t", quote="", header=False)


# ---------------------------------------------------------------- silver
def parse_pageviews(lines: DataFrame) -> DataFrame:
    """Dump lines (`value`, `path`) -> (date, hour_start, title, access, views) for English Wikipedia.

    Keeps `en` (desktop) and `en.m` (mobile web + apps). A file is named after the END of its hour
    (checked against the REST API), so hour_start = file time - 1 hour.
    Shuffle: none (map-only).
    """
    parts = F.split("value", " ")
    stamp = F.concat(F.regexp_extract("path", PV_FILE, 1), F.regexp_extract("path", PV_FILE, 2))
    df = lines.select(
        parts.getItem(0).alias("domain"),
        parts.getItem(1).alias("title"),
        parts.getItem(2).cast("long").alias("views"),
        F.size(parts).alias("n_fields"),
        F.to_timestamp(stamp, "yyyyMMddHH").alias("file_hour"),
    )
    df = df.where((F.col("n_fields") == 4) & F.col("domain").isin("en", "en.m") & F.col("views").isNotNull())
    df = df.withColumn("hour_start", F.expr("file_hour - INTERVAL 1 HOUR"))
    return df.select(
        F.to_date("hour_start").alias("date"),
        "hour_start",
        "title",
        F.when(F.col("domain") == "en", F.lit("desktop")).otherwise(F.lit("mobile")).alias("access"),
        "views",
    )


def _bool(c: str):
    return F.coalesce(F.col(c) == F.lit("true"), F.lit(False))


def _ts(c: str):
    # "2026-09-01 00:00:07.0" -> drop the fraction
    return F.to_timestamp(F.substring(c, 1, 19), "yyyy-MM-dd HH:mm:ss")


def silver_edits(history: DataFrame) -> DataFrame:
    """History rows -> one typed row per edit (revision create), every namespace. Shuffle: none."""
    r = history.where((F.col("event_entity") == "revision") & (F.col("event_type") == "create"))
    out = r.select(
        F.col("revision_id").cast("long").alias("rev_id"),
        F.col("revision_parent_id").cast("long").alias("parent_id"),
        _ts("event_timestamp").alias("ts"),
        F.col("page_id").cast("long").alias("page_id"),
        F.col("page_title_historical").alias("title"),
        F.col("page_title").alias("title_now"),  # as of the snapshot; see resolve_titles
        F.col("page_namespace_historical").cast("int").alias("ns"),
        F.col("event_user_text_historical").alias("user_text"),
        _bool("event_user_is_anonymous").alias("is_anon"),
        _bool("event_user_is_temporary").alias("is_temp"),
        F.coalesce(F.length("event_user_is_bot_by_historical") > 0, F.lit(False)).alias("is_bot"),
        F.split("event_user_groups_historical", ",").alias("user_groups"),
        _ts("event_user_registration_timestamp").alias("user_reg_ts"),
        F.col("event_user_revision_count").cast("long").alias("user_rev_count"),
        F.col("revision_text_bytes").cast("long").alias("bytes"),
        F.col("revision_text_bytes_diff").cast("long").alias("bytes_diff"),
        _bool("revision_minor_edit").alias("minor"),
        F.col("event_comment").alias("comment"),
        F.coalesce(F.split("revision_tags", ","), F.array().cast("array<string>")).alias("tags"),
        _bool("revision_is_identity_reverted").alias("is_reverted"),
        F.col("revision_first_identity_reverting_revision_id").cast("long").alias("reverting_rev_id"),
        F.col("revision_seconds_to_identity_revert").cast("long").alias("secs_to_revert"),
        _bool("revision_is_identity_revert").alias("is_revert"),
        _bool("revision_is_deleted_by_page_deletion").alias("page_deleted_later"),
    )
    out = out.withColumn(
        "editor_type",
        F.when(F.col("is_bot"), "bot")
        .when(F.col("is_temp"), "temporary")
        .when(F.col("is_anon"), "ip")
        .when(F.coalesce(F.col("user_rev_count"), F.lit(0)) <= NEWCOMER_MAX_EDITS, "newcomer")
        .otherwise("registered"),
    )
    return out.withColumn("date", F.to_date("ts"))


# ---------------------------------------------------------------- gold
def page_hour(pageviews: DataFrame, titles: DataFrame) -> DataFrame:
    """Hourly views (desktop + mobile) for the titles we need (those edited in the window).

    Shuffle: the distinct edited titles are broadcast to every task, so the left-semi join drops
    unneeded pageview rows BEFORE anything moves; only surviving rows cross, keyed by (title, hour).
    """
    keep = F.broadcast(titles.select("title").distinct())
    pv = pageviews.join(keep, "title", "left_semi")
    return pv.groupBy("title", "date", "hour_start").agg(
        F.sum("views").alias("views"),
        F.sum(F.when(F.col("access") == "desktop", F.col("views")).otherwise(0)).alias("views_desktop"),
        F.sum(F.when(F.col("access") == "mobile", F.col("views")).otherwise(0)).alias("views_mobile"),
    )


def page_day(ph: DataFrame) -> DataFrame:
    """Daily views per title, with a trailing 7-day average and a spike ratio (window function).

    The window is a RANGE over day numbers, so days with zero views (no row) count as zero.
    Shuffle: page_hour rows by (title, date) for the sum, then by title for the window.
    """
    d = ph.groupBy("title", "date").agg(F.sum("views").alias("views"))
    d = d.withColumn("day_n", F.datediff("date", F.lit("1970-01-01")))
    w = Window.partitionBy("title").orderBy("day_n").rangeBetween(-7, -1)
    d = d.withColumn("prev7_sum", F.coalesce(F.sum("views").over(w), F.lit(0)))
    d = d.withColumn("prev7_avg", F.col("prev7_sum") / 7.0)
    return d.withColumn("spike_ratio", F.col("views") / (F.col("prev7_avg") + 1.0)).drop("day_n", "prev7_sum")


def _two_titles(edits: DataFrame):
    """Article edits whose title at the time differs from the page's current title."""
    return F.coalesce((F.col("ns") == 0) & F.col("title_now").isNotNull() & (F.col("title") != F.col("title_now")),
                      F.lit(False))


def titles_needed(human_articles: DataFrame) -> DataFrame:
    """Titles page_hour must cover: every edited title, plus the current title wherever the two differ,
    so resolve_titles can compare them. Shuffle: none here (page_hour takes the distinct set)."""
    now = human_articles.where(_two_titles(human_articles)).select(F.col("title_now").alias("title"))
    return human_articles.select("title").unionByName(now)


def resolve_titles(edits: DataFrame, pd_: DataFrame) -> DataFrame:
    """Give each article edit the title readers were actually using that day.

    The history dump's title-at-edit-time can be wrong. In Aug-Oct 2026 a page-move vandal's titles
    ("This_article_was_hacked_by_...") stayed on 7,101 edits to 45 pages (Tim Curry, Helen Haines, ...)
    for weeks after the moves were undone, so those edits matched no pageviews. Where the two titles
    differ, keep whichever had more views that day; a tie keeps the title at the time, because before a
    real rename the new title has no views yet.
    Shuffle: only the article edits with two titles (well under 1%) are joined; the titles they name are
    broadcast so page_day is pruned before anything moves.
    """
    two = _two_titles(edits)
    cand = edits.where(two)
    names = cand.select(F.col("title").alias("t")).unionByName(cand.select(F.col("title_now").alias("t"))).distinct()
    pdc = pd_.join(F.broadcast(names), pd_["title"] == names["t"], "left_semi").select("title", "date", "views")
    old = pdc.select("title", "date", F.col("views").alias("v_then"))
    now = pdc.select(F.col("title").alias("title_now"), "date", F.col("views").alias("v_now"))
    use_now = F.coalesce("v_now", F.lit(0)) > F.coalesce("v_then", F.lit(0))
    fixed = (cand.join(old, ["title", "date"], "left").join(now, ["title_now", "date"], "left")
             .withColumn("retitled", use_now)
             .withColumn("title", F.when(use_now, F.col("title_now")).otherwise(F.col("title"))))
    cols = edits.columns + ["retitled"]
    return edits.where(~two).withColumn("retitled", F.lit(False)).select(*cols).unionByName(fixed.select(*cols))


def build_incidents(edits: DataFrame, window_start: str, window_end: str) -> DataFrame:
    """Reverted article edits grouped by the revision that reverted them: one incident = one bad stretch.

    An incident starts at its first reverted edit and ends at the revert. Only article namespace (0),
    non-bot editors, and bad stretches that start inside [window_start, window_end].
    Shuffle: reverted edits (a few % of all) by reverting_rev_id; then the much smaller set of
    reverting revisions (is_revert) by rev_id for the join that adds who reverted.
    """
    bad = edits.where(
        F.col("is_reverted") & (F.col("ns") == 0) & ~F.col("is_bot")
        & F.col("reverting_rev_id").isNotNull() & F.col("secs_to_revert").isNotNull()
    ).withColumn("revert_ts", F.expr("timestamp_seconds(unix_timestamp(ts) + secs_to_revert)"))
    inc = bad.groupBy("reverting_rev_id").agg(
        F.min("page_id").alias("page_id"),
        F.min_by("title", "ts").alias("title"),
        F.min("ts").alias("start_ts"),
        F.max("revert_ts").alias("end_ts"),
        F.count("*").alias("n_bad_edits"),
        F.min_by("rev_id", "ts").alias("first_rev_id"),
        F.min_by("editor_type", "ts").alias("editor_type"),
        F.min_by("user_text", "ts").alias("first_editor"),
        F.size(F.collect_set("user_text")).alias("n_editors"),
        F.sum(F.abs("bytes_diff")).alias("bytes_changed"),
        F.min_by("comment", "ts").alias("bad_comment"),
    )
    inc = inc.where(F.to_date("start_ts").between(F.lit(window_start), F.lit(window_end)))
    reverters = edits.where(F.col("is_revert")).select(
        F.col("rev_id").alias("reverting_rev_id"),
        F.col("user_text").alias("reverter"),
        F.col("is_bot").alias("reverter_is_bot"),
        F.col("comment").alias("revert_comment"),
        F.col("tags").alias("revert_tags"),
    )
    inc = inc.join(reverters, "reverting_rev_id", "left")
    tag = lambda t: F.coalesce(F.array_contains("revert_tags", t), F.lit(False))  # noqa: E731
    kind = (
        F.when(F.col("reverter") == "ClueBot NG", "ClueBot NG")
        .when(F.coalesce(F.col("reverter_is_bot"), F.lit(False)), "other bot")
        .when(tag("huggle"), "Huggle")
        .when(tag("twinkle"), "Twinkle")
        .when(tag("ultraviolet") | tag("RedWarn"), "Ultraviolet/RedWarn")
        .when(tag("mw-rollback"), "rollback")
        .when(tag("mw-undo"), "undo")
        .when(F.col("reverter").isNull(), "unknown")
        .otherwise("manual")
    )
    return (inc.withColumnRenamed("reverting_rev_id", "incident_id")
               .withColumn("duration_s", F.expr("unix_timestamp(end_ts) - unix_timestamp(start_ts)"))
               .withColumn("reverter_kind", kind))


def incident_hours(inc: DataFrame) -> DataFrame:
    """Explode each incident into the clock hours it overlaps, with seconds of overlap. Shuffle: none."""
    start_h = F.date_trunc("hour", "start_ts")
    last_h = F.date_trunc("hour", F.expr("end_ts - INTERVAL 1 SECOND"))
    hours = F.sequence(start_h, F.greatest(start_h, last_h), F.expr("INTERVAL 1 HOUR"))
    x = inc.where(F.col("end_ts") > F.col("start_ts")).select(
        "incident_id", "title", "start_ts", "end_ts", F.explode(hours).alias("hour_start"))
    overlap = F.expr("unix_timestamp(least(end_ts, hour_start + INTERVAL 1 HOUR))"
                     " - unix_timestamp(greatest(start_ts, hour_start))")
    return x.withColumn("overlap_s", overlap).drop("start_ts", "end_ts")


def incident_exposure(inc: DataFrame, ph: DataFrame, data_end_hour: str) -> DataFrame:
    """Estimated views of the bad version: sum over hours of views x (overlap seconds / 3600).

    Views within an hour are assumed uniform. `truncated` marks incidents that outlast the pageview data.
    Shuffle: incident-hours and page_hour rows meet on (title, hour_start); then one row per incident.
    """
    ih = incident_hours(inc)
    # Only pages that had an incident can contribute. Broadcasting their (few) titles drops the rest of
    # page_hour BEFORE the join, so the shuffle moves a fraction of it instead of every row.
    ph_inc = ph.join(F.broadcast(ih.select("title").distinct()), "title", "left_semi")
    j = ih.join(ph_inc.select("title", "hour_start", "views"), ["title", "hour_start"], "left")
    e = j.groupBy("incident_id").agg(
        F.sum(F.coalesce(F.col("views"), F.lit(0)) * F.col("overlap_s") / 3600.0).alias("exposure_views"),
        F.count("*").alias("hours_spanned"),
    )
    out = inc.join(e, "incident_id", "left").fillna({"exposure_views": 0.0, "hours_spanned": 0})
    return out.withColumn("truncated", F.col("end_ts") > F.expr(f"timestamp'{data_end_hour}' + INTERVAL 1 HOUR"))


def prev7d_views(pairs: DataFrame, pd_: DataFrame) -> DataFrame:
    """Average daily views over the 7 days before each (title, date). Zero-view days count as zero.
    Shuffle: 7 exploded rows per (title, date) pair meet page_day on (title, day)."""
    x = pairs.select("title", "date", F.explode(F.sequence(F.date_sub("date", 7), F.date_sub("date", 1))).alias("d"))
    j = x.join(pd_.select("title", F.col("date").alias("d"), "views"), ["title", "d"], "left")
    return j.groupBy("title", "date").agg((F.sum(F.coalesce("views", F.lit(0))) / 7.0).alias("views_prev7d_avg"))


def edit_features(edits: DataFrame, ph: DataFrame, pd_: DataFrame, inc: DataFrame,
                  window_start: str, window_end: str) -> DataFrame:
    """One row per human article edit in the window: features for the risk model, the label, and the
    exposure of the incident it started (0 if none).

    Traffic features use only data a live system would have: views in the clock hour 3 hours before the
    edit (pageview files appear ~3 h late) and the 7-day average before the edit's day.
    Shuffle: edits meet page_hour on (title, hour), the 7-day table on (title, date), incidents on rev_id.
    """
    e = edits.where((F.col("ns") == 0) & ~F.col("is_bot") & F.col("date").between(window_start, window_end))
    e = e.withColumn("hour_start", F.date_trunc("hour", "ts"))
    lag3 = ph.select("title", F.expr("hour_start + INTERVAL 3 HOURS").alias("hour_start"),
                     F.col("views").alias("views_lag3h"))
    e = e.join(lag3, ["title", "hour_start"], "left")
    e = e.join(prev7d_views(e.select("title", "date").distinct(), pd_), ["title", "date"], "left")
    first = inc.select(F.col("first_rev_id").alias("rev_id"), "incident_id", "exposure_views")
    e = e.join(first, "rev_id", "left")
    comment = F.coalesce(F.col("comment"), F.lit(""))
    return e.select(
        "rev_id", "ts", "date", "hour_start", "page_id", "title", "user_text", "editor_type",
        "bytes", "bytes_diff", "minor", "tags", "comment",
        F.coalesce("views_lag3h", F.lit(0)).alias("views_lag3h"),
        F.coalesce("views_prev7d_avg", F.lit(0.0)).alias("views_prev7d_avg"),
        F.coalesce("user_rev_count", F.lit(0)).alias("user_rev_count"),
        F.expr("CASE WHEN user_reg_ts IS NULL THEN NULL "
               "ELSE (unix_timestamp(ts) - unix_timestamp(user_reg_ts)) / 86400.0 END").alias("account_age_days"),
        (F.length(F.trim(comment)) == 0).alias("comment_empty"),
        comment.rlike(r"^/\*.*\*/\s*$").alias("comment_section_only"),
        F.coalesce(F.array_contains("tags", "mobile edit"), F.lit(False)).alias("mobile_edit"),
        F.coalesce(F.array_contains("tags", "visualeditor"), F.lit(False)).alias("visual_editor"),
        F.hour("ts").alias("hour_of_day"),
        "is_reverted", "secs_to_revert",
        (F.col("is_reverted") & (F.col("secs_to_revert") <= REVERT_WINDOW_S)).alias("label_reverted_48h"),
        "incident_id",
        F.coalesce("exposure_views", F.lit(0.0)).alias("exposure_views"),
    )


def daily_summary(pageviews: DataFrame, edits_gold: DataFrame, incidents: DataFrame) -> DataFrame:
    """One row per day: total English Wikipedia views, human article edits, reverted share, exposure.
    Shuffle: tiny; each task pre-aggregates to a few rows per date before anything moves."""
    v = pageviews.groupBy("date").agg(F.sum("views").alias("views_total"),
                                      F.sum(F.when(F.col("access") == "mobile", F.col("views"))).alias("views_mobile"))
    e = edits_gold.groupBy("date").agg(
        F.count("*").alias("edits"),
        F.sum(F.col("is_reverted").cast("int")).alias("edits_reverted"),
        F.sum((F.col("editor_type") == "temporary").cast("int")).alias("edits_temporary"),
        F.sum((F.col("editor_type") == "ip").cast("int")).alias("edits_ip"),
    )
    i = incidents.withColumn("date", F.to_date("start_ts")).groupBy("date").agg(
        F.count("*").alias("incidents"), F.sum("exposure_views").alias("exposure_views"),
        F.expr("percentile_approx(duration_s, 0.5)").alias("median_revert_s"))
    return v.join(e, "date", "left").join(i, "date", "left").orderBy("date")

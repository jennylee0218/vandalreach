"""Risk-model features, shared by batch training (gold/edits) and live scoring (the stream job).

Only things a live system knows the moment an edit is saved:
  who        temporary account / newcomer, edits so far, account age
  what       bytes added or removed, page size, minor flag, edit summary empty or section-only
  where      the page's views in the hour 3 hours earlier (pageview files arrive ~3 h late)
Both sides must hand in the same input columns (see INPUT_COLUMNS); this module turns them into
the numeric columns the model reads (FEATURES).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

INPUT_COLUMNS = ["editor_type", "user_rev_count", "account_age_days", "bytes_diff", "bytes",
                 "minor", "comment", "views_lag3h"]

FEATURES = [
    "f_temporary", "f_newcomer", "f_log_edits", "f_log_age_days",
    "f_log_added", "f_log_removed", "f_log_page_bytes", "f_minor",
    "f_comment_empty", "f_comment_section_only", "f_log_views_lag3h",
]


def add_features(df: DataFrame) -> DataFrame:
    c = F.coalesce(F.col("comment"), F.lit(""))
    diff = F.coalesce(F.col("bytes_diff").cast("double"), F.lit(0.0))
    return df.select(
        "*",
        (F.col("editor_type") == "temporary").cast("double").alias("f_temporary"),
        (F.col("editor_type") == "newcomer").cast("double").alias("f_newcomer"),
        F.log1p(F.greatest(F.coalesce(F.col("user_rev_count").cast("double"), F.lit(0.0)), F.lit(0.0))).alias("f_log_edits"),
        F.log1p(F.greatest(F.coalesce(F.col("account_age_days").cast("double"), F.lit(0.0)), F.lit(0.0))).alias("f_log_age_days"),
        F.log1p(F.greatest(diff, F.lit(0.0))).alias("f_log_added"),
        F.log1p(F.greatest(-diff, F.lit(0.0))).alias("f_log_removed"),
        F.log1p(F.greatest(F.coalesce(F.col("bytes").cast("double"), F.lit(0.0)), F.lit(0.0))).alias("f_log_page_bytes"),
        F.coalesce(F.col("minor").cast("double"), F.lit(0.0)).alias("f_minor"),
        (F.length(F.trim(c)) == 0).cast("double").alias("f_comment_empty"),
        c.rlike(r"^/\*.*\*/\s*$").cast("double").alias("f_comment_section_only"),
        F.log1p(F.greatest(F.coalesce(F.col("views_lag3h").cast("double"), F.lit(0.0)), F.lit(0.0))).alias("f_log_views_lag3h"),
    )

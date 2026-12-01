"""Hand-checked feature values (log1p is natural log of 1 + x)."""
import math

from pyspark.sql import Row

from wikiwatch.features import FEATURES, add_features


def test_features_by_hand(spark):
    rows = [
        Row(editor_type="temporary", user_rev_count=0, account_age_days=None, bytes_diff=-4800, bytes=200,
            minor=False, comment="", views_lag3h=21),
        Row(editor_type="registered", user_rev_count=500, account_age_days=3652.0, bytes_diff=99, bytes=None,
            minor=True, comment="/* History */ ", views_lag3h=None),
    ]
    got = add_features(spark.createDataFrame(rows)).collect()
    t, r = got[0], got[1]
    assert (t.f_temporary, t.f_newcomer, t.f_log_edits, t.f_log_age_days) == (1.0, 0.0, 0.0, 0.0)
    assert t.f_log_added == 0.0 and math.isclose(t.f_log_removed, math.log1p(4800))
    assert math.isclose(t.f_log_page_bytes, math.log1p(200)) and t.f_comment_empty == 1.0
    assert math.isclose(t.f_log_views_lag3h, math.log1p(21))
    assert r.f_temporary == 0.0 and math.isclose(r.f_log_edits, math.log1p(500))
    assert math.isclose(r.f_log_added, math.log1p(99)) and r.f_log_removed == 0.0
    assert r.f_log_page_bytes == 0.0 and r.f_minor == 1.0 and r.f_log_views_lag3h == 0.0
    assert r.f_comment_empty == 0.0 and r.f_comment_section_only == 1.0
    assert all(f in t.asDict() for f in FEATURES)

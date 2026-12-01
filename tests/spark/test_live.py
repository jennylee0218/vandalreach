"""Hand-checked tests for the live transforms, on small static DataFrames."""
import datetime as dt

import pytest
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import Row

from wikiwatch import live as L
from wikiwatch.features import FEATURES, add_features

T0 = 1796090400  # 2026-12-01 02:00:00 UTC


def rc(i, title, user, old, new, t=T0, ns=0, bot=False, typ="edit", comment=""):
    return {"meta": {"id": f"rc{i}", "dt": "", "stream": "mediawiki.recentchange"}, "id": i, "type": typ,
            "namespace": ns, "title": title, "comment": comment, "timestamp": t, "user": user, "bot": bot,
            "minor": False, "patrolled": None, "length": {"old": old, "new": new}, "revision": {"old": i - 1, "new": i}}


def rcr(i, edits, reg, t="2026-12-01T02:00:00Z", ns=0, bot=False):
    return {"meta": {"id": f"c{i}", "dt": "", "stream": "mediawiki.revision-create"}, "page_id": 1, "page_title": "x",
            "page_namespace": ns, "rev_id": i, "rev_timestamp": t, "rev_len": 0,
            "performer": {"user_text": "u", "user_id": 1, "user_is_bot": bot, "user_edit_count": edits,
                          "user_registration_dt": reg, "user_groups": []}}


@pytest.fixture(scope="module")
def joined(spark):
    rcs = spark.createDataFrame([
        rc(1, "Big Hero 6 (film)", "~2026-55398-86", 5000, 200),        # temp account blanks the page
        rc(2, "Chicago", "NewUser1", 100, 130),
        rc(3, "Paris", "Veteran", 100, 101),
        rc(4, "Paris", "203.0.113.9", 100, 90),
        rc(5, "Talk:Paris", "Veteran", 1, 2, ns=1),                    # not an article
        rc(6, "Rome", "SomeBot", 1, 2, bot=True),                      # bot
        rc(7, "Lagos", "Late", 1, 2),                                  # its revision-create is 20 min off
    ], L.RECENTCHANGE)
    rcrs = spark.createDataFrame([
        rcr(1, 1, "2026-12-01T01:00:00Z"), rcr(2, 3, None), rcr(3, 500, "2016-12-01T02:00:00Z"),
        rcr(4, 0, None), rcr(5, 500, None, ns=1), rcr(6, 9, None, bot=True),
        rcr(7, 9, None, t="2026-12-01T02:20:00Z"),
    ], L.REVISION_CREATE)
    return L.join_editors(L.prepare_edits(rcs), L.prepare_editors(rcrs)).cache()


def test_join_keeps_human_article_edits_within_five_minutes(joined):
    got = {r.rev_id: r for r in joined.collect()}
    assert set(got) == {1, 2, 3, 4}
    assert got[1].title == "Big_Hero_6_(film)"                       # underscores, like pageview titles
    assert got[1].bytes_diff == -4800 and got[1].ts == dt.datetime(2026, 12, 1, 2, 0)
    assert got[1].account_age_days == pytest.approx(1 / 24)


def test_live_editor_types_match_the_batch_definitions(joined):
    got = {r.rev_id: r.editor_type for r in joined.collect()}
    assert got == {1: "temporary", 2: "newcomer", 3: "registered", 4: "ip"}


def test_score_priority_is_p_revert_times_views(spark, joined):
    train = add_features(spark.createDataFrame([
        Row(editor_type=e, user_rev_count=n, account_age_days=a, bytes_diff=d, bytes=b, minor=False, comment=c,
            views_lag3h=v, label=float(y))
        for e, n, a, d, b, c, v, y in [("temporary", 0, 0.0, -4000, 100, "", 900, 1), ("registered", 900, 3000.0, 20, 9000, "fix", 10, 0)] * 10]))
    model = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"),
                             LogisticRegression(maxIter=20)]).fit(train)
    traffic = spark.createDataFrame([Row(title="Big_Hero_6_(film)", views=600), Row(title="Paris", views=50)])
    got = {r.rev_id: r for r in L.score(joined, traffic, model, "2026-11-30 18:00:00").collect()}
    assert got[1].views_per_hour == 600 and got[2].views_per_hour == 0        # Chicago not in traffic -> 0
    for r in got.values():
        assert 0.0 <= r.p_revert <= 1.0
        assert r.priority == pytest.approx(r.p_revert * r.views_per_hour)
    assert got[1].p_revert > got[3].p_revert                                  # blanking by a temp account
    assert got[1].traffic_hour == "2026-11-30 18:00:00"


def test_prepare_reverts_keeps_new_mw_reverted_tags_on_articles(spark):
    rows = [
        {"meta": {"id": "t1", "dt": "2026-12-01T02:05:00Z", "stream": "x"}, "page_title": "Big Hero 6 (film)",
         "page_namespace": 0, "rev_id": 1, "rev_timestamp": "2026-12-01T02:00:00Z",
         "tags": ["mw-reverted"], "added_tags": ["mw-reverted"]},
        {"meta": {"id": "t2", "dt": "2026-12-01T02:06:00Z", "stream": "x"}, "page_title": "Paris",
         "page_namespace": 0, "rev_id": 9, "rev_timestamp": "2026-12-01T02:01:00Z",
         "tags": ["mw-rollback"], "added_tags": ["mw-rollback"]},                    # the reverting edit itself
    ]
    (r,) = L.prepare_reverts(spark.createDataFrame(rows, L.REVERT_TAGS)).collect()
    assert r.rev_id == 1 and r.title == "Big_Hero_6_(film)"
    assert (r.reverted_at - r.edit_ts).total_seconds() == 300


def test_window_stats_counts_per_five_minutes(spark, joined):
    got = L.window_stats(joined).collect()
    assert len(got) == 1 and got[0].edits == 4 and got[0].temporary_edits == 1 and got[0].big_removals == 1
    assert got[0].window_start == dt.datetime(2026, 12, 1, 2, 0)

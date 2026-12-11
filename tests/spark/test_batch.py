"""Hand-checked tests for every batch transform. Run in Docker: spark/run_local.sh python3 -m pytest -q tests/spark

The worked example (all times UTC, 2026-10-15):
  Kinshasa: temp account edits at 10:30 (rev 101) and 10:40 (rev 102); ClueBot NG reverts both at 11:15 (rev 103).
            page views: 07:00 hour = 21, 10:00 hour = 60, 11:00 hour = 120.
            bad version live 10:30-11:15  ->  60 x 30/60 + 120 x 15/60 = 30 + 30 = 60 views.
  Chicago:  newcomer edit at 09:59:30 (rev 201); Twinkle revert 60 s later (rev 202).
            views: 09:00 hour = 3600, 10:00 hour = 7200  ->  3600 x 30/3600 + 7200 x 30/3600 = 30 + 60 = 90 views.
  Excluded: a reverted bot edit, a reverted talk-page edit, an incident starting on another day.
"""
from __future__ import annotations

import datetime as dt

import pytest
from pyspark.sql import Row

from wikiwatch import batch as B
from wikiwatch.history_schema import HISTORY_COLUMNS

T = dt.datetime


# ---------------------------------------------------------------- pageviews
def test_parse_pageviews_shifts_to_hour_start_keeps_english_wikipedia_only(spark):
    path = "file:/raw/pageviews/2026/2026-10/pageviews-20261015-010000.gz"
    lines = spark.createDataFrame([
        ("en Kinshasa 3 0", path), ("en.m Kinshasa 5 0", path), ("de Berlin 9 0", path),
        ("en.voy Paris 4 0", path), ("en broken_line", path), ("en - 7 0", path),
    ], ["value", "path"])
    got = {(r.title, r.access): r for r in B.parse_pageviews(lines).collect()}
    assert set(got) == {("Kinshasa", "desktop"), ("Kinshasa", "mobile"), ("-", "desktop")}
    k = got[("Kinshasa", "mobile")]
    assert k.views == 5
    assert k.hour_start == T(2026, 10, 15, 0, 0)      # file "...-010000" holds 00:00-00:59
    assert k.date == dt.date(2026, 10, 15)


def test_parse_pageviews_midnight_file_belongs_to_previous_day(spark):
    path = "gs://b/raw/pageviews/2026/2026-11/pageviews-20261101-000000.gz"
    (r,) = B.parse_pageviews(spark.createDataFrame([("en Main_Page 10 0", path)], ["value", "path"])).collect()
    assert r.hour_start == T(2026, 10, 31, 23, 0) and r.date == dt.date(2026, 10, 31)


# ---------------------------------------------------------------- history -> silver edits
def history_row(**kw) -> tuple:
    base = {c: None for c in HISTORY_COLUMNS}
    base.update(wiki_db="enwiki", event_entity="revision", event_type="create",
                page_namespace_historical="0", revision_is_identity_reverted="false",
                revision_is_identity_revert="false", event_user_is_anonymous="false",
                event_user_is_temporary="false", revision_minor_edit="false")
    base.update({k: (None if v is None else str(v)) for k, v in kw.items()})
    return tuple(base[c] for c in HISTORY_COLUMNS)


def history_df(spark, rows):
    from pyspark.sql.types import StringType, StructField, StructType
    schema = StructType([StructField(c, StringType()) for c in HISTORY_COLUMNS])
    return spark.createDataFrame(rows, schema)


def rev(rev_id, ts, title, user, **kw):
    return history_row(revision_id=rev_id, event_timestamp=ts + ".0", page_id=abs(hash(title)) % 10**6,
                       page_title_historical=title, event_user_text_historical=user, **kw)


EXAMPLE = [
    # Kinshasa: two temp-account edits reverted together by ClueBot NG
    rev(101, "2026-10-15 10:30:00", "Kinshasa", "~2026-12345-6", event_user_is_temporary="true",
        revision_text_bytes_diff=-4800, revision_is_identity_reverted="true",
        revision_first_identity_reverting_revision_id=103, revision_seconds_to_identity_revert=2700,
        event_comment=""),
    rev(102, "2026-10-15 10:40:00", "Kinshasa", "~2026-12345-6", event_user_is_temporary="true",
        revision_text_bytes_diff=12, revision_is_identity_reverted="true",
        revision_first_identity_reverting_revision_id=103, revision_seconds_to_identity_revert=2100),
    rev(103, "2026-10-15 11:15:00", "Kinshasa", "ClueBot NG", event_user_is_bot_by_historical="name,group",
        revision_is_identity_revert="true", revision_tags="mw-rollback",
        event_comment="Reverting possible vandalism"),
    # Chicago: newcomer edit, Twinkle revert one minute later, across the 10:00 boundary
    rev(201, "2026-10-15 09:59:30", "Chicago", "NewUser1", event_user_revision_count=3,
        revision_text_bytes_diff=30, revision_is_identity_reverted="true",
        revision_first_identity_reverting_revision_id=202, revision_seconds_to_identity_revert=60),
    rev(202, "2026-10-15 10:00:30", "Chicago", "Patroller", event_user_revision_count=25000,
        revision_is_identity_revert="true", revision_tags="mw-undo,twinkle"),
    # excluded: bot edit reverted, talk-page edit reverted, incident that starts the next day
    rev(301, "2026-10-15 12:00:00", "Paris", "SomeBot", event_user_is_bot_by_historical="group",
        revision_is_identity_reverted="true", revision_first_identity_reverting_revision_id=302,
        revision_seconds_to_identity_revert=100),
    rev(401, "2026-10-15 12:00:00", "Talk:Paris", "Alice", page_namespace_historical=1,
        event_user_revision_count=900, revision_is_identity_reverted="true",
        revision_first_identity_reverting_revision_id=402, revision_seconds_to_identity_revert=100),
    rev(501, "2026-10-16 00:10:00", "Rome", "1.2.3.4", event_user_is_anonymous="true",
        revision_is_identity_reverted="true", revision_first_identity_reverting_revision_id=502,
        revision_seconds_to_identity_revert=100),
    # an ordinary good edit by an experienced editor
    rev(601, "2026-10-15 10:05:00", "Kinshasa", "Veteran", event_user_revision_count=500,
        event_user_registration_timestamp="2016-10-15 10:05:00.0", revision_tags="visualeditor",
        event_comment="/* History */"),
]


@pytest.fixture(scope="module")
def edits(spark):
    return B.silver_edits(history_df(spark, EXAMPLE)).cache()


def test_silver_edits_types_and_editor_types(edits):
    by_id = {r.rev_id: r for r in edits.collect()}
    assert len(by_id) == len(EXAMPLE)
    assert by_id[101].editor_type == "temporary" and by_id[101].ts == T(2026, 10, 15, 10, 30)
    assert by_id[103].editor_type == "bot" and by_id[103].is_revert and by_id[103].tags == ["mw-rollback"]
    assert by_id[201].editor_type == "newcomer"
    assert by_id[202].editor_type == "registered" and by_id[202].tags == ["mw-undo", "twinkle"]
    assert by_id[501].editor_type == "ip"
    assert by_id[401].ns == 1
    assert by_id[601].tags == ["visualeditor"] and by_id[601].is_reverted is False
    assert by_id[101].reverting_rev_id == 103 and by_id[101].secs_to_revert == 2700


def test_silver_edits_ignores_non_revision_events(spark):
    rows = [history_row(event_entity="page", event_type="move", revision_id=None),
            history_row(event_entity="user", event_type="create", revision_id=None)]
    assert B.silver_edits(history_df(spark, rows)).count() == 0


# ---------------------------------------------------------------- traffic tables
@pytest.fixture(scope="module")
def ph(spark):
    rows = [("Kinshasa", T(2026, 10, 15, 7), 21), ("Kinshasa", T(2026, 10, 15, 10), 60),
            ("Kinshasa", T(2026, 10, 15, 11), 120), ("Chicago", T(2026, 10, 15, 9), 3600),
            ("Chicago", T(2026, 10, 15, 10), 7200)]
    return spark.createDataFrame([Row(title=t, hour_start=h, date=h.date(), views=v) for t, h, v in rows])


def test_page_hour_sums_desktop_and_mobile_only_for_needed_titles(spark):
    pv = spark.createDataFrame([
        Row(date=dt.date(2026, 10, 15), hour_start=T(2026, 10, 15, 10), title="Kinshasa", access="desktop", views=40),
        Row(date=dt.date(2026, 10, 15), hour_start=T(2026, 10, 15, 10), title="Kinshasa", access="mobile", views=20),
        Row(date=dt.date(2026, 10, 15), hour_start=T(2026, 10, 15, 10), title="Unedited", access="desktop", views=99),
    ])
    titles = spark.createDataFrame([Row(title="Kinshasa"), Row(title="Kinshasa")])
    (r,) = B.page_hour(pv, titles).collect()
    assert (r.title, r.views, r.views_desktop, r.views_mobile) == ("Kinshasa", 60, 40, 20)


def test_page_day_trailing_week_counts_missing_days_as_zero(spark):
    ph_ = spark.createDataFrame([
        Row(title="X", date=dt.date(2026, 10, 1), hour_start=T(2026, 10, 1, 0), views=70),
        Row(title="X", date=dt.date(2026, 10, 8), hour_start=T(2026, 10, 8, 0), views=14),
        Row(title="X", date=dt.date(2026, 10, 9), hour_start=T(2026, 10, 9, 0), views=2),
    ])
    got = {r.date.day: r for r in B.page_day(ph_).collect()}
    assert got[1].prev7_avg == 0.0 and got[1].spike_ratio == 70.0
    assert got[8].prev7_avg == 10.0                       # Oct 1-7 = 70 / 7
    assert got[8].spike_ratio == pytest.approx(14 / 11)
    assert got[9].prev7_avg == 2.0                        # Oct 2-8 = 14 / 7 (Oct 1 fell out)


def test_prev7d_views_uses_the_seven_days_before(spark):
    pd_ = spark.createDataFrame([Row(title="X", date=dt.date(2026, 10, 1), views=70),
                                 Row(title="X", date=dt.date(2026, 10, 8), views=14)])
    pairs = spark.createDataFrame([Row(title="X", date=dt.date(2026, 10, 8)),
                                   Row(title="X", date=dt.date(2026, 10, 9)),
                                   Row(title="Y", date=dt.date(2026, 10, 9))])
    got = {(r.title, r.date.day): r.views_prev7d_avg for r in B.prev7d_views(pairs, pd_).collect()}
    assert got == {("X", 8): 10.0, ("X", 9): 2.0, ("Y", 9): 0.0}


# ---------------------------------------------------------------- incidents + exposure
@pytest.fixture(scope="module")
def incidents(edits, ph):
    inc = B.build_incidents(edits, "2026-10-15", "2026-10-15")
    return B.incident_exposure(inc, ph, "2026-10-15 23:00:00").cache()


def test_incidents_group_by_revert_and_exclude_bots_talk_pages_and_other_days(incidents):
    got = {r.incident_id: r for r in incidents.collect()}
    assert set(got) == {103, 202}
    k = got[103]
    assert (k.title, k.n_bad_edits, k.first_rev_id, k.editor_type) == ("Kinshasa", 2, 101, "temporary")
    assert k.start_ts == T(2026, 10, 15, 10, 30) and k.end_ts == T(2026, 10, 15, 11, 15)
    assert k.duration_s == 2700 and k.bytes_changed == 4812 and k.n_editors == 1
    assert k.reverter == "ClueBot NG" and k.reverter_kind == "ClueBot NG"
    assert got[202].reverter_kind == "Twinkle" and got[202].duration_s == 60


def test_incident_hours_split_the_window_at_clock_hours(incidents):
    rows = {(r.incident_id, r.hour_start.hour): r.overlap_s for r in B.incident_hours(incidents).collect()}
    assert rows == {(103, 10): 1800, (103, 11): 900, (202, 9): 30, (202, 10): 30}


def test_exposure_matches_the_hand_calculation(incidents):
    got = {r.incident_id: r for r in incidents.collect()}
    assert got[103].exposure_views == pytest.approx(60.0)     # 60*30/60 + 120*15/60
    assert got[202].exposure_views == pytest.approx(90.0)     # 3600*30/3600 + 7200*30/3600
    assert got[103].hours_spanned == 2 and not got[103].truncated


def test_exposure_is_zero_without_views_and_truncation_is_flagged(spark, edits):
    inc = B.build_incidents(edits, "2026-10-15", "2026-10-15")
    empty_ph = spark.createDataFrame([Row(title="Nowhere", hour_start=T(2026, 10, 15, 10), views=5)])
    got = {r.incident_id: r for r in B.incident_exposure(inc, empty_ph, "2026-10-15 10:00:00").collect()}
    assert got[103].exposure_views == 0.0
    assert got[103].truncated                                  # ends 11:15, data ends 10:59
    assert not got[202].truncated                              # ends 10:00:30


# ---------------------------------------------------------------- titles readers actually used
# Real case from the Oct 2026 dump: Helen Haines (page 60823557) kept a page-move vandal's title on its
# Oct 19-21 edits, although readers were on "Helen_Haines" all along.
VANDAL = 'This_article_was_hacked_by_"User:Timelash"_on_wikipedia,.'
D19 = dt.date(2026, 10, 19)


def test_silver_edits_keeps_the_current_title(spark):
    row = rev(701, "2026-10-19 08:00:00", VANDAL, "Editor", page_title="Helen_Haines")
    (r,) = B.silver_edits(history_df(spark, [row])).collect()
    assert (r.title, r.title_now) == (VANDAL, "Helen_Haines")


@pytest.fixture(scope="module")
def two_title_edits(spark):
    rows = [  # rev_id, ns, title at the time, current title, date
        (1, 0, VANDAL, "Helen_Haines", D19),         # vandal title, readers on the real one -> real title
        (2, 0, "Old_name", "New_name", D19),          # before a real rename: only the old title has views -> keep
        (3, 0, "Ghost", "Real", D19),                 # neither title has views that day -> keep the title at the time
        (4, 1, "Talk:Helen_Haines", "Helen_Haines", D19),  # not an article: untouched
        (5, 0, "Chicago", "Chicago", D19),            # one title: untouched
        (6, 0, "Kinshasa", None, D19),                # no current title (page deleted since): untouched
        (7, 0, VANDAL, "Helen_Haines", dt.date(2026, 10, 18)),  # compared on its own day: no views either -> keep
    ]
    return spark.createDataFrame([Row(rev_id=r, page_id=r * 10, ns=ns, title=t, title_now=n, date=d)
                                  for r, ns, t, n, d in rows])


def test_titles_needed_adds_the_current_title_where_they_differ(two_title_edits):
    arts = two_title_edits.where("ns = 0")
    got = {r.title for r in B.titles_needed(arts).collect()}
    assert got == {VANDAL, "Helen_Haines", "Old_name", "New_name", "Ghost", "Real", "Chicago", "Kinshasa"}


def test_resolve_titles_picks_the_title_with_more_views_that_day(spark, two_title_edits):
    pd_ = spark.createDataFrame([Row(title=t, date=D19, views=v) for t, v in
                                 [(VANDAL, 2), ("Helen_Haines", 223766), ("Old_name", 500), ("Chicago", 900)]])
    got = {r.rev_id: (r.title, r.retitled) for r in B.resolve_titles(two_title_edits, pd_).collect()}
    assert got == {1: ("Helen_Haines", True), 2: ("Old_name", False), 3: ("Ghost", False),
                   4: ("Talk:Helen_Haines", False), 5: ("Chicago", False), 6: ("Kinshasa", False),
                   7: (VANDAL, False)}


def test_incident_on_a_vandal_title_gets_the_real_pages_readers(spark):
    # temp-account edit at 09:00 under the vandal title, reverted at 09:15; 12,000 views of Helen_Haines in
    # the 09:00 hour, 2 of the vandal title  ->  12,000 x 15/60 = 3,000 views (0 without the fix: 2 x 15/60)
    hist = [rev(801, "2026-10-19 09:00:00", VANDAL, "~2026-1-1", page_title="Helen_Haines",
                event_user_is_temporary="true", revision_is_identity_reverted="true",
                revision_first_identity_reverting_revision_id=802, revision_seconds_to_identity_revert=900),
            rev(802, "2026-10-19 09:15:00", VANDAL, "Patroller", page_title="Helen_Haines",
                event_user_revision_count=9000, revision_is_identity_revert="true", revision_tags="mw-undo")]
    edits = B.silver_edits(history_df(spark, hist))
    ph = spark.createDataFrame([Row(title=t, hour_start=T(2026, 10, 19, 9), date=D19, views=v)
                                for t, v in [("Helen_Haines", 12000), (VANDAL, 2)]])
    before = B.incident_exposure(B.build_incidents(edits, "2026-10-19", "2026-10-19"), ph, "2026-10-19 23:00:00")
    assert before.first().exposure_views == pytest.approx(0.5)
    fixed = B.resolve_titles(edits, B.page_day(ph))
    (k,) = B.incident_exposure(B.build_incidents(fixed, "2026-10-19", "2026-10-19"), ph, "2026-10-19 23:00:00").collect()
    assert (k.title, k.exposure_views) == ("Helen_Haines", pytest.approx(3000.0))


# ---------------------------------------------------------------- model table
def test_edit_features_lag3_traffic_label_and_exposure_on_first_bad_edit(spark, edits, ph, incidents):
    pd_ = B.page_day(ph)
    got = {r.rev_id: r for r in B.edit_features(edits, ph, pd_, incidents, "2026-10-15", "2026-10-15").collect()}
    assert set(got) == {101, 102, 201, 202, 601}               # human article edits on the day only
    assert got[101].views_lag3h == 21                          # edit hour 10:00 -> 07:00 hour
    assert got[101].label_reverted_48h and got[101].exposure_views == pytest.approx(60.0)
    assert got[102].exposure_views == 0.0                      # exposure sits on the first bad edit
    assert got[101].comment_empty and not got[601].comment_empty
    assert got[601].comment_section_only and got[601].visual_editor
    assert got[601].account_age_days == pytest.approx(3652.0)
    assert not got[601].label_reverted_48h and got[601].incident_id is None


def test_daily_summary_counts(spark, edits, ph, incidents):
    pv = spark.createDataFrame([
        Row(date=dt.date(2026, 10, 15), hour_start=T(2026, 10, 15, 10), title="A", access="desktop", views=100),
        Row(date=dt.date(2026, 10, 15), hour_start=T(2026, 10, 15, 11), title="A", access="mobile", views=300)])
    eg = B.edit_features(edits, ph, B.page_day(ph), incidents, "2026-10-15", "2026-10-15")
    (d,) = B.daily_summary(pv, eg, incidents).collect()
    assert (d.views_total, d.views_mobile, d.edits, d.edits_reverted, d.edits_temporary) == (400, 300, 5, 3, 2)
    assert d.incidents == 2 and d.exposure_views == pytest.approx(150.0)

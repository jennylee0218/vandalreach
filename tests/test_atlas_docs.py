import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from wikiwatch import atlas  # noqa: E402

ROW = {  # the Kinshasa incident from tests/spark/test_batch.py
    "incident_id": 103, "page_id": 42, "title": "Kinshasa",
    "start_ts": dt.datetime(2026, 10, 15, 10, 30), "end_ts": dt.datetime(2026, 10, 15, 11, 15),
    "n_bad_edits": 2, "first_rev_id": 101, "editor_type": "temporary", "first_editor": "~2026-12345-6",
    "n_editors": 1, "bytes_changed": 4812, "bad_comment": "x" * 500,
    "reverter": "ClueBot NG", "reverter_is_bot": True, "revert_comment": "Reverting possible vandalism",
    "revert_tags": ["mw-rollback"], "duration_s": 2700, "reverter_kind": "ClueBot NG",
    "exposure_views": 60.0, "hours_spanned": 2, "truncated": False,
}


def test_incident_doc_nests_parts_keeps_utc_and_clips_long_comments():
    d = atlas.incident_doc(ROW)
    assert d["_id"] == 103 and d["page"] == {"id": 42, "title": "Kinshasa"}
    assert d["start"] == dt.datetime(2026, 10, 15, 10, 30, tzinfo=dt.timezone.utc) and d["day"] == "2026-10-15"
    assert d["bad"]["editor_type"] == "temporary" and d["bad"]["n_edits"] == 2
    assert len(d["bad"]["comment"]) == atlas.COMMENT_MAX and d["bad"]["comment"].endswith("…")
    assert d["revert"] == {"by": "ClueBot NG", "kind": "ClueBot NG", "is_bot": True,
                           "comment": "Reverting possible vandalism", "tags": ["mw-rollback"]}
    assert d["exposure"] == {"views": 60.0, "hours": 2, "truncated": False}


def test_incident_doc_handles_missing_reverter():
    d = atlas.incident_doc({**ROW, "reverter": None, "reverter_is_bot": None, "revert_comment": None,
                            "revert_tags": None, "reverter_kind": "unknown", "bad_comment": float("nan")})
    assert d["revert"]["by"] is None and d["revert"]["is_bot"] is None and d["revert"]["tags"] == []
    assert d["bad"]["comment"] is None


def test_esr_index_order_is_equality_sort_range():
    keys, name = atlas.INDEXES["incidents"][0]
    assert [k for k, _ in keys] == ["bad.editor_type", "exposure.views", "start"]
    assert name == "esr_editor_exposure_start"

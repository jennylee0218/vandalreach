"""Hand-checked tests for the live collector: SSE parsing, filtering, atomic files (no network)."""
import gzip
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
import stream_collector as sc  # noqa: E402


def test_sse_parser_handles_ids_comments_multiline_data_and_trailing_event():
    raw = (b":ok\n\n"
           b"event: message\nid: [{\"offset\":1}]\ndata: {\"a\":\n\n"            # incomplete JSON still yields
           b"id: [{\"offset\":2}]\ndata: {\"b\": 1,\ndata:  \"c\": 2}\n\n"       # two data lines joined by \n
           b"data: {\"last\": true}\n")                                          # no blank line at the end
    got = list(sc.sse_events(iter(raw.splitlines(keepends=True))))
    assert got[0] == ('[{"offset":1}]', '{"a":')
    assert got[1] == ('[{"offset":2}]', '{"b": 1,\n "c": 2}')
    assert json.loads(got[1][1]) == {"b": 1, "c": 2}
    assert got[2] == (None, '{"last": true}')
    assert len(got) == 3


RC = {"meta": {"id": "m1", "dt": "2026-12-01T00:59:44Z", "stream": "mediawiki.recentchange", "domain": "en.wikipedia.org"},
      "wiki": "enwiki", "type": "edit", "namespace": 0, "title": "Kinshasa", "comment": "rv",
      "parsedcomment": "<b>rv</b>", "timestamp": 1796086784, "user": "~2026-31415-9", "bot": False,
      "minor": False, "length": {"old": 5000, "new": 120}, "revision": {"old": 1, "new": 2}}


def test_slim_keeps_enwiki_edits_drops_other_wikis_logs_and_html():
    stream, rec = sc.slim(RC)
    assert stream == "recentchange"
    assert rec["length"] == {"old": 5000, "new": 120} and rec["revision"]["new"] == 2
    assert "parsedcomment" not in rec and rec["meta"] == {"id": "m1", "dt": "2026-12-01T00:59:44Z",
                                                          "stream": "mediawiki.recentchange"}
    assert sc.slim({**RC, "wiki": "dewiki"}) is None
    assert sc.slim({**RC, "type": "log"}) is None
    assert sc.slim({**RC, "type": "categorize"}) is None


def test_slim_revert_tags_only_when_a_revert_tag_is_newly_added():
    base = {"meta": {"id": "t1", "dt": "2026-12-01T01:00:29Z", "stream": "mediawiki.revision-tags-change"},
            "database": "enwiki", "rev_id": 1388939231, "rev_timestamp": "2026-12-01T00:58:49Z",
            "page_title": "Kinshasa", "page_namespace": 0}
    newly = {**base, "tags": ["visualeditor", "mw-reverted"], "prior_state": {"tags": ["visualeditor"]}}
    stream, rec = sc.slim(newly)
    assert stream == "revert_tags" and rec["added_tags"] == ["mw-reverted"] and rec["rev_id"] == 1388939231
    already = {**base, "tags": ["mw-reverted", "twinkle"], "prior_state": {"tags": ["mw-reverted"]}}
    assert sc.slim(already) is None                        # re-tagging with something else: not a new revert
    other = {**base, "tags": ["visualeditor"], "prior_state": {}}
    assert sc.slim(other) is None


def test_slim_revision_create_keeps_editor_experience_fields():
    e = {"meta": {"id": "r1", "dt": "x", "stream": "mediawiki.revision-create"}, "database": "enwiki",
         "rev_id": 9, "rev_parent_id": 8, "rev_len": 300, "page_title": "A",
         "performer": {"user_text": "Bob", "user_edit_count": 3, "user_registration_dt": "2026-11-30T00:00:00Z",
                       "user_is_bot": False, "user_groups": ["*", "user"], "user_id": 5}}
    stream, rec = sc.slim(e)
    assert stream == "revision_create" and rec["performer"]["user_edit_count"] == 3
    assert sc.slim({**e, "database": "frwiki"}) is None


def test_writer_files_appear_only_after_rotate_and_hidden_tmp_while_open(tmp_path):
    w = sc.RotatingWriter(tmp_path, use_gzip=True)
    w.write("recentchange", {"x": 1})
    w.write("recentchange", {"x": 2})
    visible = [p for p in (tmp_path / "recentchange").iterdir() if not p.name.startswith(".")]
    assert visible == []                                    # Spark sees nothing until the file is complete
    (final,) = w.rotate()
    assert final.name.endswith("-00000.jsonl.gz")
    rows = [json.loads(line) for line in gzip.open(final, "rt")]
    assert rows == [{"x": 1}, {"x": 2}]
    assert list((tmp_path / "recentchange").glob(".*.tmp")) == []


def test_seen_drops_repeats_and_forgets_oldest():
    s = sc.Seen(size=2)
    assert s.add("a") and s.add("b") and not s.add("a")
    assert s.add("c")          # evicts "a"
    assert s.add("a")          # so "a" is new again
    assert s.add(None)         # events without ids are always kept


class _StopTest(BaseException):
    """Not an Exception, so the collector's reconnect handler can't swallow it."""


def _sse(events):
    out = []
    for i, e in events:
        out += [f"id: [{{\"offset\":{i}}}]\n".encode(), f"data: {json.dumps(e)}\n".encode(), b"\n"]
    return out


class _FakeResponse:
    def __init__(self, lines, error):
        self.lines, self.error = lines, error

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def __iter__(self):
        yield from self.lines
        raise self.error


def _rc(i):
    return {**RC, "meta": {**RC["meta"], "id": f"m{i}"}, "title": f"Page{i}"}


def test_mid_stream_incomplete_read_saves_progress_and_resumes_from_last_id(tmp_path, monkeypatch):
    import http.client
    calls = []
    script = [
        _FakeResponse(_sse([(1, _rc(1)), (2, _rc(2))]), http.client.IncompleteRead(b"")),   # the 2026-12-01 crash
        _FakeResponse(_sse([(2, _rc(2)), (3, _rc(3))]), _StopTest()),                     # server replays m2
    ]

    def fake_urlopen(req, timeout=None):
        calls.append(dict(req.header_items()))
        return script[len(calls) - 1]

    monkeypatch.setattr(sc.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(sc.time, "sleep", lambda s: None)
    with pytest.raises(_StopTest):
        sc.run(tmp_path, rotate_s=3600, max_lines=10**6, use_gzip=False, since="2026-11-24T00:00:00Z")

    assert "Last-event-id" not in calls[0]                       # first start replays from --since
    assert calls[1]["Last-event-id"] == '[{"offset":2}]'         # resume after the last saved event
    files = sorted((tmp_path / "recentchange").glob("*.jsonl"))
    titles = [json.loads(line)["title"] for f in files for line in f.open()]
    assert titles == ["Page1", "Page2"]                          # saved before reconnecting
    assert json.loads((tmp_path / "_state.json").read_text())["last_event_id"] == '[{"offset":2}]'
    status = json.loads((tmp_path / "_status.json").read_text())
    assert status["reconnects"] == 1

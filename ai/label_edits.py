#!/usr/bin/env python3
"""Ask Claude (headless Claude Code, `claude -p`, on the user's subscription) to label edits.

  python3 ai/label_edits.py --in data/ai/diffs.jsonl --out data/ai/claude_labels.jsonl

Each call gets ai/label_prompt.md plus 25 edits wrapped in <edits> tags, and must answer with JSON
matching LABELS_SCHEMA (checked by Claude Code, then again here: every rev_id exactly once).
The calls run with every tool disabled (--tools "") and no MCP servers, so text inside an edit cannot
make Claude do anything; the worst a hostile edit can do is get itself mislabelled, which the checks
against real reverts would show. Resumable: rev_ids already in --out are skipped.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List

HERE = Path(__file__).resolve().parent
BATCH = 25
LABELS_SCHEMA = {
    "type": "object",
    "properties": {"labels": {"type": "array", "items": {
        "type": "object",
        "properties": {
            "rev_id": {"type": "integer"},
            "label": {"type": "string", "enum": ["vandalism", "good_faith", "unclear"]},
            "confidence": {"type": "number", "minimum": 0, "maximum": 1},
            "reason": {"type": "string"},
        },
        "required": ["rev_id", "label", "confidence", "reason"],
        "additionalProperties": False}}},
    "required": ["labels"],
    "additionalProperties": False,
}
SHOWN = ("rev_id", "title", "editor_type", "bytes_diff", "comment", "removed", "added", "note")


def build_prompt(edits: List[Dict]) -> str:
    shown = [{k: e.get(k) for k in SHOWN} for e in edits]
    # Escape < and > inside the data (still valid JSON), so an edit containing "</edits>" cannot
    # pretend to close the data block and smuggle in instructions.
    payload = json.dumps(shown, ensure_ascii=False, indent=1).replace("<", "\\u003c").replace(">", "\\u003e")
    return (HERE / "label_prompt.md").read_text() + "\n<edits>\n" + payload + "\n</edits>\n"


def check(edits: List[Dict], labels: List[Dict]) -> List[Dict]:
    want = [e["rev_id"] for e in edits]
    got = [l["rev_id"] for l in labels]
    if sorted(got) != sorted(want):
        missing, extra = set(want) - set(got), set(got) - set(want)
        raise ValueError(f"rev_id mismatch: missing {sorted(missing)[:5]}, extra {sorted(extra)[:5]}, dupes {len(got) - len(set(got))}")
    return labels


def ask_claude(prompt: str) -> Dict:
    cmd = ["claude", "-p", "--tools", "", "--strict-mcp-config", "--no-session-persistence",
           "--output-format", "json", "--json-schema", json.dumps(LABELS_SCHEMA)]
    p = subprocess.run(cmd, input=prompt, capture_output=True, text=True, timeout=900, cwd=str(HERE))
    if p.returncode != 0:
        raise RuntimeError(f"claude exited {p.returncode}: {p.stderr[:300]}")
    out = json.loads(p.stdout)
    if out.get("is_error") or not out.get("structured_output"):
        raise RuntimeError(f"no structured output: {str(out.get('result'))[:300]}")
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--in", dest="inp", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--limit", type=int)
    a = ap.parse_args(argv)
    edits = [json.loads(line) for line in a.inp.open()]
    done = {json.loads(line)["rev_id"] for line in a.out.open()} if a.out.exists() else set()
    todo = [e for e in edits if e["rev_id"] not in done][: a.limit]
    print(json.dumps({"to_label": len(todo), "already": len(done)}), flush=True)
    with a.out.open("a") as f:
        for i in range(0, len(todo), BATCH):
            chunk = todo[i:i + BATCH]
            for attempt in range(3):
                try:
                    t0 = time.time()
                    out = ask_claude(build_prompt(chunk))
                    labels = check(chunk, out["structured_output"]["labels"])
                    models = sorted((out.get("modelUsage") or {}).keys())
                    for l in labels:
                        f.write(json.dumps({**l, "labeller": "claude-code", "models": models}) + "\n")
                    f.flush()
                    print(json.dumps({"batch": i // BATCH, "labelled": len(labels), "secs": round(time.time() - t0)}), flush=True)
                    break
                except (RuntimeError, ValueError, json.JSONDecodeError, subprocess.TimeoutExpired) as e:
                    print(json.dumps({"batch": i // BATCH, "attempt": attempt + 1, "error": str(e)[:200]}), flush=True)
            else:
                print(json.dumps({"batch": i // BATCH, "gave_up": True}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Public usage CLI against local evidence and isolated state."""

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import gzip
import json
import sqlite3

import pytest

from tests.contract.test_usage import unit_key


AT = "2026-11-13T01:00:00Z"
LATER = "2026-11-13T02:00:00Z"


def lines(*rows):
    return b"".join(json.dumps(row).encode() + b"\n" for row in rows)


def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def invoke(lab, *args):
    result = lab.cli("usage", *args)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def header():
    return {"type": "session_meta", "payload": {"id": "thread"}, "timestamp": AT}


def frontier(incoming, outgoing, cache=None):
    values = {"input_tokens": incoming, "output_tokens": outgoing, "total_tokens": incoming + outgoing}
    if cache is not None:
        values.update(cached_input_tokens=cache, cache_write_input_tokens=0, reasoning_output_tokens=outgoing // 2)
    return {"type": "event_msg", "payload": {"type": "token_count", "info": {"total_token_usage": values}}, "timestamp": AT}


def test_named_codex_concurrent_import_and_ledger(lab):
    short = write(lab.cwd / "short.jsonl", lines(header(), frontier(90, 10, 60)))
    long = write(lab.cwd / "long.jsonl", short.read_bytes() + lines(frontier(150, 20, 80)))

    def load(path):
        return invoke(lab, "import", "--state-dir", lab.root, "--codex-rollout", path)

    with ThreadPoolExecutor(2) as tasks:
        imports = list(tasks.map(load, (long, short)))
    assert sum(r["counts"]["inserted"] for r in imports) == 2
    report = invoke(lab, "report", "--state-dir", lab.root, "--provider", "codex")
    assert report["totals"]["total_tokens"] == 170
    assert {r["native_unit_key"] for r in report["records"]} == {unit_key((2,)), unit_key((3,))}
    assert sorted(r["token_components"]["cache_read_tokens"] for r in report["records"]) == [20, 60]
    assert all(source["ranges"] for source in report["sources"])
    duplicate = load(long)
    assert duplicate["counts"] == {"inserted": 0, "duplicate": 2, "enriched": 0, "conflict": 0, "failed": 0, "unknown": 0}
    assert invoke(lab, "report", "--state-dir", lab.root, "--task-id", "unrelated")["records"] == []


def reply(message, at=AT, output=2, *, agent=None):
    return {"type": "assistant", "sessionId": "claude", "timestamp": at, "agentId": agent,
            "isSidechain": agent is not None, "message": {"id": message, "model": "claude-opus-5-5",
                "usage": {"input_tokens": 10, "output_tokens": output, "cache_read_input_tokens": 20,
                          "cache_creation_input_tokens": 0}}}


def test_named_claude_uses_earliest_occurrence_and_records_conflict(lab):
    source = write(lab.cwd / "session.jsonl", lines(reply("older"), reply("current", LATER)))
    compressed = write(lab.cwd / "second.jsonl.gz", gzip.compress(lines(reply("older", LATER), reply("current", LATER, 3))))
    child = write(lab.cwd / "session/subagents/kid.jsonl", lines(reply("child", LATER, agent="kid")))
    args = ("--claude-session", source, "--claude-session", compressed, "--since", LATER, "--until", LATER, "--include-subagents")
    report = invoke(lab, "report", *args)
    assert report["totals"]["reported_settled_tokens"] == 32
    assert report["totals"]["total_tokens"] is None
    assert Decimal(report["totals"]["pricing"]["reported_cost_usd"]) == Decimal("0.000084")
    entries = {r["message_id"]: r for s in report["sessions"] for r in s["replies"]}
    assert len(entries["current"]["source_refs"]) == 2 and entries["child"]["sidechain"]
    assert child.name in [row["path"].split("/")[-1] for row in report["sources"]]
    receipt = invoke(lab, "import", "--state-dir", lab.root, *args)
    assert receipt["counts"]["inserted"] == receipt["counts"]["conflict"] == 1
    with sqlite3.connect(lab.root / "store" / "state.sqlite3") as db:
        [conflict] = db.execute("SELECT basis FROM usage_ledger WHERE state='conflict'").fetchone()
    assert json.loads(conflict)["conflict"] == "duplicate_unit_disagrees"


@pytest.mark.parametrize(("command", "problem_field"), [("report", "unpriced_records"), ("import", "problems")])
def test_named_claude_missing_timestamps_follow_file_session_reply_order(lab, command, problem_field):
    replies = [dict(reply(f"reply-{index}"), sessionId=session) for index, session in enumerate(("A", "B", "A"))]
    for entry in replies:
        del entry["timestamp"]
    path = write(lab.cwd / "missing-times.jsonl", lines(*replies))
    state_args = ("--state-dir", lab.root) if command == "import" else ()
    problems = invoke(lab, command, *state_args, "--claude-session", path, "--since", "2026-11-19T00:00:00Z")[problem_field]
    assert [problem["line"] for problem in problems] == [1, 3, 2]
    assert all(problem["reason"] == "cannot bind reply to selected interval: timestamp missing" for problem in problems)


def test_manifest_byte_window_and_unknown_codex_u1_baseline(lab):
    evidence = lab.cwd / "evidence"
    early = lines(header(), frontier(90, 10))
    later = early + lines(frontier(150, 20, 80))
    events = lines({"type": "thread.started", "thread_id": "thread"}, {"type": "turn.completed"})
    runs = []
    for name, raw in (("one", early), ("two", later)):
        write(evidence / name / "events.jsonl", events)
        write(evidence / name / "caller.jsonl", raw)
        runs.append({"source_project": "example", "run_id": "r", "phase": name, "kind": "daily", "path": name,
                     "events": "events.jsonl", "caller": [{"provider": "codex", "path": "caller.jsonl"}]})
    write(evidence / "input.json", json.dumps({"schema": "agent-chancery-usage-input-v1", "runs": runs}).encode())
    selected = ("--evidence-root", evidence, "--manifest", "input.json")
    result = invoke(lab, "report", *selected)
    first, second = [run["caller_usage"][0]["reported_tokens"] for run in result["runs"]]
    assert first["total_tokens"] == 100 and "cache_read_tokens" not in first
    assert second["total_tokens"] == 70 and second["cache_read_tokens"] is None
    for count in (2, 0):
        receipt = invoke(lab, "import", "--state-dir", lab.root, *selected)
        assert receipt["counts"]["inserted"] == count
    assert invoke(lab, "report", "--state-dir", lab.root, "--project", "example")["totals"]["total_tokens"] == 170
    receipt = invoke(lab, "report", *selected, "--output", "reports/usage.json")
    assert receipt["record_count"] == 2 and receipt["output"] == "reports/usage.json"
    assert lab.cli("usage", "report", *selected, "--output", "reports/usage.json").returncode != 0
    assert lab.cli("usage", "report", *selected, "--output", "../escape.json").returncode != 0


def test_bad_mode_and_manifest_reject_before_entries_are_written(lab):
    evidence = lab.workspace / "bad"
    write(evidence / "input.json", b'{"schema":"agent-chancery-usage-input-v1","runs":[]}')
    args = ("--evidence-root", evidence, "--manifest", "input.json")
    assert lab.cli("usage", "import", "--state-dir", lab.root, *args).returncode != 0
    assert not lab.root.exists()
    assert lab.cli("usage", "report", "--state-dir", lab.root, *args).returncode != 0
    assert lab.cli("usage", "report", "--state-dir", lab.root, "--since", "2026-11-13T00:00:00").returncode != 0

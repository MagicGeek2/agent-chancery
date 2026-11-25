"""Focused tests of selected caller evidence, independent of the ledger."""

from copy import deepcopy
import hashlib
import json
import shlex

import pytest

from chancery.usage.manifest import Evidence
from chancery.usage.manifest_evidence import context


BINDING = {"provider": "deepseek-harness", "task_id": "task", "operation_id": "op", "turn_id": "turn"}


def digest(value):
    return hashlib.sha256(value).hexdigest()


def jsonl(*rows):
    return b"".join((json.dumps(row, ensure_ascii=False) + "\n").encode() for row in rows)


def phase(root, *events, thread="caller", spec=None, seen=None, humans=None, known=None):
    raw = jsonl({"type": "thread.started", "thread_id": thread}, *events, {"type": "turn.completed"})
    (root / "events.jsonl").write_bytes(raw)
    return context(Evidence(root), root, {"source_project": "project", "run_id": "run", "events": "events.jsonl",
                                          **(spec or {})},
                   {} if seen is None else seen, {} if humans is None else humans, set() if known is None else known)


def call(identifier, args, reply, *, tool="result", legacy=False, error=False):
    body = {"result": reply} if legacy else reply
    return {"type": "item.completed", "item": {"id": identifier, "type": "mcp_tool_call", "server": "agent_chancery",
            "tool": tool, "arguments": args, "result": {"isError": error,
                "content": [{"type": "text", "text": json.dumps(body, ensure_ascii=False)}]}}}


@pytest.mark.parametrize("fault", [None, "gap", "digest", "incomplete", "binding"])
def test_complete_pages_require_original_contiguous_bound_content(tmp_path, fault):
    snapshot = digest("甲乙text".encode())
    first = {**BINDING, "text": "甲乙", "source": "answer", "next_offset": 2, "eof": False,
             "snapshot_sha256": snapshot, "total_characters": 6}
    second = {**first, "text": "text", "next_offset": 6, "eof": True}
    args = {"task_id": "task", "turn_id": "turn", "offset": 2, "snapshot_sha256": snapshot}
    if fault == "gap":
        args["offset"] = 3
    if fault == "digest":
        second["text"] = "lost"
    if fault == "incomplete":
        second["eof"] = False
    if fault == "binding":
        first.pop("operation_id")
        second.pop("operation_id")
    a = call("first", {"task_id": "task"}, first, tool="dsh_result", legacy=True)
    b = call("second", args, second)
    fields, facts = phase(tmp_path, a, b)
    read, = fields["public_evidence"]["reads"]
    assert (read["status"] == "complete_snapshot_received") is (fault is None)
    assert read["event_lines"] == [2, 3]
    assert facts["bindings"] == ({("dsh", "task", "op", "turn")} if fault != "binding" else set())
    original = (tmp_path / "events.jsonl").read_bytes()
    for event in fields["calls"]:
        start, length = event["byte_offset"], event["byte_length"]
        assert json.loads(original[start:start + length])["item"]["id"] == event["item_id"]


def test_duplicate_and_conflicting_calls_and_failed_reply_binding(tmp_path):
    seen, known = {}, set()
    request = {"task_id": "task", "provider": "dsh"}
    event = call("real-id", request, BINDING, tool="status", error=True)
    fields, facts = phase(tmp_path, event, seen=seen, known=known)
    assert fields["call_summary"]["observed_errors"] == 1
    assert facts["tasks"] == {("dsh", "task")} and not known
    repeated, _ = phase(tmp_path, event, seen=seen)
    assert repeated["call_summary"]["observed_calls"] == 0
    another, facts = phase(tmp_path, event, seen=seen, thread="other")
    assert another["call_summary"]["observed_calls"] == 1
    assert facts["thread"] == "other"
    with pytest.raises(ValueError, match="conflicting retained calls"):
        phase(tmp_path, call("real-id", request, BINDING, tool="status"), seen=seen)
    with pytest.raises(ValueError, match="another caller thread"):
        phase(tmp_path, {**event, "thread_id": "other"})


def test_elapsed_disk_and_selected_human_events_preserve_partial_coverage(tmp_path):
    def write(name, value):
        (tmp_path / name).write_text(json.dumps(value), encoding="utf-8")

    write("end.json", {"started_at": "2026-11-19T03:00:00Z", "ended_at": "2026-11-19T03:00:11Z"})
    for name, size in (("before", 10), ("after", 30)):
        write(f"{name}.json", {"scopes": {"work": {"root": "workspace", "file_logical_bytes": size,
                                                 "file_blocks_bytes": 4096, "errors": []}}})
    (tmp_path / "operator.jsonl").write_bytes(jsonl({"event": "changed work scope"}))
    write("humans.json", {"coverage": "complete", "events": [
        {"event_id": "decision", "kind": "business_decision", "source_ref": "operator.jsonl#1"},
        {"event_id": "unproved", "kind": "manual_rescue", "source_ref": "operator.jsonl#2"},
    ]})
    spec = {"end": "end.json", "event_timing": "missing.jsonl", "human_events": "humans.json",
            "disk": {"before": "before.json", "after": "after.json", "expected_scopes": ["work", "cache"]}}
    humans = {}
    fields, _ = phase(tmp_path, spec=spec, humans=humans)
    assert fields["elapsed_seconds"] == 11
    assert fields["disk"]["scopes"]["work"]["logical_delta_bytes"] == 20
    assert fields["disk"]["missing_scopes"] == ["cache"]
    assert fields["disk"]["exclusive_physical_delta_bytes"] is None
    human = fields["human_interventions"]
    assert human["observed_business_decisions"] == 1
    assert human["business_decisions"] is None
    assert {issue["scope"] for issue in fields["issues"]} == {"event_timing", "human_events"}
    repeated, _ = phase(tmp_path, spec=spec, humans=humans)
    assert repeated["human_interventions"]["observed_business_decisions"] == 0


@pytest.mark.parametrize("wrapped", [False, True])
def test_permission_read_requires_original_content_and_matching_recorded_receipt(tmp_path, wrapped):
    bound = {"task_id": "task", "turn_id": "turn", "request_id": "request"}
    request = {**bound, "operation_id": "op"}
    original = json.dumps({"binding": bound, "request": request, "updates": [{"label": "evidence 甲"}]},
                          ensure_ascii=False)
    raw = original.encode()
    (tmp_path / "permission.json").write_bytes(raw)
    checksum = digest(raw)
    argv = ["python", "-m", "p1_runtime.permission_transport", "fetch", "--snapshot-file", "snapshot",
            "--task-id", "task", "--request-id", "request", "--expected-source-sha256", checksum]
    value = {**BINDING, **request, "source": "permission_operation_details", "text": "",
             "eof": True, "next_offset": 0, "history_read": False, "snapshot_sha256": checksum,
             "source_snapshot_sha256": checksum,
             "snapshot_ref": {**request, "format": "permission-snapshot-reference-v1",
                              "source_snapshot_sha256": checksum, "source_bytes": len(raw),
                              "source_characters": len(original), "snapshot_file": "snapshot",
                              "reader": {"argv": argv, "env": {}, "output_argument": "--output"}},
             "readable_detail": {"binding": bound, "request": request, "update_count": 1}}
    args = {"task_id": "task", "request_id": "request", "permission_format": "reference-v1"}
    read = call("reference", args, value, legacy=True)
    receipt = {"ok": True, "task_id": "task", "request_id": "request",
               "source_snapshot_sha256": checksum, "bytes": len(raw), "updates": 1}
    command = [*argv, "--output", "permission.json"]
    if wrapped:
        wrapper = ("import json,os,subprocess,sys\nspec=json.loads(sys.argv[1])\nos.makedirs('.',exist_ok=True)\n"
                   "env=os.environ.copy(); env.update(spec['env'])\n"
                   "result=subprocess.run(spec['argv']+['--output','permission.json'],env=env,check=False)\n"
                   "sys.exit(result.returncode)")
        command = ["env", "python", "-c", wrapper, json.dumps(value["snapshot_ref"]["reader"])]
    fetch = {"type": "item.completed", "item": {"id": "fetch", "type": "command_execution",
             "command": shlex.join(["/bin/zsh", "-lc", shlex.join(command)]), "status": "completed",
             "exit_code": 0, "aggregated_output": json.dumps(receipt)}}
    fields, _ = phase(tmp_path, read, fetch, spec={"permission_snapshots": ["permission.json"]})
    result, = fields["public_evidence"]["reads"]
    assert result["status"] == "complete_snapshot_received"
    assert result["read_evidence"]["original_source_ref"] == "permission.json"
    wrong = deepcopy(fetch)
    wrong["item"]["aggregated_output"] = json.dumps({**receipt, "updates": 0})
    fields, _ = phase(tmp_path, read, wrong, spec={"permission_snapshots": ["permission.json"]})
    assert fields["public_evidence"]["reads"][0]["status"] == "unknown_incomplete_or_conflicting_read"

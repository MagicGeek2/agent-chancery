import os
from pathlib import Path

import pytest

from mcp_cases import (
    accepted, chunk, details, digest, eventually, field_values, native_result,
    native_session, pages, prompt, refused, settled,
)
from peers.control import startup_steps


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_artifact_unicode_pages_and_working_directory_scope(lab, provider):
    session = native_session(provider)
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + [
        prompt(session, "one"), chunk(provider, session, "approved output"),
        native_result("one", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    task = accepted(mcp.dispatch(provider), provider)["task_id"]
    answer = settled(mcp, task)

    actual = lab.workspace / "content.txt"
    actual.write_text("🙂石e\u0301\n", encoding="utf-8")
    local = lab.workspace / "relative-link"
    local.symlink_to(actual.name)
    external = lab.directory / "external.txt"
    external.write_text("outside of the bound project", encoding="utf-8")
    external.chmod(0o600)
    (lab.workspace / "outside-link").symlink_to("../" + external.name)
    (lab.workspace / "invalid.txt").write_bytes(b"\xff")
    (lab.workspace / "directory").mkdir()
    os.mkfifo(lab.workspace / "named-pipe")

    first, whole = pages(mcp, "artifact", task_id=task, relative_path=local.name, limit=1)
    assert first["task_id"] == task and first["relative_path"] == local.name
    assert first["bytes"] == len(whole.encode("utf-8"))
    assert first["authorship"] == "not_inferred_from_file_existence"
    assert whole == actual.read_text(encoding="utf-8")
    for path in (str(actual), "../" + external.name, "outside-link", "invalid.txt", "directory", "named-pipe"):
        refused(mcp.call("artifact", task_id=task, relative_path=path, timeout=2), "invalid_artifact")

    large = lab.workspace / "over8MiB.txt"
    large.write_bytes(b"A" * (8 * 1024 * 1024) + b"B")
    over_limit = mcp.call("artifact", task_id=task, relative_path=large.name, limit=1)
    if provider == "kimi":
        refused(over_limit, "invalid_artifact")
    else:
        assert over_limit["text"] == "A"
        assert not over_limit["eof"] and over_limit["bytes"] == 8 * 1024 * 1024 + 1

    # A new file generation does not change the old answer's identity.
    replacement = lab.workspace / "replacement.txt"
    replacement.write_text("新文🙂", encoding="utf-8")
    replacement.replace(actual)
    new = mcp.call("artifact", task_id=task, relative_path=local.name, offset=1,
                   snapshot_sha256=first["snapshot_sha256"])
    if "code" in new:
        refused(new, "snapshot_changed")
    else:
        assert new["snapshot_sha256"] != first["snapshot_sha256"]
    current, whole = pages(mcp, "artifact", task_id=task, relative_path=local.name, limit=2)
    assert whole == "新文🙂"
    assert current["snapshot_sha256"] == digest(whole)
    _, text = pages(mcp, "result", task_id=task, turn_id=answer["turn_id"])
    assert text == "approved output"


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_native_rpc_error_keeps_original_identity_and_diagnostics(lab, provider):
    session = native_session(provider)
    error = {"code": -32603, "message": "original native error", "data": {"marker": 17}}
    steps = startup_steps(provider, lab.workspace, session_id=session) + [
        prompt(session, "original"),
        {"send": {"jsonrpc": "2.0", "error": error}, "reply_to": "original"},
    ]
    lab.peers.plan(provider, steps)
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch(provider), provider)
    task = receipt["task_id"]
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda head: head.get("prompt_terminal") is True)
    assert head["operation_id"] == receipt["operation_id"]
    assert head["state"] == "failed" and head["terminal_kind"] == "native_rpc_error"
    assert head["stop_reason"] is None and head["final"] is (provider == "dsh")
    assert head["diagnostic"]["raw_error"] == error
    assert head["diagnostic"]["native_record_ref"]
    page = mcp.call("result", task_id=task)
    assert page["final"] is head["final"] and page["turn_id"] == head["turn_id"]
    diagnoses = details(mcp, task, "diagnostics")
    assert error in field_values(diagnoses, "raw_error")
    assert head["operation_id"] in field_values(diagnoses, "operation_id")
    assert head["turn_id"] in field_values(diagnoses, "turn_id")
    action = details(mcp, task, "actions")
    assert "confirmed" in field_values(action, "phase"), action
    resource = details(mcp, task, "resource")
    assert session in field_values(resource, "native_session_id")


def test_selected_projection_observation_and_stderr_describe_original_stream(lab):
    session = native_session("kimi")
    trace = "offline-peer-stderr-end"
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "original"), {"stderr": "x" * 32768 + "\n" + trace + "\n"},
        chunk("kimi", session, "retained"), native_result("original", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    head = settled(mcp, task)
    projection = details(mcp, task, "projection")
    assert field_values(projection, "received_seq")
    received = next(value for value in field_values(projection, "received_seq") if value is not None)
    durable = next(value for value in field_values(projection, "durable_seq") if value is not None)
    consumed = next(value for value in field_values(projection, "consumed_seq") if value is not None)
    assert received >= durable >= consumed > 0
    assert head["projection"]["observation"] == "live"
    assert head["projection"]["pending_record_count"] == 0
    assert head["projection"]["oldest_pending_received_at"] is None
    assert head["projection"]["native_queue"]["count"] == head["projection"]["native_queue"]["bytes"] == 0

    observation = details(mcp, task, "observation")
    attachment = observation["native_session"]
    assert observation["attached"] is True and attachment["native_session_id"] == session
    for field in ("connection_id", "owner_epoch"):
        assert head["projection"][field] == projection[field] == attachment[field]
    assert isinstance(head["projection"]["owner_epoch"], int) and head["projection"]["owner_epoch"] >= 1
    stderr = details(mcp, task, "stderr")
    assert trace in str(stderr)
    assert "retained" not in str(stderr)
    assert Path(lab.root / "store" / "native" / task).is_dir()

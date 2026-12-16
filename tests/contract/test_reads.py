import os
from hashlib import sha256

import pytest

from chancery.native import encode
from mcp_cases import (
    accepted, chunk, db_read, details, digest, eventually, field_values, native_result,
    native_session, pages, prompt, refused, settled,
)
from peers.control import startup_steps
from tests.contract.test_v026_agy_respond import _start as agy_start
from tests.unit.codex_service_cases import child_probe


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


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_native_rpc_error_keeps_original_identity_and_diagnostics(lab, enable_agy, provider):
    session = native_session(provider)
    error = {"code": -32603, "message": "original native error", "data": {"marker": 17}}
    startup = agy_start(lab, session) if provider == "agy" else startup_steps(provider, lab.workspace, session_id=session)
    steps = startup + [
        prompt(session, "original"),
        {"send": {"jsonrpc": "2.0", "error": error}, "reply_to": "original"},
    ]
    lab.peers.plan(provider, steps)
    mcp = lab.serve()
    options = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(mcp.dispatch(provider, **options), provider)
    task = receipt["task_id"]
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda head: head.get("prompt_terminal") is True)
    assert head["operation_id"] == receipt["operation_id"]
    assert head["state"] == "failed" and head["terminal_kind"] == "failed"
    assert head["stop_reason"] == "native_rpc_error" and head["final"] is False
    assert head["business_outcome"] == "failed"
    terminal = lab.peers.wait_for(provider, lambda row: row["event"] == "send" and row["message"].get("error") == error)
    assert head["terminal_basis"]["sha256"] == sha256(encode(terminal["message"])).hexdigest()
    answer = mcp.call("result", task_id=task, turn_id=head["turn_id"])
    assert answer["turn_id"] == head["turn_id"] and answer["operation_id"] == head["operation_id"]
    assert answer["final"] is False and answer["state"] == "failed"
    [turn] = details(mcp, task, "turns", turn_id=head["turn_id"])
    assert turn["operation_id"] == head["operation_id"] and turn["turn_id"] == head["turn_id"]
    diagnoses = details(mcp, task, "diagnostics")
    assert diagnoses["terminal_basis"] == head["terminal_basis"]
    assert error["message"] not in str(diagnoses)
    action = details(mcp, task, "actions")
    assert "sent" in field_values(action, "phase"), action
    resource = details(mcp, task, "resource")
    assert session in field_values(resource, "native_session_id")


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_acp_startup_failure_and_its_diagnosis_are_published_together(lab, enable_agy, provider):
    ready, release = lab.directory / "startup-failed", lab.directory / "continue-cleanup"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.modeb_controller import ModeBController

        fail = ModeBController._not_sent
        ready, release = Path({str(ready)!r}), Path({str(release)!r})

        def pause_after_failure(self, ref, reason, audit, error):
            result = fail(self, ref, reason, audit, error)
            ready.touch()
            deadline = monotonic() + 10
            while not release.exists() and monotonic() < deadline:
                sleep(0.01)
            assert release.exists()
            return result

        ModeBController._not_sent = pause_after_failure
    """)
    session = native_session(provider)
    startup = agy_start(lab, session) if provider == "agy" else startup_steps(provider, lab.workspace, session_id=session)
    native_error = {"code": -32603, "message": "offline startup refusal"}
    lab.peers.plan(provider, [*startup[:3], {"send": {"error": native_error}, "reply_to": startup[2]["capture_id"]}])
    mcp = lab.serve(env=env)
    receipt = accepted(mcp.dispatch(provider), provider)
    task = receipt["task_id"]
    try:
        eventually(ready.exists, bool)
        head = mcp.call("status", task_id=task)
        assert head["state"] == "failed"
        assert head["diagnostic"]["code"] == "native_rpc_error" and native_error["message"] not in str(head)
        assert db_read(lab, """
            SELECT json_extract(facts, '$.outcome_basis.reason') FROM operation WHERE operation_id=?
        """, (receipt["operation_id"],)) == [("native_rpc_error",)]
        assert head["write_status"] == "not_written" and not head["prompt_terminal"]
        assert not lab.peers.received(provider, method="session/prompt")
    finally:
        release.touch()


def test_selected_projection_observation_and_stderr_describe_original_stream(lab):
    session = native_session("kimi")
    trace = "offline-peer-stderr-end"
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "original"), {"stderr": "x" * 32768 + "\n" + trace + "\n"},
        chunk("kimi", session, "retained"), {"gate": "before-terminal"},
        native_result("original", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    lab.peers.wait_gate("kimi", "before-terminal")
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda body: body["progress"].get("preview") == "retained"
                      and body["projection"]["pending_record_count"] == 0)
    assert head["projection"]["oldest_pending_received_at"] is None
    projection = details(mcp, task, "projection")
    progress = projection["progress"]
    assert progress["source"] == "live"
    assert progress["through_seq"] >= progress["last_durable_seq"] and progress["through_seq"] > 0
    assert projection["turn_id"] == head["turn_id"] and projection["operation_id"] == head["operation_id"]
    observation = details(mcp, task, "observation")
    assert observation["progress"]["preview"] == "retained"
    resource = details(mcp, task, "resource")
    assert resource["attached"] and resource["native_session_id"] == session
    assert resource["attachment"]["native_session_id"] == session and resource["attachment"]["owner_epoch"] > 0
    stderr = eventually(lambda: details(mcp, task, "stderr"),
                        lambda value: value.get("bytes_received", 0) >= 32768 + len(trace))
    assert stderr["observation"] == "live" and stderr["tail"] == ""

    lab.peers.release("kimi", "before-terminal")
    end = settled(mcp, task)
    assert end["turn_id"] == head["turn_id"]
    lab.peers.wait_for("kimi", lambda row: row["event"] == "exit")
    # Peer exit can precede publication of the retirement receipt. A page
    # selected before that commit is no longer the same projection afterwards.
    retained = eventually(lambda: details(mcp, task, "resource"),
                          lambda value: not value["attached"] and value.get("retirement"))
    assert not retained["attached"] and retained["attachment"] == resource["attachment"]
    assert details(mcp, task, "projection")["progress"]["source"] == "durable"
    assert details(mcp, task, "stderr") == {"observation": "unknown", "tail": ""}
    assert mcp.close() == 0

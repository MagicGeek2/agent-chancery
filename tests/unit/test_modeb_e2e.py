"""Mode B through the installed CLI and MCP stdio, with local scripted peers."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

import pytest

from chancery.native import encode
from chancery.state.archive import read_archive
from chancery.state.classify import classify_root
from chancery.state.modeb_store import ModeBState
from peers import codex_frames
from peers.control import BINARIES
from test_modeb_provider import _acp_answer, _open_acp, _open_codex, _update


GENERATION = "mode-b/1"


def _cli(lab, *args, **options):
    result = lab.cli(*args, **options)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def _call(mcp, tool, **params):
    result = mcp.call(tool, **params)
    assert "code" not in result, result
    return result


def _until(read, ready):
    deadline = time.monotonic() + 6
    while True:
        data = read()
        if ready(data):
            return data
        assert time.monotonic() < deadline, data
        time.sleep(.01)


def _result(mcp, task, turn, **kwargs):
    fields = {"task_id": task, "turn_id": turn, "limit": 139, **kwargs}
    offset, parts, digest = 0, [], None
    while True:
        page = _call(mcp, "result", **fields, offset=offset,
                     **({"snapshot_sha256": digest} if digest is not None else {}))
        assert page["offset"] == offset
        digest = page["snapshot_sha256"]
        parts.append(page["text"])
        if page["eof"]:
            break
        assert page["next_offset"] > offset
        offset = page["next_offset"]
    text = "".join(parts)
    assert len(text) == page["total_characters"]
    assert sha256(text.encode()).hexdigest() == digest
    return text, page


def _trace_writer(directory):
    recorder = directory / "transactions"
    instrumentation = directory / "mcp-instrumentation"
    instrumentation.mkdir()
    (instrumentation / "sitecustomize.py").write_text(
        "from pathlib import Path\n"
        "from chancery.state.modeb_store import ModeBState\n"
        "original = ModeBState._connect\n"
        "def trace(sql):\n"
        "    if sql == 'BEGIN IMMEDIATE':\n"
        f"        with Path({str(recorder)!r}).open('ab') as stream:\n"
        "            stream.write(b'begin\\n')\n"
        "def connect(self, **kwargs):\n"
        "    db = original(self, **kwargs)\n"
        "    if not kwargs.get('read_only'):\n"
        "        db.set_trace_callback(trace)\n"
        "    return db\n"
        "ModeBState._connect = connect\n",
        encoding="utf-8",
    )
    return recorder, {"PYTHONPATH": str(instrumentation)}


def _plan_codex(lab, answer):
    thread, turn = codex_frames.THREAD_ID, codex_frames.TURN_ID
    rollout = Path(lab.env["CODEX_HOME"]) / "sessions" / "2026" / "01" / "01" / f"rollout-2026-01-01T00-00-00-{thread}.jsonl"
    rollout.parent.mkdir(parents=True)
    commentary = "Checking offline source"
    boundary = encode({"type": "turn_context", "payload": {"turn_id": turn}})
    boundary += encode({"type": "event_msg", "payload": {
        "type": "agent_message", "phase": "commentary", "message": commentary,
    }})
    rollout.write_bytes(encode({"type": "session_meta", "payload": {"id": thread}}) + boundary)
    steps = codex_frames.completed_steps(text=answer)
    finished = steps[-1]["send"]["params"]["turn"]["items"][0]
    streamed = codex_frames.agent_message_steps(text=commentary, phase="commentary")
    permission = codex_frames.callback_step("command-request", workspace=lab.workspace, rpc_id="review")
    lab.peers.plan("codex", [
        *_open_codex(lab, rollout=rollout), *codex_frames.turn_steps(),
        *codex_frames.history_steps(lab.workspace, items={turn: [[finished]]}),
        *streamed[:2], {"gate": "streaming"}, *codex_frames.steer_steps("Add a check"), {"gate": "steer-item"},
        codex_frames.user_message_step(codex_frames.captured_parameter("steer-client-id"), text="Add a check"),
        *streamed[2:], permission,
        {"recv": {"id": "review", "result": {"decision": "accept"}}, "exact": True},
        *steps, {"gate": "codex-open"},
    ])
    return commentary, sha256(boundary).hexdigest()


def _plan_acp(lab):
    # Kimi sends a delta before accepting a cancel. DSH supports a verified close.
    lab.peers.plan("kimi", [
        *_open_acp("kimi", "kimi-mcp"),
        {"send": _update("kimi-mcp", "agent_message_chunk", content={"type": "text", "text": "Kimi delta"})},
        {"recv": {"method": "session/cancel", "params": {"sessionId": "kimi-mcp"}}},
        {"send": {"result": {"stopReason": "cancelled"}}, "reply_to": "prompt"},
        {"gate": "kimi-open"},
    ])
    session = "dsh-mcp"
    lab.peers.plan("dsh", [
        *_open_acp("dsh", session), *_acp_answer(session, "first DSH round"),
        {"gate": "first-open"},
    ])
    lab.peers.plan("dsh", [
        *_open_acp("dsh", session, followup=True), *_acp_answer(session, "second DSH round"),
        {"gate": "second-open"},
    ], connection=2)
    lab.peers.plan("dsh", [
        *_open_acp("dsh", session, followup=True, configure=False),
        {"recv": {"method": "session/close", "params": {"sessionId": session}}, "capture_id": "close"},
        {"send": {"result": {"sessionId": session}}, "reply_to": "close"}, {"gate": "close-open"},
    ], connection=3)


def _calls(mcp, predicate):
    page = _until(lambda: _call(mcp, "info", section="calls", limit=50), lambda row: predicate(row["records"]))
    assert page["coverage"] == "mutations_host_proofs_failures_v1"
    return page["records"]


def test_modeb_stdio_stream_result_audit_followup_close_and_restore(lab):
    answer = "End-to-end result 🧭"
    commentary, native_sha = _plan_codex(lab, answer)
    _plan_acp(lab)
    recorder, env = _trace_writer(lab.directory)
    mcp = lab.serve("--state-generation", GENERATION, "--codex-binary", BINARIES["codex"], env=env,
                    client_name="claude-code")
    assert mcp.greeting["protocolVersion"] == "2024-11-05"
    listed = _call(mcp, "list_delegates")
    assert listed["inventory_present"] and {"codex", "kimi", "dsh"} <= {row["provider"] for row in listed["rows"]}
    state = classify_root(lab.root)
    assert state.generation_format == GENERATION

    dispatch = _call(mcp, "dispatch", provider="codex", workspace=str(lab.workspace), instruction="offline",
                     request_key="codex-e2e")
    task, op = dispatch["task_id"], dispatch["operation_id"]
    assert dispatch["operation"]["operation_id"] == op and "receipt_format" not in dispatch
    lab.peers.wait_gate("codex", "streaming")
    status = lambda: _call(mcp, "status", task_id=task)
    live = _until(status, lambda head: head["progress"].get("preview", "").startswith("Checking"))
    assert live["progress"]["source"] == "live" and live["progress"]["through_seq"] > live["progress"]["last_durable_seq"]
    turn = live["turn_id"]
    _calls(mcp, lambda rows: any(r["tool"] == "dispatch" and r["operation_id"] == op for r in rows))
    database = lab.root / "store" / "state.sqlite3"
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (0, 0, 0)
        audit = db.execute("SELECT count(*) FROM call_audit").fetchone()[0]
        writes = recorder.read_bytes()
        for _ in range(12):
            assert status()["turn_id"] == turn
            assert _call(mcp, "tasks", view="summary")["tasks"][0]["task_id"] == task
            assert _call(mcp, "wait", task_id=task, seconds=.01)["wait_timed_out"]
        assert db.execute("SELECT count(*) FROM call_audit").fetchone()[0] == audit
        assert database.with_name("state.sqlite3-wal").stat().st_size == 0
        assert recorder.read_bytes() == writes

    lab.peers.release("codex", "streaming")
    steer_args = {"task_id": task, "instruction": "Add a check", "request_key": "codex-steer"}
    steer = _call(mcp, "steer", **steer_args)
    assert steer["state"] == "accepted"
    replay = _call(mcp, "steer", **steer_args)
    assert replay["replayed"] and replay["action_id"] == steer["action_id"]
    lab.peers.release("codex", "steer-item")
    permission, = _until(status, lambda head: head["pending_requests"])["pending_requests"]
    assert _call(mcp, "steer", **steer_args)["state"] == "in_turn"
    approval = _call(mcp, "respond", task_id=task, request_id=permission["request_id"], option_id="accept",
                     review_sha256=permission["review_sha256"], source_snapshot_sha256=permission["source_snapshot_sha256"])
    assert approval["write_status"] == "written"
    _until(lambda: _call(mcp, "wait", task_id=task, seconds=.1), lambda head: head["final"])
    original_config = status()["configuration"]
    with closing(sqlite3.connect(database)) as db:
        stored = json.loads(db.execute("SELECT config FROM turn WHERE turn_id=?", (turn,)).fetchone()[0])
        assert stored["v"] == 3 and stored["inherit_requested"] and "requested" not in stored
        assert original_config["requested"] and original_config["effective"]["model"]["native_ref"] == {
            "operation_id": op, "connection_id": original_config["effective"]["reasoning_effort"]["native_ref"]["connection_id"],
        }
        assert "connection_id" not in json.dumps(stored["sections"])
    assert _result(mcp, task, turn, section="answer")[0] == answer
    summary, _ = _result(mcp, task, turn, section="transcript", transcript_view="summary")
    source = json.loads(summary)["source_refs"][-1]
    native, page = _result(mcp, task, turn, section="transcript", transcript_view="native", source_ref=source)
    assert page["source_status"] == "verified" and page["range_sha256"] == native_sha
    assert json.loads(native)["entries"] == [{"kind": "message", "role": "commentary", "text": commentary}]
    bad = mcp.call("result", task_id=task, turn_id=turn, section="transcript", transcript_view="native",
                   source_ref={**source, "range_sha256": "0" * 64})
    assert bad["code"] == "source_unavailable" and bad["reason"] == "binding_mismatch"
    assert mcp.dispatch("codex", key="codex-e2e", instruction="offline")["replayed"]

    kimi = mcp.dispatch("kimi", key="kimi-e2e")["task_id"]
    _until(lambda: _call(mcp, "status", task_id=kimi), lambda row: row["write_status"] == "written")
    assert _call(mcp, "cancel", task_id=kimi)["write_status"] == "written"
    assert _call(mcp, "wait", task_id=kimi, seconds=3)["state"] == "cancelled"
    assert mcp.call("steer", task_id=kimi, instruction="offline", request_key="refused")["code"] == "unsupported_provider"
    dsh = mcp.dispatch("dsh", key="dsh-e2e")["task_id"]
    first = _call(mcp, "wait", task_id=dsh, seconds=3)
    follow = _call(mcp, "followup", task_id=dsh, request_key="second", instruction="second")
    second = _call(mcp, "wait", task_id=dsh, seconds=3)
    assert second["final"] and second["operation_id"] == follow["operation_id"] and second["turn_id"] != first["turn_id"]
    _until(lambda: not list((lab.root / "locks").glob(f"*.claim.{sha256(dsh.encode()).hexdigest()}.lease")), bool)
    assert _call(mcp, "close", task_id=dsh)["native_session_closed"]
    assert _result(mcp, dsh, first["turn_id"], section="answer")[0] == "first DSH round"
    rows = _calls(mcp, lambda rows: any(row["tool"] == "close" for row in rows))
    for tool in ("dispatch", "followup", "respond", "steer", "cancel", "close"):
        assert any(row["tool"] == tool and row["class"] == "mutation" and row["operation_id"] for row in rows), rows
    assert any(row["tool"] == "steer" and row["class"] == "failure" for row in rows)
    assert not any(row["tool"] in ("tasks", "status", "wait", "list_delegates") for row in rows)
    assert not any(row["tool"] in ("attach", "configure") for row in rows)
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT count(*) FROM action WHERE kind IN ('attach','configure')").fetchone()[0] > 0
    assert mcp.close() == 0
    assert len(list((lab.root / "locks").iterdir())) == 2
    assert not list(lab.root.rglob("*.bin"))

    backup = _cli(lab, "state", "backup", "--state-dir", lab.root)["backup"]
    assert _cli(lab, "state", "verify", "--backup", backup)["orchestration"]["status"] == "verified"
    restored = lab.directory / "restored"
    generation = _cli(lab, "state", "restore", "--state-dir", restored, "--backup", backup)["generation"]
    assert generation["install_epoch"] == state.install_epoch + 1
    reread = lab.serve("--codex-binary", BINARIES["codex"], "--receipt-format", "compact-v1",
                       "--inline-answer-chars", 100, root=restored)
    assert _result(reread, task, turn, section="answer")[0] == answer
    head = _call(reread, "status", task_id=task)
    assert head["receipt_format"] == "compact-v1" and head["inline_answer"]["text"] == answer
    assert head["configuration"] == original_config
    assert _result(reread, task, turn, section="transcript", transcript_view="native", source_ref=source)[0] == native
    assert _call(reread, "status", task_id=dsh)["task_closed"]
    assert _call(reread, "steer", **steer_args)["state"] == "in_turn"
    assert reread.close() == 0
    assert _cli(lab, "usage", "report", "--state-dir", restored)["schema"] == "agent-chancery-usage-report-v2"


@pytest.mark.parametrize("event", ["Stop", "Interrupt"])
def test_pending_host_witness_is_archived_and_consumed_on_serve(lab, event):
    thread = str(uuid4())
    start = {"session_id": thread, "turn_id": "host-turn", "hook_event_name": "UserPromptSubmit"}
    hook = ("hook", "codex", "--state-dir", lab.root)
    assert lab.cli(*hook, "--state-generation", GENERATION, input=start).returncode == 0
    assert classify_root(lab.root).generation_format == GENERATION
    wrong = lab.cli(*hook, "--state-generation", "root-v0.2.6", input=start)
    assert wrong.returncode != 0 and "Cross-generation" in wrong.stderr
    with ModeBState.open(lab.root) as state, state.write():
        payload = {**start, "hook_event_name": event, "stop_hook_active": False}
        assert lab.cli(*hook, input=payload).returncode == 0
    folder = lab.root / "store" / "pending-host"
    path, = folder.iterdir()
    original = path.read_bytes()
    witness = f"store/pending-host/{path.name}"
    draft = folder / f"writing-{uuid4().hex}.json"
    draft.touch(mode=0o600)
    bad_schema = folder / f"writing-{uuid4().hex}.json"
    bad_schema.touch(mode=0o600)
    bad_schema.write_text('{"v":2,"incomplete":true}')
    report = _cli(lab, "state", "backup", "--state-dir", lab.root)
    backup = report["backup"]
    manifest = read_archive(backup)
    members = {row["relative_path"]: row["sha256"] for row in manifest["orchestration_required"]}
    assert members[witness] == sha256(original).hexdigest()
    assert f"store/pending-host/{draft.name}" not in members
    assert f"store/pending-host/{bad_schema.name}" not in members
    assert _cli(lab, "state", "verify", "--backup", backup)["status"] == "verified"
    damaged = json.loads(original)
    path.write_bytes(encode({**damaged, "nonce": uuid4().hex}))
    invalid = lab.cli("state", "backup", "--state-dir", lab.root)
    assert invalid.returncode != 0 and "witness scope" in invalid.stderr
    path.write_bytes(original)
    assert _cli(lab, "state", "compact", "--state-dir", lab.root)["status"] == "compacted"
    assert path.read_bytes() == original and not draft.exists() and not bad_schema.exists()
    restored = lab.directory / "restored"
    _cli(lab, "state", "restore", "--state-dir", restored, "--backup", backup)
    assert (restored / witness).read_bytes() == original
    for root in (lab.root, restored):
        mcp = lab.serve(root=root)
        invocation = f"codex-end:{path.stem}"
        rows = _calls(mcp, lambda rows: any(row["invocation_id"] == invocation for row in rows))
        record, = [row for row in rows if row["invocation_id"] == invocation]
        assert record["tool"] == "codex_" + event.lower()
        lineage = record["identity"]["lineage"]
        assert lineage == {"install_epoch": manifest["install_epoch"], "host_turn_id": "host-turn", "host_sequence": 1}
        _until(lambda: list((root / "store" / "pending-host").iterdir()), lambda files: not files)
        with ModeBState.open(root) as state, state.read() as db:
            current = db.execute("SELECT value FROM state_meta WHERE ns='host' AND k LIKE 'turn/%'").fetchone()
            if root == lab.root:
                expected = "idle" if event == "Stop" else "interrupted"
                assert json.loads(current["value"])["state"] == expected + ":host-turn"
            else:
                assert current is None
        assert mcp.close() == 0


def test_serving_defaults_to_legacy_and_rejects_cross_generation(lab):
    legacy = lab.serve()
    assert classify_root(lab.root).generation_format == "root-v0.2.6"
    assert "coverage" not in _call(legacy, "info", section="calls")
    assert legacy.close() == 0
    for command in (("serve",), ("usage", "report")):
        failed = lab.cli(*command, "--state-dir", lab.root, "--state-generation", GENERATION)
        assert failed.returncode != 0 and "Cross-generation" in failed.stderr
    rollout = lab.workspace / "usage.jsonl"
    at = "2026-01-01T00:00:00Z"
    counts = {"input_tokens": 80, "output_tokens": 25, "total_tokens": 105}
    rollout.write_bytes(encode({"type": "session_meta", "timestamp": at, "payload": {"id": "usage-e2e"}})
                        + encode({"type": "event_msg", "timestamp": at, "payload": {
                            "type": "token_count", "info": {"total_token_usage": counts},
                        }}))
    ledger = lab.directory / "mode-b-ledger"
    imported = _cli(lab, "usage", "import", "--state-dir", ledger, "--state-generation", GENERATION,
                    "--codex-rollout", rollout)
    assert imported["counts"]["inserted"] == 1 and classify_root(ledger).generation_format == GENERATION
    report = _cli(lab, "usage", "report", "--state-dir", ledger, "--provider", "codex")
    assert report["totals"]["total_tokens"] == 105
    config = lab.cli("config", "--state-generation", GENERATION, "--receipt-format", "compact-v1",
                     "--inline-answer-chars", "256")
    assert config.returncode == 0
    for value in ("--state-generation", GENERATION, "--receipt-format", "compact-v1", "--inline-answer-chars", "256"):
        assert json.dumps(value) in config.stdout

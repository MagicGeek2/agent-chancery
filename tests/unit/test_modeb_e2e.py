"""Mode B through the installed CLI and MCP stdio, with local scripted peers."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

import pytest

from chancery.api.modeb_info import read_agy_working_mode
from chancery.native import encode
from chancery.policy.store import publish_policy, read_file
from chancery.state.archive import read_archive
from chancery.state.classify import classify_root
from chancery.state.generation import open_state
from chancery.state.modeb_store import AdmissionKey, ModeBState, NativeBinding, ReserveRequest
from peers import codex_frames
from peers.control import BINARIES
from test_modeb_provider import _acp_answer, _open_acp, _open_codex, _update
from test_v027_agy_probe import SESSION as AGY_SESSION, _auth_steps


GENERATION = "mode-b/1"


@pytest.fixture
def lab(default_lab):
    return default_lab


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
    fields = {"task_id": task, "limit": 139, **kwargs}
    if turn is not None:
        fields["turn_id"] = turn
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
        *streamed[:2], {"stderr": "Codex fixture stderr\n"},
        {"gate": "streaming"}, *codex_frames.steer_steps("Add a check"), {"gate": "steer-item"},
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
    mcp = lab.serve("--codex-binary", BINARIES["codex"], env=env,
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
    resource, page = _result(mcp, task, None, section="resource")
    resources = json.loads(resource)
    assert page["turn_id"] == turn and resources["native_session_id"] == codex_frames.THREAD_ID
    assert resources["attached"] and resources["transport_open"] and resources["pid"] > 0
    assert resources["program"] == {"path": str(BINARIES["codex"]), "mode": "cli", "version": "0.171.0"}
    stderr = _until(lambda: json.loads(_result(mcp, task, None, section="stderr")[0]),
                    lambda value: value["bytes_received"] > 0)
    assert stderr["observation"] == "live" and stderr["tail"] == "" and "bytes_retained" not in stderr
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
    stale_reply = mcp.call("respond", task_id=task, request_id=permission["request_id"], option_id="accept",
                           review_sha256=permission["review_sha256"], source_snapshot_sha256=permission["source_snapshot_sha256"])
    assert stale_reply["code"] == "binding_mismatch"
    assert (stale_reply["operation_id"], stale_reply["turn_id"]) == (op, turn)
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
    kimi_active = _until(lambda: _call(mcp, "status", task_id=kimi), lambda row: row["write_status"] == "written")
    early = mcp.call("followup", task_id=kimi, instruction="offline", request_key="too-early")
    assert early["code"] == "task_not_ready"
    assert (early["operation_id"], early["turn_id"]) == (kimi_active["operation_id"], kimi_active["turn_id"])
    assert _call(mcp, "cancel", task_id=kimi)["write_status"] == "written"
    assert _call(mcp, "wait", task_id=kimi, seconds=3)["state"] == "cancelled"
    bad_steer = mcp.call("steer", task_id=kimi, instruction="offline", request_key="refused")
    assert bad_steer["code"] == "unsupported_provider"
    assert (bad_steer["operation_id"], bad_steer["turn_id"]) == (kimi_active["operation_id"], kimi_active["turn_id"])
    dsh = mcp.dispatch("dsh", key="dsh-e2e")["task_id"]
    first = _call(mcp, "wait", task_id=dsh, seconds=3)
    follow = _call(mcp, "followup", task_id=dsh, request_key="second", instruction="second")
    second = _call(mcp, "wait", task_id=dsh, seconds=3)
    assert second["final"] and second["operation_id"] == follow["operation_id"] and second["turn_id"] != first["turn_id"]
    late = mcp.call("cancel", task_id=dsh)
    assert late["code"] == "task_not_active"
    assert (late["operation_id"], late["turn_id"]) == (second["operation_id"], second["turn_id"])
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


def test_modeb_dispatch_and_followup_verify_published_policy(lab):
    session = "policy-session"
    opening = _open_acp("kimi", session)
    opening[1]["send"]["result"]["agentInfo"] = {"name": "fixture-kimi", "version": "1.2.3"}
    lab.peers.plan("kimi", [*opening, *_acp_answer(session, "first")])
    lab.peers.plan("kimi", [*_open_acp("kimi", session, followup=True), *_acp_answer(session, "second")], connection=2)
    mcp = lab.serve()
    first = mcp.dispatch("kimi", key="valid-policy")
    head = _call(mcp, "wait", task_id=first["task_id"], seconds=3)
    assert head["final"]
    path = lab.root / "policy.toml"
    original = path.read_bytes()
    original_revision = sha256(original).hexdigest()
    assert first["policy_revision"] == original_revision
    from tests.contract.mcp_cases import released_owner

    _until(lambda: released_owner(lab, head["task_id"], 1), bool)
    resource, page = _result(mcp, head["task_id"], None, section="resource")
    resources = json.loads(resource)
    assert page["turn_id"] == head["turn_id"]
    assert resources["program"] == {"path": str(BINARIES["kimi"]), "mode": "acp", "version": "1.2.3"}
    followup = {"task_id": head["task_id"], "instruction": "continue", "request_key": "policy-followup"}
    for tampered in (original + b"\n# unpublished edit\n", b"invalid TOML ["):
        path.write_bytes(tampered)
        refusals = (mcp.dispatch("dsh", key="tampered-policy"), mcp.dispatch("kimi", key="valid-policy"),
                    mcp.call("followup", **followup), mcp.call("info", section="policy"))
        for error in refusals:
            assert (error["code"], error["reason"]) == ("policy_unavailable", "policy_revision_mismatch")
            assert not error["this_call_may_have_sent"]
        assert refusals[2]["turn_id"] == head["turn_id"]
        assert not lab.peers.events("dsh") and not lab.peers.events("kimi", connection=2)
    with ModeBState.open(lab.root) as state:
        disabled = publish_policy(state, original + b"\n[delegation]\nmax_active=0\n",
                                  expected_revision=read_file(lab.root).revision, source="policy_edit")
        refused = mcp.call("followup", **followup)
        assert refused["code"] == "capacity_reached" and refused["limit_scope"] == "global_execution"
        assert refused["turn_id"] == head["turn_id"] and refused["occupants"] == []
        assert refused["read"]["tool"] == "tasks" and not lab.peers.events("kimi", connection=2)
        changed = publish_policy(state, original + b"\n# approved edit\n",
                                 expected_revision=disabled.revision, source="policy_edit")
    replayed = mcp.dispatch("kimi", key="valid-policy")
    assert replayed["replayed"] and replayed["policy_revision"] == original_revision
    continued = _call(mcp, "followup", **followup)
    assert continued["policy_revision"] == changed.revision
    assert _call(mcp, "wait", task_id=head["task_id"], seconds=3)["operation_id"] == continued["operation_id"]
    with ModeBState.open(lab.root) as state:
        publish_policy(state, original, expected_revision=changed.revision, source="policy_edit")
    replayed = _call(mcp, "followup", **followup)
    assert replayed["replayed"] and replayed["policy_revision"] == changed.revision
    assert mcp.close() == 0


def _plan_codex_menu(lab, connection):
    initialize = codex_frames.initialize_steps()
    initialize[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    lab.peers.plan("codex", [
        *initialize,
        {"recv": {"method": "model/list"}, "capture_id": "catalog"},
        {"send": {"result": {"data": [{"model": "gpt-6.2-sol", "supportedReasoningEfforts": [
            {"reasoningEffort": "max"}, {"reasoningEffort": "low"},
        ]}]}}, "reply_to": "catalog"},
        {"recv": {"method": "account/rateLimits/read"}, "capture_id": "quota"},
        {"send": {"error": {"code": -32601, "message": "fixture"}}, "reply_to": "quota"},
    ], connection=connection)


def test_modeb_codex_catalog_validates_admission_and_reports_original_success(lab):
    _plan_codex_menu(lab, 1)
    _plan_codex_menu(lab, 3)
    steps = codex_frames.completed_steps(text="proved combination")
    finished = steps[-1]["send"]["params"]["turn"]["items"][0]
    lab.peers.plan("codex", [
        *_open_codex(lab), *codex_frames.turn_steps(),
        *codex_frames.history_steps(lab.workspace, items={codex_frames.TURN_ID: [[finished]]}), *steps,
        {"gate": "catalog-task-open"},
    ], connection=2)
    mcp = lab.serve("--codex-binary", BINARIES["codex"])

    def catalog(connection, **options):
        view = _call(connection, "info", section="agents", provider="codex", **options)
        return view["entries"][0]["last_success_at"], {
            row["effort"]: row for row in view["catalogs"]["codex"]["combinations"]
        }

    success, menu = catalog(mcp)
    assert success["value"] == "unknown" and menu["max"]["reason"] == "no_success_on_this_route"
    rejected = mcp.dispatch("codex", key="bad-effort", model="gpt-6.2-sol", reasoning_effort="unsupported")
    assert rejected["code"] == "model_combination_unavailable" and rejected["reason"] == "unsupported_effort"
    assert set(rejected["available_efforts"]) == {"max", "low"} and not lab.peers.events("codex", connection=2)
    receipt = _call(mcp, "dispatch", **menu["max"]["dispatch"], workspace=str(lab.workspace),
                    instruction="prove this combination", request_key="verified-effort")
    head = _call(mcp, "wait", task_id=receipt["task_id"], seconds=3)
    assert head["final"]
    rejected = mcp.call("followup", task_id=receipt["task_id"], request_key="bad-followup-effort",
                        instruction="continue", reasoning_effort="unsupported")
    assert rejected["reason"] == "unsupported_effort" and rejected["turn_id"] == head["turn_id"]
    success, menu = catalog(mcp, refresh=False)
    assert success["source"] == "bound_native" and success["value"] == success["observed_at"]
    assert menu["max"]["availability"] == "available" and menu["low"]["reason"] == "no_success_for_combination"
    proved = menu["max"]["business_outcome"]
    assert proved["ref"] == {key: head[key] for key in ("task_id", "operation_id", "turn_id")}
    assert proved["observed_at"] == success["observed_at"]
    assert menu["max"]["configuration_evidence"]["reasoning_effort"]["value"] == "max"
    listed = _call(mcp, "list_delegates", requested_name="codex")
    delegate = next(row for row in listed["rows"] if row["provider"] == "codex")
    assert delegate["business_outcome"] == listed["requested"]["business_outcome"] == proved
    assert "no_success_on_this_route" not in delegate["limitations"]
    other = lab.serve("--codex-binary", BINARIES["codex"])
    other_success, other_menu = catalog(other)
    assert other_success["value"] == "unknown" and other_menu["max"]["availability"] == "unverified"
    other_delegate = _call(other, "list_delegates", requested_name="codex")["requested"]
    assert "business_outcome" not in other_delegate
    assert other.close() == mcp.close() == 0


def test_modeb_agy_combination_alias_uses_menu_and_restores_working_mode(lab):
    with open_state(lab.root) as state:
        document = read_file(lab.root)
        publish_policy(state, document.data.replace(b'[permissions.agy]\ndefault = "native"',
                                                    b'[permissions.agy]\nallowed = ["native", "skip"]\ndefault = "skip"'),
                       expected_revision=document.revision, source="policy_edit")
    model, alias, session = "gemini-4-neon", "gemini-4-neon-high", "agy-working-mode"
    lab.peers.plan("agy", _auth_steps({"result": AGY_SESSION}, closes=True))
    lab.peers.plan("agy", [*_open_acp("agy", session, model=model), *_acp_answer(session, "from alias")], connection=2)
    lab.peers.plan("agy", [*_open_acp("agy", session, model=model, followup=True),
                           *_acp_answer(session, "resumed same mode")], connection=3)
    mcp = lab.serve("--agy-binary", BINARIES["agy"])
    unverified = mcp.dispatch("agy", key="no-acp-mapping", model=alias)
    assert unverified["reason"] == "agy_acp_combination_unverified" and not lab.peers.events("agy")
    catalog = _call(mcp, "info", section="agents", provider="agy")["catalogs"]["agy"]
    timing = catalog["cli_menu"]["timing"]
    assert set(timing) == {"models_ms", "auth_ms"} and all(ms >= 0 for ms in timing.values())
    mapped, = (item for item in catalog["cli_menu"]["items"] if item["combination_id"] == alias)
    assert mapped["combination_dispatch"] == {"provider": "agy", "model": alias}
    conflicting = mcp.dispatch("agy", key="conflicting-effort", model=alias, reasoning_effort="low")
    assert conflicting["reason"] == "conflicting_combination_effort" and not lab.peers.events("agy", connection=2)
    receipt = mcp.dispatch("agy", key="mapped-combination", model=alias)
    first = _call(mcp, "wait", task_id=receipt["task_id"], seconds=3)
    assert first["final"]
    resolved = first["configuration"]["requested"]["resolved"]
    assert (resolved["model"], resolved["reasoning_effort"]) == (model, "high")
    assert first["configuration"]["effective"]["mode"]["value"] == "default"
    with ModeBState.open(lab.root) as state:
        scope = {"session_id": session, "home": str(lab.home), "workspace": str(lab.workspace)}
        assert read_agy_working_mode(state, **scope) == "default"
        assert read_agy_working_mode(state, **{**scope, "session_id": "foreign-session"}) is None
        assert read_agy_working_mode(state, **{**scope, "workspace": str(lab.directory)}) is None
    following = _call(mcp, "followup", task_id=first["task_id"], instruction="continue", request_key="same-mode")
    second = _call(mcp, "wait", task_id=first["task_id"], seconds=3)
    assert second["final"] and following["operation_id"] == second["operation_id"]
    [restored] = lab.peers.received("agy", connection=3, method="session/set_mode")
    assert restored["params"] == {"sessionId": session, "modeId": "default"}
    assert mcp.close() == 0


@pytest.mark.parametrize("scope,settings", [
    ("open", "[delegation.concurrency]\nmax_open=1\n"),
    ("global_execution", "[delegation]\nmax_active=1\n"),
    ("global_execution", "[delegation]\nmax_active=0\n"),
    ("provider_execution", "[delegation.concurrency]\nmax_open=2\n[delegation.concurrency.providers.kimi]\nmax_active=0\n"),
])
def test_modeb_capacity_refusal_is_readable_at_the_limit(lab, scope, settings):
    with open_state(lab.root) as state:
        document = read_file(lab.root)
        publish_policy(state, document.data + b"\n" + settings.encode(), expected_revision=document.revision,
                       source="policy_edit")
        holding = None
        if "max_active=0" not in settings:
            key = AdmissionKey("dsh", "dispatch", "holder", sha256(b"holder").hexdigest(), 2)
            ref = state.admission_store.reserve(ReserveRequest(
                key, str(lab.workspace), "project", "holder", startup={"label": "holding"},
            )).ref
            with state.leases.try_acquire("task", ref.task_id, owner_id="fixture") as lease, state.write() as tx:
                owner = tx.claim_owner(ref.task_id, 0, lease=lease)
                holding = tx.bind_turn(ref, NativeBinding("home", "session", "original", owner.epoch, 1, "turn"),
                                       {}, lease=lease)
    mcp = lab.serve()
    reply = mcp.dispatch("kimi", key="blocked")
    assert reply["code"] == "capacity_reached" and reply["limit_scope"] == scope
    assert reply["available"] == 0 and reply["accepted"] is False and reply["occupants_truncated"] is False
    if holding is not None:
        [occupant] = reply["occupants"]
        assert occupant["task_id"] == holding.task_id and occupant["provider"] == "dsh"
        assert reply["read"]["tool"] == "wait"
        group = _call(mcp, "wait", **reply["read"]["arguments"])
        assert group["unknown"][0]["operation_id"] == holding.operation_id
        closed = mcp.call("close", task_id=holding.task_id)
        assert closed["code"] == "owner_unavailable"
        assert (closed["operation_id"], closed["turn_id"]) == (holding.operation_id, holding.turn_id)
    else:
        assert reply["limit"] == 0 and reply["occupants"] == []
        assert reply["read"]["tool"] == "tasks"
        assert _call(mcp, "tasks", **reply["read"]["arguments"])["tasks"] == []
    if scope == "provider_execution":
        excluded = _call(mcp, "list_delegates", requested_name="kimi")["requested"]
        assert excluded["reason"] == "capacity_reached" and excluded["capacity"]["limit"] == 0
    assert not lab.peers.events("kimi") and mcp.close() == 0


@pytest.mark.parametrize("granularity", ["session", "host_process"])
def test_modeb_agy_pool_and_mine_share_the_same_caller_key(lab, granularity):
    with open_state(lab.root) as state:
        document = read_file(lab.root)
        publish_policy(state, document.data + b"""
[delegation.concurrency]
max_open = 3
[delegation.concurrency.providers.kimi]
max_active = 1
first_session_burst = 1
""", expected_revision=document.revision, source="policy_edit")
    patch = lab.directory / "host-fixture"
    patch.mkdir()
    (patch / "sitecustomize.py").write_text(
        "import os\n"
        "from chancery.hosts import agy\n"
        "agy.native_owner = lambda: {'pid': int(os.environ['FIXTURE_AGY_PID']), 'started': 'fixture'}\n",
        encoding="utf-8",
    )

    def client(session, pid):
        env = {"PYTHONPATH": str(patch), "ANTIGRAVITY_CONVERSATION_ID": session, "FIXTURE_AGY_PID": str(pid)}
        return lab.serve(client_name="antigravity-client", env=env)

    first_session, next_session = ("caller-a", "caller-b") if granularity == "session" else ("", "")
    origin = client(first_session, 101)
    same = client(first_session, 101)
    different = client(next_session, 101 if granularity == "session" else 202)
    for connection in (1, 2):
        session = f"callee-{connection}"
        lab.peers.plan("kimi", [*_open_acp("kimi", session), {"gate": "occupied"}, *_acp_answer(session, "done")],
                       connection=connection)
    original = origin.dispatch("kimi", key="regular")
    lab.peers.wait_gate("kimi", "occupied")
    mine = _call(same, "tasks", scope="mine")
    assert mine["scope_basis"] == granularity and [task["task_id"] for task in mine["tasks"]] == [original["task_id"]]
    denied = _call(same, "list_delegates", requested_name="kimi")["requested"]
    assert denied["reason"] == "capacity_reached" and denied["capacity"]["caller_granularity"] == granularity
    refusal = same.dispatch("kimi", key="same-caller")
    assert refusal["limit_scope"] == "provider_execution" and refusal["reason"] == "caller_already_active"
    assert [task["task_id"] for task in refusal["occupants"]] == [original["task_id"]]
    available = _call(different, "list_delegates", requested_name="kimi")["requested"]
    assert available["status"] == "available" and available["capacity"]["burst_available"] == 1
    burst = different.dispatch("kimi", key="burst")
    lab.peers.wait_gate("kimi", "occupied", connection=2)
    mine = _call(different, "tasks", scope="mine")
    assert mine["scope_basis"] == granularity and [task["task_id"] for task in mine["tasks"]] == [burst["task_id"]]
    for connection, (mcp, row) in enumerate(((origin, original), (different, burst)), 1):
        lab.peers.release("kimi", "occupied", connection=connection)
        assert _call(mcp, "wait", task_id=row["task_id"], seconds=3)["final"]
    assert origin.close() == same.close() == different.close() == 0


@pytest.mark.parametrize("event", ["Stop", "Interrupt"])
def test_pending_host_witness_is_archived_and_consumed_on_serve(lab, event):
    thread = str(uuid4())
    start = {"session_id": thread, "turn_id": "host-turn", "hook_event_name": "UserPromptSubmit"}
    hook = ("hook", "codex", "--state-dir", lab.root)
    assert lab.cli(*hook, input=start).returncode == 0
    assert classify_root(lab.root).generation_format == GENERATION
    wrong = lab.cli(*hook, "--state-generation", "root-v0.2.6", input=start)
    assert wrong.returncode != 0 and "unrecognized arguments" in wrong.stderr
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


def test_serving_defaults_to_modeb_and_rejects_removed_selector(lab):
    modeb = lab.serve()
    assert classify_root(lab.root).generation_format == GENERATION
    assert _call(modeb, "info", section="calls")["coverage"] == "mutations_host_proofs_failures_v1"
    assert modeb.close() == 0
    rollout = lab.workspace / "usage.jsonl"
    at = "2026-01-01T00:00:00Z"
    counts = {"input_tokens": 80, "output_tokens": 25, "total_tokens": 105}
    rollout.write_bytes(encode({"type": "session_meta", "timestamp": at, "payload": {"id": "usage-e2e"}})
                        + encode({"type": "event_msg", "timestamp": at, "payload": {
                            "type": "token_count", "info": {"total_token_usage": counts},
                        }}))
    ledger = lab.directory / "mode-b-ledger"
    imported = _cli(lab, "usage", "import", "--state-dir", ledger, "--codex-rollout", rollout)
    assert imported["counts"]["inserted"] == 1 and classify_root(ledger).generation_format == GENERATION
    report = _cli(lab, "usage", "report", "--state-dir", ledger, "--provider", "codex")
    assert report["totals"]["total_tokens"] == 105
    config = lab.cli("config", "--receipt-format", "compact-v1",
                     "--inline-answer-chars", "256")
    assert config.returncode == 0
    for value in ("--receipt-format", "compact-v1", "--inline-answer-chars", "256"):
        assert json.dumps(value) in config.stdout

    root = ("--state-dir", lab.root)
    setup = ("setup", "--client", "codex", "--dry-run", *root)
    for command in (("serve", *root), setup, ("state", "init", *root), ("agents", "probe", *root),
                    ("usage", "import", "--state-dir", ledger, "--codex-rollout", rollout),
                    ("usage", "report", "--state-dir", ledger), ("config", *root)):
        for generation in (GENERATION, "root-v0.2.6"):
            result = lab.cli(*command, "--state-generation", generation, input="")
            assert result.returncode != 0 and result.stdout == "", command
            assert "unrecognized arguments: --state-generation" in result.stderr, (command, result.stderr)
    for command in ("migrate", "activate", "cutover-status", "rollback", "upgrade-agy-subscriptions"):
        result = lab.cli("state", command, *root, input="")
        assert result.returncode != 0 and result.stdout == ""
        assert "invalid choice" in result.stderr and command in result.stderr
    for flag in ("--from-state-dir", "--policy-file", "--legacy-backup"):
        result = lab.cli(*setup, flag, lab.directory / "unused", input="")
        assert result.returncode != 0 and result.stdout == ""
        assert f"unrecognized arguments: {flag}" in result.stderr

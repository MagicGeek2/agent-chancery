"""Review summarizes evidence published in Mode B roots."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from uuid import uuid4

from chancery.cli import main
from chancery.common import fingerprint
from chancery.state.generation import open_state
from chancery.state.modeb_store import AuditCall, ReserveRequest
from chancery.state.types import AdmissionKey
from peers.codex_frames import resolved_step, turn_steps
from peers.control import BINARIES
from tests.contract.mcp_cases import accepted, eventually, pages
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v024_codex_callbacks import callbacks, reply_args
from tests.contract.v024_cases import connect
from tests.contract.v024_codex_cases import final_turn, opening
from tests.unit.test_modeb_hosts import _result, _wal_frames, _wal_window
from tests.unit.test_modeb_provider import _acp_answer, _open_acp


def _review(capsys, root, *args):
    assert main(["review", "--state-dir", str(root), "--json", *map(str, args)]) == 0
    raw = capsys.readouterr().out
    return json.loads(raw), len(raw.encode())


def test_modeb_wait_measures_only_the_poll_and_preserves_task_revision(default_lab, capsys):
    lab = default_lab
    session = "review-wait"
    lab.peers.plan("kimi", [*_open_acp("kimi", session), {"gate": "waiting"},
                            *_acp_answer(session, "complete")])
    env = _child_patch(lab, "from chancery.state import modeb_audit\nmodeb_audit.LONG_POLL_AUDIT_MS = 50.0\n")
    mcp = lab.serve(env=env)
    task = mcp.dispatch("kimi")["task_id"]
    lab.peers.wait_gate("kimi", "waiting")

    immediate = mcp.call("wait", task_id=task, seconds=0)
    quick_poll = mcp.call("wait", task_id=task, seconds=.01)
    blocked = mcp.call("wait", task_id=task, seconds=.08)
    assert all(item["wait_timed_out"] for item in (immediate, quick_poll, blocked))
    assert immediate["revision"] == blocked["revision"] == mcp.call("status", task_id=task)["revision"]
    lab.peers.release("kimi", "waiting")
    assert mcp.close() == 0

    with open_state(lab.root) as state, state.read() as db:
        rows = db.execute("""SELECT op,published_seq,timing_json,identity_json FROM call_audit
                             WHERE tool='wait' ORDER BY published_seq""").fetchall()
        # Sub-second polls skip WAL writes; the blocking long poll is persisted with poll_ms.
        assert len(rows) == 1 and rows[0]["published_seq"] and rows[0]["op"] is None
        assert json.loads(rows[0]["identity_json"])["lineage"]["task_id"] == task
        long_ms = json.loads(rows[0]["timing_json"])["poll_ms"]
        assert 65 <= long_ms < 1000

    report, _ = _review(capsys, lab.root, "--workspace", lab.workspace, "--section", "performance")
    [wait] = [item for item in report["performance"]["groups"] if item["tool"] == "wait"]
    assert wait["non_blocking_waits"]["count"] == 0
    assert wait["long_poll"]["count"] == 1 and wait["long_poll"]["missing_evidence"] == 0
    assert wait["long_poll"]["p95"] == long_ms


def test_immediate_modeb_wait_proofs_have_poll_evidence_and_ordinary_wait_has_no_wal(default_lab, capsys):
    lab = default_lab
    session, thread, group = "review-wait-proof", str(uuid4()), uuid4().hex
    lab.peers.plan("kimi", [*_open_acp("kimi", session), {"gate": "waiting"}, *_acp_answer(session, "complete")])
    env = _child_patch(lab, "from chancery.hosts.modeb_codex import Observer\nObserver.start = lambda self: None\n")
    mcp = lab.serve("--codex-desktop-notify", client_name="codex-mcp-client", env=env)
    meta = {"threadId": thread}
    receipt = mcp.dispatch("kimi", meta=meta)
    task = receipt["task_id"]
    lab.peers.wait_gate("kimi", "waiting")
    eventually(lambda: mcp.call("status", task_id=task), lambda head: head["write_status"] == "written")

    with open_state(lab.root) as state:
        _wal_window(state)
        assert mcp.call("wait", task_id=task, seconds=.05)["wait_timed_out"]
        assert _wal_frames(state) == 0

        lab.peers.release("kimi", "waiting")
        eventually(lambda: mcp.call("status", task_id=task), lambda head: head["final"])
        ticket = receipt["notification"]["ticket"]
        notice = _result(state, ticket)["completed"][2]
        with state.write(notify=False) as tx:
            [context] = tx._db.execute("SELECT context FROM subscription WHERE ticket=?", (ticket,)).fetchone()
            tx.put_meta("host", f"notice-group/{group}", {"v": 1, "install_epoch": state.generation.install_epoch,
                        "host": "codex", "session": thread, "context": context, "events": [notice]})
    notice_read = mcp.call("wait", notification_id=group, seconds=0, meta=meta)
    assert notice_read["notification_id"] == group and not notice_read["wait_timed_out"]
    ready = mcp.call("wait", task_id=task, seconds=5, meta=meta)
    assert ready["final"] and not ready["wait_timed_out"]
    assert mcp.close() == 0

    with open_state(lab.root) as state, state.read() as db:
        assert [tuple(row) for row in db.execute("""
            SELECT class,json_extract(timing_json,'$.poll_ms') FROM call_audit WHERE tool='wait' ORDER BY published_seq
        """)] == [("host_proof", 0), ("host_proof", 0)]
    report, _ = _review(capsys, lab.root, "--section", "performance")
    waits = [item for item in report["performance"]["groups"] if item["tool"] == "wait"]
    assert sum(item["non_blocking_waits"]["count"] for item in waits) == 2
    assert all(item["long_poll"]["missing_evidence"] == 0 for item in waits)


def test_scoped_review_keeps_pre_admission_refusals_and_global_slow_reads(default_lab, capsys):
    lab = default_lab
    env = _child_patch(lab, """
import time
from chancery.api.info import Info
original = Info.list_delegates
def slow(self, *args, **kwargs):
    time.sleep(1.12)
    return original(self, *args, **kwargs)
Info.list_delegates = slow
""")
    other = lab.workspace.with_name(lab.workspace.name + "-other")
    other.mkdir()
    alias = lab.workspace.with_name("workspace-alias")
    alias.symlink_to(lab.workspace, target_is_directory=True)
    mcp = lab.serve("--codex-binary", BINARIES["codex"], env=env)
    assert mcp.dispatch("kimi", key="invalid", workspace=str(alias), task_id="not-a-dispatch-field")[
        "code"] == "invalid_params"
    assert mcp.dispatch("codex", key="denied", permissions={"sandbox": "workspace-write", "approval_policy": "never"})[
        "code"] == "permission_not_allowed"
    assert mcp.dispatch("kimi", key="outside", workspace=str(other), invalid_field=True)["code"] == "invalid_params"
    assert mcp.dispatch("kimi", key="missing", workspace=str(other / "missing"), invalid_field=True)["code"] == "invalid_params"
    assert "rows" in mcp.call("list_delegates")
    assert mcp.close() == 0

    with open_state(lab.root) as state, state.read() as db:
        assert db.execute("SELECT count(*) FROM task").fetchone()[0] == 0
        scopes = db.execute("""SELECT op,json_extract(identity_json,'$.workspace') FROM call_audit
                               WHERE tool='dispatch' ORDER BY published_seq""").fetchall()
        assert [tuple(row) for row in scopes] == [
            (None, str(lab.workspace.resolve())), (None, str(lab.workspace.resolve())), (None, str(other.resolve())),
            (None, None),
        ]
        [row] = db.execute("SELECT timing_json FROM call_audit WHERE tool='list_delegates'").fetchall()
        stacks = json.loads(row[0])["slow_stacks"]
        assert "handler" in stacks and 1 <= len(stacks) <= 4
        for traces in stacks.values():
            assert 1 <= len(traces) <= 2 and all(1 <= len(trace) <= 8 for trace in traces)
            assert all(set(frame) == {"file", "line", "function"} and Path(frame["file"]).name == frame["file"]
                       for trace in traces for frame in trace)

    scoped, _ = _review(capsys, lab.root, "--workspace", lab.workspace, "--last-calls", 2)
    assert scoped["scope"]["calls"] == scoped["refusals"]["raw_calls"] == 2
    assert {group["error_code"] for group in scoped["refusals"]["groups"]} == {"invalid_params", "permission_not_allowed"}
    assert scoped["unscoped"] == {"calls": 2, "refusals": 1, "slow_stacks": 1}
    assert str(lab.workspace) not in json.dumps(scoped)
    outside_window, _ = _review(capsys, lab.root, "--workspace", lab.workspace, "--until", "2000-01-01")
    assert outside_window["unscoped"] == dict.fromkeys(scoped["unscoped"], 0)
    whole, _ = _review(capsys, lab.root)
    slow, = [item for item in whole["performance"]["groups"] if item["tool"] == "list_delegates"]
    assert slow["slow_stacks"]["count"] == 1 and slow["slow_stacks"]["evidence_refs"]


def test_review_counts_answered_codex_form_approval(default_lab, capsys):
    lab = default_lab
    steps, expected = callbacks(lab, "admission", rpc_id=0)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *steps,
                            {"recv": {"id": 0, "result": expected}}, resolved_step(0),
                            *final_turn(lab, text="Approved form completed")])
    mcp = connect(lab, codex=True)
    receipt = accepted(mcp.dispatch("codex", instruction="Codex offline test"), "codex")
    prompt = eventually(lambda: mcp.call("wait", task_id=receipt["task_id"], seconds=0.1),
                        lambda row: bool(row.get("pending_requests")))
    request, = prompt["pending_requests"]
    assert request["method"] == steps[-1]["send"]["method"]
    assert request["kind"] == "permission"
    source = mcp.call("result", task_id=receipt["task_id"], request_id=request["request_id"])
    arguments = reply_args(request, receipt, "admission", expected)
    assert arguments["source_snapshot_sha256"] == source["source_snapshot_sha256"]
    response = mcp.call("respond", **arguments)
    assert "code" not in response and response["action_id"], response
    head = eventually(lambda: mcp.call("wait", task_id=receipt["task_id"], seconds=0.1),
                      lambda row: row.get("final") and row.get("prompt_terminal"))
    assert pages(mcp, "result", task_id=receipt["task_id"], turn_id=head["turn_id"])[1] == "Approved form completed"
    assert mcp.close() == 0

    after, _ = _review(capsys, lab.root, "--section", "approvals,scope")
    answered = after["approvals"]["answered"]
    assert answered["count"] == answered["response_ms"]["count"] == 1
    assert after["scope"]["undated"].get("approvals", 0) == 0


def test_review_summary_sections_and_parallel_workspace_selection(tmp_path, capsys):
    root = tmp_path / "state"
    clone = tmp_path / "chancery-clone"
    sibling = tmp_path / "chancery-sibling"
    another = tmp_path / "chancery-third"
    neighbor = tmp_path / "chancery-clone-other"
    with open_state(root) as state:
        for i in range(100):
            directory = (clone, sibling / "nested", another, neighbor)[i % 4]
            project = "example-project" if directory != neighbor else "other-project"
            name = f"call-{i}"
            saved = AuditCall(name, "review-client", "dispatch", timing={"elapsed_us": 2000 + i, "received_ns": 1767225600000000000})
            key = AdmissionKey("kimi", "dispatch", name, fingerprint(name), 1)
            request = ReserveRequest(key, str(directory), project, "fixture prompt", audit=saved,
                                     selection={"route_id": f"route-{i}"})
            with state.write() as tx:
                state.admission_store.reserve(request, tx=tx)
                tx.publish_call_audit(name, {"v": 1, "is_error": False, "frame_bytes": 100})

    full, full_bytes = _review(capsys, root)
    summary, summary_bytes = _review(capsys, root, "--view", "summary")
    assert summary_bytes < full_bytes / 3
    assert summary["scope"] == full["scope"]
    assert summary["routes"]["count"] == full["routes"]["count"] == 100
    assert summary["routes"]["omitted_groups"] == 95
    assert summary["performance"]["groups"][0]["total_ms"]["p95"] == full["performance"]["groups"][0]["total_ms"]["p95"]
    assert _review(capsys, root, "--workspace", clone)[0]["scope"]["calls"] == 25
    assert _review(capsys, root, "--workspace", clone, "--workspace", sibling)[0]["scope"]["calls"] == 50
    assert _review(capsys, root, "--project", "example-project")[0]["scope"]["calls"] == 75
    selected, _ = _review(capsys, root, "--workspace", neighbor, "--project", "example-project",
                          "--view", "summary", "--section", "scope,refusals", "--section", "approvals,subscriptions")
    assert list(selected) == ["scope", "refusals", "approvals", "subscriptions"]
    assert selected["scope"]["calls"] == 100
    assert main(["review", "--state-dir", str(root), "--section", "routes", "--view", "summary"]) == 0
    output = capsys.readouterr().out
    assert "路线与模型配置" in output and "拒绝与参数摩擦" not in output


def test_modeb_review_parses_json_close_receipt_without_crashing(tmp_path, capsys):
    root = tmp_path / "modeb-close-receipt"
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with open_state(root) as state:
        saved = AuditCall("call-close-1", "review-client", "dispatch",
                          timing={"elapsed_us": 1000, "received_ns": 1767225600000000000})
        key = AdmissionKey("codex", "dispatch", "close-key-1", fingerprint("close-key-1"), 1)
        request = ReserveRequest(key, str(workspace), "example-project", "fixture prompt", audit=saved,
                                 selection={"route_id": "route-close"})
        with state.write() as tx:
            state.admission_store.reserve(request, tx=tx)
            tx.publish_call_audit("call-close-1", {"v": 1, "is_error": False, "frame_bytes": 100})
    with closing(sqlite3.connect(root / "store" / "state.sqlite3")) as db, db:
        task_row = db.execute("SELECT id FROM task").fetchone()
        op_row = db.execute("SELECT id FROM operation").fetchone()
        db.execute("""
            INSERT INTO action(action_id,task,op,interaction,kind,scope_key,fingerprint,phase,attempt,epoch,intent,receipt)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
        """, ("close-act-1", task_row[0], op_row[0], None, "close", "close:close-act-1",
              bytes.fromhex(fingerprint("close-req-1")), "sent", 1, 1, "{}",
              '{"write_status":"written","recorded_us":1767225601000000}'))

    report, _ = _review(capsys, root)
    assert report["lifecycle"]["task_close"]
    unconfirmed = next(row for row in report["lifecycle"]["task_close"] if row["state"] == "unconfirmed")
    assert unconfirmed["count"] == 1

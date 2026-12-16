"""Offline review of Mode B evidence, without touching native bodies."""

from contextlib import closing
from datetime import UTC, date, datetime, timedelta
import json
import sqlite3

import pytest

from chancery.cli import main
from chancery.common import dumps, fingerprint
from chancery.feedback.issues import REF_FIELDS
from chancery.feedback.review import _samples, review
from chancery.state.generation import open_state
from chancery.state.modeb_store import NativeBinding, ReserveRequest, TerminalEvidence
from chancery.state.types import AdmissionKey


BASE = datetime(2026, 1, 2, tzinfo=UTC)
BASE_US = int(BASE.timestamp()) * 1_000_000


def at(seconds):
    return (BASE + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def stamp(seconds):
    return BASE_US + int(seconds * 1_000_000) if seconds is not None else None


def add_task(db, name, provider, workspace, seconds=0):
    return db.execute("""
        INSERT INTO task(task_id,provider,workspace,project_key,created_us,startup,head)
        VALUES(?,?,?,'test',?,'{}','{}') RETURNING id
    """, (name, provider, str(workspace), stamp(seconds))).fetchone()[0]


def add_operation(db, task, provider, name, *, seconds=0, kind="dispatch", route="route",
                  caller="codex", connected=None, terminal=None, stop=None, ended=None,
                  turn_id=None, config=None, facts=None, current=False):
    op = db.execute("""
        INSERT INTO operation(operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,accepted_us,
                              prompt,is_current,active,selection,receipt,business,facts)
        VALUES(?,?,?,?,?,zeroblob(32),1,?,'fixture',?,0,?,'{}','pending',?) RETURNING id
    """, (name, task, provider, kind, name, stamp(seconds) or 0, current,
          dumps({"caller_family": caller, "route_id": route}), dumps(facts or {}))).fetchone()[0]
    if connected:
        db.execute("""
            INSERT INTO turn(op,turn_id,connection_id,owner_epoch,prompt_seq,binding,config,terminal_kind,
                             terminal_us,terminal_basis,attribution,progress,transcript)
            VALUES(?,?,?,1,1,'{}',?,?,?,?,'{}','{}','{}')
        """, (op, turn_id or f"turn:{name}", connected, dumps(config or {}),
              terminal, stamp(ended) if terminal else None, dumps({"native_state": stop}) if terminal else None))
    return op


def add_audit(db, name, seq, connection, tool, provider, op, timing, output):
    db.execute("""
        INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,class,provider,op,identity_json,
                               timing_json,output_json,read_candidate)
        VALUES(?,?,?,?,'host_proof',?,?,'{}',?,?,1)
    """, (name, seq, connection, tool, provider, op, dumps(timing), dumps(output)))


def add_action(db, task, op, kind, name, phase, *, request=None, answered=None):
    receipt = dumps({"attempts": [{"write_status": "written", "recorded_us": stamp(answered)}]}) if answered else None
    db.execute("""
        INSERT INTO action(action_id,task,op,interaction,kind,scope_key,fingerprint,phase,attempt,epoch,intent,receipt)
        VALUES(?,?,?,?,?,?,zeroblob(32),?,1,1,'{}',?)
    """, (name, task, op, request, kind, name, phase, receipt))


def add_interaction(db, op, name, state, kind=None, blocking=True, *, created=None):
    seq = db.execute("SELECT coalesce(max(id),0)+1 FROM interaction").fetchone()[0]
    binding = {"kind": kind, "blocking": blocking}
    if created is not None:
        binding["source_ref"] = {"observed_us": stamp(created)}
    # The review must not load this native body.
    return db.execute("""
        INSERT INTO interaction(op,request_id,part,part_key,seq,generation,state,method,rpc,conn,body,sha,binding)
        VALUES(?,?,'request','0',?,1,?,'fixture/request',?, 'native',zeroblob(200000),zeroblob(32),?) RETURNING id
    """, (op, name, seq, state, str(seq), dumps(binding))).fetchone()[0]


def add_event(db, op, name, seconds):
    return db.execute("""
        INSERT INTO delivery(op,event_key,revision,state,recorded_us,facts)
        VALUES(?,?,'1','event',?,'{}') RETURNING id
    """, (op, name, stamp(seconds))).fetchone()[0]


def modeb_configuration(settings, op, native, accepted_us):
    native_ref = {"operation_id": op.operation_id, "connection_id": native.connection_id}
    return {"v": 1, "effective": {
        field: {"value": value, "level": "server_reported", "source": "acp_config_readback",
                "observed_us": accepted_us, "native_ref": native_ref}
        for field, value in settings.items()
    }}


@pytest.fixture
def state(tmp_path):
    root = tmp_path / "state"
    alpha, beta = tmp_path / "private-workspace", tmp_path / "private-workspace-other"
    with open_state(root) as state:
        database, root_id = state.db_path, state.generation.state_root_id
    with closing(sqlite3.connect(database)) as db, db:
        kimi = add_task(db, "t1", "kimi", alpha)
        codex = add_task(db, "t2", "codex", alpha / "nested", 1)
        agy = add_task(db, "t3", "agy", beta, 2)
        model = {"model": {"value": "model-a", "level": "server_reported"}}
        first = add_operation(db, kimi, "kimi", "op1", route="user-route", connected="native-a",
                              turn_id="turn1", terminal="native_stop", stop="cancelled", ended=89,
                              facts={"confirmed": model})
        followup = add_operation(db, kimi, "kimi", "op2", seconds=180, kind="followup", route="user-route",
                                 connected="native-a", turn_id="turn2", current=True,
                                 facts={"legacy_outcome": {"state": "observation_ended"}})
        command = add_operation(db, codex, "codex", "op3", seconds=1, route="cli-route", connected="native-b",
                                turn_id="turn3", caller="claude", current=True)
        other = add_operation(db, agy, "agy", "op4", seconds=2, route="other-route", caller="dsh", current=True)
        ops = {"op1": first, "op2": followup, "op3": command, "op4": other}
        db.executemany("""
            INSERT INTO capacity(op,started_us,state,released_us,basis,proof,resume_reason,granularity)
            VALUES(?,?,?,?,?,?,?,'session')
        """, [
            (first, stamp(0), "released", stamp(89), "native_terminal", "{}", None),
            (followup, stamp(180), "held", None, None, None, None),
            (command, stamp(1), "held_unknown", None, None, None, None),
            (other, stamp(2), "released", stamp(10), "native_terminal",
             '{"v":1,"writer_exit_basis":{"source":"process","reason":"original_native_process_exited"}}',
             "original_native_process_exited"),
        ])
        add_action(db, codex, command, "close", "unconfirmed-close", "unknown")

        def audit(n, seconds, tool, *, task="t1", op="op1", provider="kimi", connection="client-a", error=None,
                  audit_error=False, total=10, size=200, extra=None):
            output = {"received_at": at(seconds), "caller_family": "codex", "is_error": error is not None,
                      "frame_bytes": size, **(extra or {})}
            if error:
                output["error"] = {"code": error, "message": "raw private text"}
            if audit_error:
                output["audit_errors"] = [{"code": "audit_unavailable", "message": "private audit text"}]
            timing = {"total_ms": total}
            if tool == "wait":
                timing["poll_ms"] = total - 50
            if total > 1000:
                timing["slow_stacks"] = {"handler": [{"filename": str(alpha / "internal.py")}]}
            add_audit(db, f"i{n}", n, connection, tool, provider, ops.get(op), timing, output)

        audit(1, 10, "dispatch", error="invalid_params", audit_error=True)
        audit(2, 50, "dispatch", error="invalid_params")
        audit(3, 131, "dispatch", error="invalid_params")
        audit(4, 132, "dispatch", audit_error=True, total=25)
        audit(5, 133, "dispatch", error="invalid_params")
        audit(6, 140, "wait", total=8500, size=20000)
        audit(7, 142, "info", error="native_catalog_timeout",
              extra={"section": "agents", "refresh": True, "catalog_probed": True})
        audit(8, 144, "info", task=None, op=None, error="native_catalog_timeout", extra={"section": "agents"})
        audit(9, 146, "cancel")
        audit(10, 148, "cancel", task="t2", op="op3", provider="codex", connection="client-b")
        audit(11, 400, "dispatch", task="t3", op="op4", provider="agy", error="invalid_params")
        audit(12, 420, "info", task=None, op=None, extra={"section": "agents", "refresh": False,
                                                         "catalog_probed": False, "catalog_status": "timeout"})
        audit(13, 430, "info", task=None, op=None, extra={"section": "policy", "catalog_status": "timeout"})
        audit(14, 440, "list_delegates", task=None, op=None, extra={"catalog_status": "timeout"})
        audit(15, 450, "info", task=None, op=None, extra={"section": "agents", "catalog_probed": True,
                                                         "catalog_status": "observed"})
        audit(16, 460, "info", task=None, op=None, extra={"section": "agents", "catalog_probed": False,
                                                         "catalog_reason": "native_catalog_timeout"})

        add_action(db, kimi, first, "cancel", "cancel-a", "confirmed")
        add_action(db, codex, command, "cancel", "cancel-b", "unknown")
        req_a = add_interaction(db, first, "req-a", "reply_written", "permission", created=20)
        req_b = add_interaction(db, command, "req-b", "ended", "permission", created=30)
        add_action(db, kimi, first, "reply", "reply-a", "sent", request=req_a, answered=22)
        add_action(db, codex, command, "reply", "reply-b", "confirmed", request=req_b, answered=36)
        add_interaction(db, followup, "req-p", "pending", "permission", created=190)
        question = add_interaction(db, followup, "req-q-a", "answered", "question", created=200)
        add_action(db, kimi, followup, "reply", "reply-q", "sent", request=question, answered=280)
        add_interaction(db, command, "req-missing", "pending")
        add_interaction(db, command, "req-q-p", "pending", "question", blocking=False, created=90)
        add_interaction(db, command, "req-nonblocking", "pending", "permission", blocking=False, created=91)

        def subscription(op, ticket, origin, host, state, level, losses):
            return db.execute("""
                INSERT INTO subscription(ticket,op,origin,conn,host,recipient_key,channel,state,level,session,binding,schedule)
                VALUES(?,?,?,'client',?,?,'event_wake',?,?,?,?, '{}') RETURNING id
            """, (ticket, op, origin, host, ticket, state, level, ticket if level == "session" else None,
                  dumps({"watch_loss_count": losses}))).fetchone()[0]

        pending = subscription(first, "s1", "i4", "kimi", "pending_binding", "pending", 3)
        active = subscription(command, "s2", "i10", "claude", "active", "session", None)
        subscription(other, "s3", "i11", "agy", "pending_binding", "pending", 6)
        event = add_event(db, first, "completed", 136)
        request_event = add_event(db, command, "needs_interaction", 10)
        db.executemany("""
            INSERT INTO delivery(op,sub,event,event_key,revision,notification_id,state,recorded_us,facts,claim)
            VALUES(?,?,?,?,'1',?,?,?,?,?)
        """, [
            (first, pending, event, "completed", "n1", "not_sent", stamp(136), "{}", None),
            (command, active, request_event, "needs_interaction", "n2", "delivery_unknown", stamp(10), "{}", "{}"),
        ])
    return root, database, alpha, root_id


def test_review_aggregates_five_dimensions_and_keeps_state_read_only(state, capsys):
    root, database, alpha, root_id = state
    before = {path.name: (path.stat().st_mtime_ns, path.read_bytes()) for path in database.parent.rglob("*") if path.is_file()}
    assert main(["review", "--state-dir", str(root), "--workspace", str(alpha),
                 "--since", "2026-01-02", "--until", "2026-01-02", "--json"]) == 0
    raw = capsys.readouterr().out
    report = json.loads(raw)
    assert report["state_root_id"] == root_id and report["scope"]["calls"] == 9
    assert "private-workspace" not in raw and "private text" not in raw and "internal.py" not in raw
    assert "other-route" not in raw and "requested-only" not in raw and "i11" not in raw

    refused = report["refusals"]
    group = next(row for row in refused["groups"] if row["error_code"] == "invalid_params")
    assert (group["count"], group["raw_calls"], group["denominator"]) == (3, 4, 5)
    assert group["affected_tasks"] == group["affected_connections"] == 1
    assert refused["audit_errors"]["count"] == 2
    waiting = next(row for row in report["performance"]["groups"] if row["tool"] == "wait")
    assert waiting["long_poll"]["p95"] == 8450 and waiting["total_ms"]["p95"] == 8500
    assert waiting["frame_bytes"]["p95"] == 20000
    assert waiting["slow_stacks"]["count"] == report["performance"]["directory_timeouts"]["count"] == 1

    life = report["lifecycle"]
    assert life["cancel_intents"]["count"] == 2
    assert {(row["capacity"], row["terminal"], row["count"]) for row in life["cancel_or_interrupt"]} == {
        ("released", "cancelled", 1), ("held_unknown", "unknown", 1), ("held", "observation_ended", 1),
    }
    assert next(row for row in life["task_close"] if row["state"] == "unconfirmed")["count"] == 1
    route = next(row for row in report["routes"]["groups"] if row["route_id"] == "user-route")
    assert (route["task_count"], route["followups"], route["configuration_missing_rate"]) == (1, 1, 0.5)
    assert {row["model"] for row in route["models"]} == {"model-a", "unknown"}

    approval = report["approvals_and_notifications"]
    assert approval["approvals"]["answered"]["response_ms"]["p95"] == 6000
    assert approval["approvals"]["answered"]["count"] == 2
    assert approval["approvals"]["pending"]["count"] == 1 and approval["approvals"]["pending"]["missing_evidence"] == 0
    assert approval["approvals"]["count"] == approval["approvals"]["denominator"] == 4
    assert approval["approvals"]["missing_evidence"] == 1
    assert approval["subscriptions"]["pending_binding"]["count"] == 1
    assert approval["subscriptions"]["watch_loss_count"]["count"] == 3
    assert approval["subscriptions"]["watch_loss_count"]["missing_evidence"] == 1
    assert approval["deliveries"]["not_sent"]["count"] == approval["deliveries"]["delivery_unknown"]["count"] == 1
    assert report["blind_spots"]

    def check_refs(value):
        if isinstance(value, dict):
            if "evidence_refs" in value:
                assert len(value["evidence_refs"]) <= 3 and all(ref.keys() <= set(REF_FIELDS) for ref in value["evidence_refs"])
            for item in value.values():
                check_refs(item)
        elif isinstance(value, list):
            for item in value:
                check_refs(item)

    check_refs(report)
    assert before == {path.name: (path.stat().st_mtime_ns, path.read_bytes()) for path in database.parent.rglob("*") if path.is_file()}
    assert main(["review", "--state-dir", str(root), "--workspace", str(alpha), "--last-tasks", "1"]) == 0
    assert "复盘盲区" in capsys.readouterr().out


def test_review_respects_scope_and_date_limits(state):
    root, _, alpha, _ = state
    selected = review(root, workspace=alpha, last_tasks=1, last_calls=1)
    assert selected["scope"]["calls"] == selected["scope"]["tasks_with_operations"] == 1
    assert selected["routes"]["groups"][0]["provider"] == "codex"
    assert selected["performance"]["groups"][0]["tool"] == "cancel"
    all_tasks = review(root)
    directory = all_tasks["performance"]["directory_timeouts"]
    assert (directory["count"], directory["denominator"], directory["missing_evidence"]) == (1, 2, 1)
    assert [ref["invocation_id"] for ref in directory["evidence_refs"]] == ["i7"]
    released = all_tasks["lifecycle"]["released_by"]
    assert released["native_terminal"]["count"] == released["verified_process_exit"]["count"] == 1
    assert released["verified_process_exit"]["evidence_refs"][0]["operation_id"] == "op4"
    assert released["native_terminal"]["denominator"] == released["verified_process_exit"]["denominator"] == 2
    assert review(root, until=date(2026, 1, 1))["scope"]["calls"] == 0



def test_review_reads_safe_dsh_model_ids(tmp_path):
    root = tmp_path / "state"
    flash = '["deepseek-account","deepseek-flash"]'
    slash = "kimi-code/k3.1-pro-highspeed"
    slash_pair = dumps(["deepseek-account", slash])
    max_size = dumps(["a", "a" * 120])
    assert len(max_size) == 128
    invalid = (
        '["a","b"', '["a","b","c"]', '["a"]', '[]', '["a",4]', '["a",null]', '["a",["b"]]',
        '{"a":"b"}', '["a",""]', '["a","   "]', '["a"," b"]', '["a","b "]',
        '["a","../b"]', '["a","/etc/models"]', r'["a","C:\\Models\\private"]',
        r'["a","\u002fetc/models"]', r'["a","\u0073k-fixture"]', '["a","b/sk-fixture"]',
        r'["a","b\nextra"]', '["a","b;extra"]', dumps(["a", "a" * 121]),
    )
    values = (flash, json.dumps(json.loads(flash), indent=2), slash, slash_pair, max_size, *invalid)
    settings = [{"model": value, "reasoning_effort": "high"} for value in values]
    settings[3].update(reasoning_effort=flash, service_tier=flash)
    with open_state(root) as state:
        for i, config in enumerate(settings):
            name = f"dsh-{i}"
            key = AdmissionKey("dsh", "dispatch", name, fingerprint(name), 1)
            op = state.admission_store.reserve(ReserveRequest(
                key, str(tmp_path), "project", "fixture prompt", accepted_us=BASE_US,
                selection={"caller_family": "codex", "route_id": "route-dsh"},
            )).ref
            with state.leases.try_acquire("task", op.task_id, owner_id="writer") as lease, state.write() as tx:
                owner = tx.claim_owner(op.task_id, 0, lease=lease)
                native = NativeBinding("profile", name, "native-connection", owner.epoch, 1, "native-turn")
                bound = tx.bind_turn(op, native, modeb_configuration(config, op, native, BASE_US), lease=lease)
                tx.record_terminal(bound, TerminalEvidence(
                    "completed", native, {"native_state": "end_turn"}, BASE_US + 1_500_000,
                ), outcome="succeeded")

    result = review(root, sections=("routes",))["routes"]
    group, = result["groups"]
    assert group["provider"] == "dsh" and group["route_id"] == "route-dsh"
    models = {row["model"]: row for row in group["models"]}
    assert {model: row["count"] for model, row in models.items()} == {
        flash: 2, slash: 1, slash_pair: 1, max_size: 1, "unknown": len(invalid),
    }
    assert models[flash]["reasoning_effort"] == "high"
    assert models[flash]["sources"]["model"] == "effective"
    for field in ("reasoning_effort", "service_tier"):
        assert models[slash_pair][field] == models[slash_pair]["sources"][field] == "unknown"
    assert models["unknown"]["sources"]["model"] == "unknown"
    assert group["configuration_missing"] == models["unknown"]["missing_evidence"] == len(invalid)
    assert models[flash]["duration_ms"]["p50"] == models[flash]["duration_ms"]["p95"] == 1500
    assert models[flash]["outcomes"] == {"completed": 2}


def test_modeb_review_model_metrics_preserve_terminal_and_business_outcomes(tmp_path, capsys):
    root = tmp_path / "state"
    settings = {"model": "model-a", "reasoning_effort": "high"}
    cases = (
        ("completed", "succeeded", "end_turn"),
        ("stopped", "failed", "max_tokens"),
        ("completed", "failed", "end_turn"),
        ("failed", "failed", "refusal"),
        ("cancelled", "failed", "cancelled"),
        ("interrupted", "failed", "interrupted"),
        ("closed", "failed", "closed"),
        (None, None, "observation_ended"),
        (None, None, "pending"),
    )
    with open_state(root) as state:
        for i, (terminal, business, reason) in enumerate(cases, start=1):
            task_id = "task-chain" if i <= 2 else f"task-{i}"
            followup = i == 2
            name = f"op-{i}"
            key = AdmissionKey("kimi", "followup" if followup else "dispatch", name, fingerprint(name), 1)
            accepted = BASE_US + i * 10_000_000
            ended = accepted + i * 1_000_000
            op = state.admission_store.reserve(ReserveRequest(
                key, str(tmp_path), "project", "fixture prompt", task_id=task_id, accepted_us=accepted,
                selection={"caller_family": "codex", "route_id": "route"},
            )).ref
            with state.leases.try_acquire("task", task_id, owner_id="writer") as lease, state.write() as tx:
                owner = tx.claim_owner(task_id, int(followup), lease=lease)
                native = NativeBinding("profile", task_id, "native-connection", owner.epoch, owner.epoch, name)
                bound = tx.bind_turn(op, native, modeb_configuration(settings, op, native, accepted), lease=lease)
                if terminal:
                    tx.record_terminal(bound, TerminalEvidence(terminal, native, {"native_state": reason}, ended),
                                       outcome=business)
                elif reason == "observation_ended":
                    state.notification_store.publish_event(tx, bound, reason, "ended", {}, recorded_us=ended)
                else:
                    tx.begin_action(bound, "cancel", "pending-cancel", fingerprint("pending-cancel"),
                                    intent={}, lease=lease)

    assert main(["review", "--state-dir", str(root), "--section", "routes,lifecycle", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    group, = report["routes"]["groups"]
    model, = group["models"]
    assert model["count"] == 9
    assert model["followups"] == group["followups"] == 1
    assert model["cancellations"] == report["lifecycle"]["count"] == 4
    assert report["lifecycle"]["cancel_intents"]["count"] == 1
    assert model["outcomes"] == {"cancelled": 1, "closed": 1, "completed": 1, "failed": 2,
                                 "interrupted": 1, "observation_ended": 1, "stopped": 1, "unknown": 1}
    assert list(model["outcomes"]) == sorted(model["outcomes"])
    duration = model["duration_ms"]
    assert (duration["count"], duration["denominator"], duration["missing_evidence"]) == (8, 9, 1)
    assert (duration["p50"], duration["p95"]) == (4500, 8000)


def test_review_falls_back_to_safe_acp_stop_reasons(tmp_path, capsys):
    root = tmp_path / "state"
    cases = (
        ("refusal", {}), ("max_tokens", {}), ("max_turn_requests", {}),
        ("fixture-private-stop-detail", {}), ("end_turn", {}), ("max_tokens", {"state": "needs_review"}),
    )
    with open_state(root) as state, state.write() as tx:
        db = tx._db
        task = add_task(db, "task", "kimi", tmp_path)
        for i, (reason, outcome) in enumerate(cases):
            add_operation(db, task, "kimi", f"op-{i}", connected="native", terminal="native_stop",
                          stop=reason, ended=1, facts={"legacy_outcome": outcome})

    assert main(["review", "--state-dir", str(root), "--section", "routes", "--json"]) == 0
    raw = capsys.readouterr().out
    assert "fixture-private-stop-detail" not in raw
    model, = json.loads(raw)["routes"]["groups"][0]["models"]
    assert model["outcomes"] == {"failed": 1, "needs_review": 1, "stopped": 2, "unknown": 2}


@pytest.mark.parametrize("values, p50, p95", [
    ([42], 42, 42),
    ([1000.1, 1000.2], 1000.15, 1000.2),
    ([8, 2, 4], 4, 8),
    (list(range(1, 21)), 10.5, 19),
])
def test_review_percentiles_for_different_sample_sizes(values, p50, p95):
    stats = _samples([{"duration_ms": value} for value in values], "duration_ms", include_p50=True)
    assert stats["count"] == len(values)
    assert stats["p50"] == p50 and stats["p95"] == p95
    assert isinstance(stats["p50"], type(p50))


def test_review_reports_per_model_metrics_and_keeps_summary_compact(tmp_path, capsys):
    root = tmp_path / "state"
    config = {"model": {"value": "model-a", "level": "native_session_setting"},
              "reasoning_effort": {"value": "high", "level": "native_session_setting"}}
    low = config | {"reasoning_effort": config["reasoning_effort"] | {"value": "low"}}
    with open_state(root) as state, state.write() as tx:
        db = tx._db
        first = add_task(db, "t1", "kimi", tmp_path)
        second = add_task(db, "t2", "kimi", tmp_path)
        cases = (
            (first, 0, "dispatch", "native_stop", "end_turn", 0, "completed"),
            (second, 10, "dispatch", "native_rpc_error", None, 11, None),
            (first, 20, "followup", "native_stop", "canceled", 23, "failed"),
            (first, 30, "followup", "native_stop", "interrupted", 34, None),
            (second, 40, "followup", None, None, None, None),
            (second, 50, "followup", None, None, None, None),
            (first, None, "followup", "fixture-terminal-detail", None, 61, "fixture-outcome-detail"),
            (first, 80, "followup", "fixture-terminal-detail", None, 79, "pending"),
            (first, 90, "followup", None, None, None, None),
            (first, 100, "followup", None, None, None, None),
            (second, 110, "followup", None, None, None, "canceled"),
        )
        ops = []
        for i, (task, start, kind, terminal, reason, end, outcome) in enumerate(cases, 1):
            facts = {"confirmed": low if i == 11 else config, "legacy_outcome": {"state": outcome}}
            if i in (1, 5):
                facts["legacy_outcome"]["observation_end_basis"] = {"local_end": {"recorded_at": at(99 if i == 1 else 42.5)}}
            ops.append(add_operation(db, task, "kimi", f"op-{i}", seconds=start, kind=kind,
                                     connected=("conn-a" if task == first else "conn-b") if i <= 8 else None,
                                     terminal=terminal, stop=reason, ended=end, facts=facts))
        for index, seconds in ((1, 100), (5, 45), (6, 56)):
            add_event(db, ops[index - 1], "observation_ended", seconds)
        add_action(db, first, ops[8], "cancel", "cancel-one", "intent")
        add_audit(db, "cancel-two", 1, "client", "cancel", "kimi", ops[9], {}, {"received_at": at(101)})

    args = ["review", "--state-dir", str(root), "--section", "routes,lifecycle"]
    assert main([*args, "--json"]) == 0
    raw = capsys.readouterr().out
    assert "fixture-terminal-detail" not in raw and "fixture-outcome-detail" not in raw
    report = json.loads(raw)
    group, = report["routes"]["groups"]
    high, low = group["models"]
    assert (high["reasoning_effort"], high["count"], high["denominator"], high["followups"]) == ("high", 10, 11, 8)
    assert (low["reasoning_effort"], low["count"], low["denominator"], low["followups"]) == ("low", 1, 11, 1)
    assert (high["cancellations"], low["cancellations"], report["lifecycle"]["count"]) == (6, 1, 7)
    assert high["outcomes"] == {"completed": 1, "failed": 1, "cancelled": 1, "interrupted": 1,
                                "observation_ended": 2, "unknown": 4}
    assert low["outcomes"] == {"cancelled": 1}
    observed = high["duration_ms"]
    refs = observed["evidence_refs"]
    assert [ref["operation_id"] for ref in refs] == ["op-6", "op-4", "op-3"]
    assert all(ref.keys() <= set(REF_FIELDS) for ref in refs)
    assert observed == {"count": 6, "denominator": 10, "affected_tasks": 2, "affected_connections": 2,
                        "missing_evidence": 4, "evidence_refs": refs, "p50": 2750, "p95": 6000,
                        "top": [{"value": value, "ref": ref} for value, ref in zip((6000, 4000, 3000), refs)]}
    assert low["duration_ms"] == {"count": 0, "denominator": 1, "affected_tasks": 0, "affected_connections": 0,
                                  "missing_evidence": 1, "evidence_refs": [], "p50": None, "p95": None, "top": []}

    assert main(args) == 0
    output = capsys.readouterr().out
    assert "model-a / high / unknown" in output and "终态 cancelled 1, completed 1" in output
    assert "续轮 8 次  取消 6 次  P50 2750.0 ms  P95 6000.0 ms  耗时缺证 4" in output
    assert "续轮 1 次  取消 1 次  P50 —  P95 —  耗时缺证 1  终态 cancelled 1" in output

    assert main([*args, "--json", "--view", "summary"]) == 0
    compact = capsys.readouterr().out
    assert all(f'"{key}"' not in compact for key in ("models", "duration_ms", "top", "evidence_refs"))
    assert json.loads(compact)["routes"]["groups"][0]["count"] == group["count"]


def test_review_prints_dash_for_empty_percentiles(state, capsys):
    root, _, _, _ = state
    assert main(["review", "--state-dir", str(root), "--until", "2026-01-01"]) == 0
    out = capsys.readouterr().out
    assert out.count("P95 —") == 2 and "P95 None" not in out


def test_live_wal_is_read_consistently_and_incomplete_wal_is_reported(state, capsys):
    root, database, _, _ = state
    with closing(sqlite3.connect(database)) as writer:
        add_audit(writer, "committed", 99, "client", "info", None, None, {}, {"received_at": at(500)})
        writer.commit()
        writer.execute("BEGIN IMMEDIATE")
        add_audit(writer, "uncommitted", 100, "client", "info", None, None, {}, {"received_at": at(501)})
        assert review(root)["scope"]["calls"] == 17
        writer.rollback()
    wal = database.with_name(database.name + "-wal")
    wal.write_bytes(b"truncated WAL header")
    wal.chmod(0o600)
    assert main(["review", "--state-dir", str(root), "--json"]) == 1
    result = capsys.readouterr()
    assert "consistent read-only state snapshot" in result.err and not result.out
    assert not database.with_name(database.name + "-shm").exists()

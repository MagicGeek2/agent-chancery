"""Regression tests for all 5 providers' token accounting, settlement, and cash-hold fixes."""

from decimal import Decimal
from types import SimpleNamespace

from chancery.agents.api_channels import ensure_tariff_and_price_snapshots, resolve_dispatch_channel
from chancery.common import fingerprint
from chancery.policy.config import parse_policy
from chancery.state.generation import open_state
from chancery.state.modeb_store import NativeBinding, ReserveRequest, UsageUnit, WriteEvidence
from chancery.state.types import AdmissionKey
from chancery.usage.cash_reservations import (
    is_operation_monetarily_complete,
    is_terminal_missing_log_op,
    read_cash_journal,
    reconcile_all_cash_journals,
    reserve_cash_hold,
    summarize_cash_exposure,
)
from chancery.usage.pricing import Pricing


POLICY_TOML = """\
schema = 1

[permissions]
codex = { allowed = ["native/native"], default = "native/native" }
dsh = { allowed = ["auto-approve"], default = "auto-approve" }
grok = { allowed = ["full-access"], default = "full-access" }

[delegation.budget.grok]
max_cost_cny_7d = "50.00"
max_cost_cny_month = "100.00"
cost_basis = "adjusted"
timezone = "Asia/Shanghai"

[delegation.api_channels.grok]
default_tag = "primary"

[delegation.api_channels.grok.profiles.primary]
kind = "third_party"
display_name = "CIST"
pricing_mode = "cny_per_official_usd"
multiplier = "0.03"

[delegation.budget.dsh]
max_cost_cny_7d = "50.00"
max_cost_cny_month = "100.00"
cost_basis = "adjusted"
timezone = "Asia/Shanghai"

[delegation.api_channels.dsh]
default_tag = "official"

[delegation.api_channels.dsh.profiles.official]
kind = "official"
display_name = "DeepSeek Official"
pricing_mode = "official_cny_table"
"""


def _insert_op(
    tx,
    *,
    provider: str,
    op_id: str,
    task_id: str,
    turn_id: str,
    now_us: int,
    selection: dict,
    active: int = 0,
    cap_state: str = "released",
    cap_basis: str = "native_terminal",
    terminal_kind: str | None = "completed",
    business: str = "succeeded",
) -> int:
    from chancery.common import dumps

    tx._db.execute(
        "INSERT INTO task(task_id, provider, workspace, project_key, created_us, revision, owner_epoch, startup, head) "
        "VALUES(?, ?, '/tmp/ws', '/tmp/ws', ?, 1, 1, '{\"v\":1}', '{\"v\":1}')",
        (task_id, provider, now_us),
    )
    task_pk = int(tx._db.execute("SELECT last_insert_rowid()").fetchone()[0])
    tx._db.execute(
        "INSERT INTO operation(operation_id, task, provider, kind, request_key, fingerprint, fingerprint_version, "
        "accepted_us, prompt, context, is_current, active, selection, receipt, business, facts) "
        "VALUES(?, ?, ?, 'dispatch', ?, ?, 2, ?, 'p', '', 1, ?, ?, '{\"v\":1}', ?, '{\"v\":1}')",
        (op_id, task_pk, provider, f"rk-{op_id}", b"\x01" * 32, now_us, active, dumps(selection), business),
    )
    op_pk = int(tx._db.execute("SELECT last_insert_rowid()").fetchone()[0])
    tx._db.execute(
        "INSERT INTO capacity(op, started_us, state, released_us, basis, proof, caller_key, granularity) "
        "VALUES(?, ?, ?, ?, ?, ?, 'lead', 'session')",
        (
            op_pk, now_us, cap_state,
            None if cap_state == "held" else now_us,
            None if cap_state == "held" else cap_basis,
            None if cap_state == "held" else '{"v":1}',
        ),
    )
    tx._db.execute(
        "INSERT INTO turn(op, turn_id, connection_id, owner_epoch, prompt_seq, binding, config, terminal_kind, "
        "terminal_us, terminal_basis, attribution, progress, transcript) "
        "VALUES(?, ?, 'c1', 1, 1, '{\"v\":1,\"session_id\":\"sess-test\"}', '{\"v\":1}', ?, ?, ?, "
        "'{\"v\":1,\"final\":true}', '{\"v\":1}', '{\"v\":1}')",
        (
            op_pk, turn_id, terminal_kind,
            None if terminal_kind is None else now_us,
            None if terminal_kind is None else '{"v":1}',
        ),
    )
    return op_pk


def test_batch1_cash_holds_reclaim_terminal_partial_and_exhausted_scans(tmp_path):
    """Terminal partial/observed/unknown units, exhausted scans (`next_due_us IS NULL`),
    and AGY writer-exit ops must release their cash holds while preserving active,
    retrying-scan, conflict, and unpriced-settled holds."""
    root = tmp_path / "root"
    policy = parse_policy(POLICY_TOML.encode("utf-8"))
    pricing = Pricing()
    now_us = 1_798_200_000_000_000

    with open_state(root) as state:
        with state.write(notify=False) as tx:
            grok_dec = resolve_dispatch_channel(tx._db, policy, "grok", pricing=pricing)
            dsh_dec = resolve_dispatch_channel(tx._db, policy, "dsh", pricing=pricing)
            grok_sel = {"api_channel": grok_dec.to_selection_stamp(model="grok-4.6")}
            dsh_sel = {"api_channel": dsh_dec.to_selection_stamp(model="deepseek-v4-flash")}

            # 1) Grok terminal unit:partial (e.g. invalid counters) -> released immediately on _apply_usage.
            op_grok_partial = _insert_op(
                tx, provider="grok", op_id="op-grok-partial", task_id="t-gp", turn_id="turn-gp",
                now_us=now_us, selection=grok_sel, active=0,
            )
            reserve_cash_hold(
                tx, "grok", "op-grok-partial", op_pk=op_grok_partial, channel_tag="primary",
                pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.03"), cash_p90_usd=Decimal("0.005"), now_us=now_us,
            )
            ref_gp = SimpleNamespace(task_id="t-gp", operation_id="op-grok-partial", turn_id="turn-gp", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:gp", unit_key="unit:gp", kind="unit", source_kind="grok-acp", state="partial",
                revision=1, counts={"input_tokens": 100, "output_tokens": 10},
                basis={"provider": "grok", "billing_dimensions": {"invalid_counters": True}},
                ref=ref_gp, model="grok-4.6", native_us=now_us, next_due_us=None,
            ))
            assert is_terminal_missing_log_op(tx._db, op_grok_partial) is True
            assert "op-grok-partial" not in read_cash_journal(tx._db, "grok").holds

            # 2) DSH cancelled turn with observed unit + exhausted scan:partial (next_due_us=None) -> released.
            op_dsh_cancel = _insert_op(
                tx, provider="dsh", op_id="op-dsh-cancel", task_id="t-dc", turn_id="turn-dc",
                now_us=now_us, selection=dsh_sel, active=0, terminal_kind="cancelled", business="failed",
            )
            reserve_cash_hold(
                tx, "dsh", "op-dsh-cancel", op_pk=op_dsh_cancel, channel_tag="official",
                pricing_mode="official_cny_table", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.40"), cash_p90_usd=Decimal("0.06"), now_us=now_us,
            )
            ref_dc = SimpleNamespace(task_id="t-dc", operation_id="op-dsh-cancel", turn_id="turn-dc", provider="dsh")
            tx.apply_usage(UsageUnit(
                stream="dsh:dc", unit_key="unit:dc1", kind="unit", source_kind="dsh-v4", state="observed",
                revision=1, counts={"input_tokens": 1000, "output_tokens": 50, "total_tokens": 1050},
                basis={"provider": "dsh"}, ref=ref_dc, model="deepseek-v4-flash", native_us=now_us,
            ))
            # While scan is still retrying (next_due_us != None), hold MUST remain!
            tx.apply_usage(UsageUnit(
                stream="dsh:dc", unit_key="scan:turn-dc", kind="scan", source_kind="dsh-v4", state="partial",
                revision=1, counts={}, basis={"reason": "verified_native_log"},
                ref=ref_dc, native_us=None, next_due_us=now_us + 5_000_000,
            ))
            assert is_terminal_missing_log_op(tx._db, op_dsh_cancel) is False
            assert "op-dsh-cancel" in read_cash_journal(tx._db, "dsh").holds
            # Once scan retries are exhausted (next_due_us=None), hold MUST release!
            tx.apply_usage(UsageUnit(
                stream="dsh:dc", unit_key="scan:turn-dc", kind="scan", source_kind="dsh-v4", state="partial",
                revision=2, counts={}, basis={"reason": "verified_native_log"},
                ref=ref_dc, native_us=None, next_due_us=None,
            ))
            assert is_terminal_missing_log_op(tx._db, op_dsh_cancel) is True
            assert "op-dsh-cancel" not in read_cash_journal(tx._db, "dsh").holds

            # 3) Conflict row MUST retain conservative hold!
            op_dsh_conflict = _insert_op(
                tx, provider="dsh", op_id="op-dsh-conflict", task_id="t-cf", turn_id="turn-cf",
                now_us=now_us, selection=dsh_sel, active=0,
            )
            reserve_cash_hold(
                tx, "dsh", "op-dsh-conflict", op_pk=op_dsh_conflict, channel_tag="official",
                pricing_mode="official_cny_table", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.40"), cash_p90_usd=Decimal("0.06"), now_us=now_us,
            )
            ref_cf = SimpleNamespace(task_id="t-cf", operation_id="op-dsh-conflict", turn_id="turn-cf", provider="dsh")
            tx.apply_usage(UsageUnit(
                stream="dsh:cf", unit_key="scan:turn-cf", kind="scan", source_kind="dsh-v4", state="conflict",
                revision=1, counts={}, basis={"reason": "binding_mismatch"},
                ref=ref_cf, native_us=None, next_due_us=None,
            ))
            assert is_terminal_missing_log_op(tx._db, op_dsh_conflict) is False
            assert "op-dsh-conflict" in read_cash_journal(tx._db, "dsh").holds

            # 4) Legacy pre-fix leaked hold in journal gets pruned by reconcile_all_cash_journals!
            op_grok_leaked = _insert_op(
                tx, provider="grok", op_id="op-grok-leaked", task_id="t-gl", turn_id="turn-gl",
                now_us=now_us, selection=grok_sel, active=0,
            )
            ref_gl = SimpleNamespace(task_id="t-gl", operation_id="op-grok-leaked", turn_id="turn-gl", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:gl", unit_key="unit:gl", kind="unit", source_kind="grok-acp", state="partial",
                revision=1, counts={"input_tokens": 100, "output_tokens": 10},
                basis={"provider": "grok", "billing_dimensions": {"invalid_counters": True}},
                ref=ref_gl, model="grok-4.6", native_us=now_us, next_due_us=None,
            ))
            # Manually inject a pre-fix leaked hold after partial write
            reserve_cash_hold(
                tx, "grok", "op-grok-leaked", op_pk=op_grok_leaked, channel_tag="primary",
                pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.03"), cash_p90_usd=Decimal("0.005"), now_us=now_us,
            )
            assert "op-grok-leaked" in read_cash_journal(tx._db, "grok").holds
            # Read-only summarize already sees 0 effective leaked holds
            exp = summarize_cash_exposure(tx._db, "grok", currency="CNY", pricing=pricing, policy=policy)
            assert exp.live_hold_count == 0 and exp.reserved_amount == Decimal(0)
            # Reconcile physically prunes it from state_meta
            reconcile_all_cash_journals(tx, now_us=now_us + 1000)
            assert "op-grok-leaked" not in read_cash_journal(tx._db, "grok").holds

            # 5) Active op MUST keep hold even if no ledger rows yet.
            op_active = _insert_op(
                tx, provider="grok", op_id="op-grok-active", task_id="t-ga", turn_id="turn-ga",
                now_us=now_us, selection=grok_sel, active=1, cap_state="held", cap_basis="reserved",
                terminal_kind=None, business="pending",
            )
            reserve_cash_hold(
                tx, "grok", "op-grok-active", op_pk=op_active, channel_tag="primary",
                pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.03"), cash_p90_usd=Decimal("0.005"), now_us=now_us,
            )
            assert is_terminal_missing_log_op(tx._db, op_active) is False
            reconcile_all_cash_journals(tx, now_us=now_us + 2000)
            assert "op-grok-active" in read_cash_journal(tx._db, "grok").holds


def test_batch1_record_writer_exit_releases_agy_cash_hold(tmp_path):
    """AGY record_writer_exit releases any held PAYG cash hold on that orphaned op."""
    root = tmp_path / "root"
    now_us = 1_798_200_000_000_000
    with open_state(root) as state:
        key = AdmissionKey("agy", "dispatch", "k-exit", fingerprint("sha-exit"), 1)
        op = state.admission_store.reserve(ReserveRequest(key, str(tmp_path), "test", "hello")).ref
        with state.leases.try_acquire("task", op.task_id, owner_id="w1") as lease:
            with state.write() as tx:
                epoch = tx._db.execute("SELECT owner_epoch FROM task WHERE task_id=?", (op.task_id,)).fetchone()[0]
                epoch = tx.claim_owner(op.task_id, epoch, lease=lease).epoch
                native = NativeBinding(
                    str(tmp_path / "agy"), "sess-1", "conn-1", epoch, 1, "turn-1",
                    basis="session/new",
                    writer_process_identity={
                        "pid": 99999, "stdio": {"keys": ["k1"], "stdout_key": "k1"},
                    },
                )
                ref = tx.bind_turn(op, native, {}, lease=lease)
                action = tx.begin_action(ref, "prompt", "k-exit", fingerprint("sha-exit"), lease=lease, intent={})
                armed = tx.arm(action, lease=lease).action
                tx.record_write(armed, WriteEvidence("sent", 5, "test"), lease=lease)
                op_pk = int(tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (ref.operation_id,)).fetchone()[0])
                reserve_cash_hold(
                    tx, "agy", ref.operation_id, op_pk=op_pk, channel_tag="agy-payg",
                    pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("1"),
                    cash_p90_cny=Decimal("1.00"), cash_p90_usd=Decimal("0.15"), now_us=now_us,
                )
                assert ref.operation_id in read_cash_journal(tx._db, "agy").holds
                assert tx.record_writer_exit(ref, native, lease=lease) is True
                scan = tx._db.execute(
                    "SELECT kind, state, next_due_us FROM usage_ledger WHERE op=?", (op_pk,)
                ).fetchone()
                assert scan is not None and scan["kind"] == "scan" and scan["state"] == "unknown"
                assert scan["next_due_us"] is None
                assert is_terminal_missing_log_op(tx._db, op_pk) is True
                assert is_operation_monetarily_complete(tx._db, op_pk) == (True, False)
                assert ref.operation_id not in read_cash_journal(tx._db, "agy").holds
        with state.read() as db:
            from chancery.usage.evidence import iter_usage_evidence

            _, gaps = iter_usage_evidence(db, Pricing(), provider="agy")
            assert any(g.operation_id == ref.operation_id for g in gaps)


# ---------------------------------------------------------------------------
# Batch 2 tests: DSH & Kimi large logs, Kimi Git-root & notify turns,
# terminal non-completed settlement, and DSH close pre-archive usage flush.
# ---------------------------------------------------------------------------


def _jsonl(records: list[dict]) -> bytes:
    import json

    return ("\n".join(json.dumps(item, separators=(",", ":")) for item in records) + "\n").encode("utf-8")


def _bind_acp_turn(
    state,
    *,
    provider: str,
    home,
    workspace,
    session_id: str,
    prompt: str,
    task_id: str | None = None,
    prompt_seq: int = 1,
    terminal_kind: str | None = "completed",
    business: str = "succeeded",
    selection: dict | None = None,
    lease=None,
):
    from contextlib import nullcontext
    from chancery.state.modeb_projection import TurnProjection
    from chancery.state.modeb_store import TerminalEvidence
    from chancery.usage.source import sha

    name = f"turn-{prompt_seq}"
    key = AdmissionKey(provider, "followup" if task_id else "dispatch", name, fingerprint(f"{session_id}:{name}"), 1)
    operation = state.admission_store.reserve(ReserveRequest(
        key, str(workspace), "fixture", prompt, task_id=task_id, selection=selection or {},
    )).ref
    tid = operation.task_id
    lock = nullcontext(lease) if lease is not None else state.leases.try_acquire("task", tid, owner_id="fixture")
    with lock as writer:
        with state.write() as tx:
            epoch = tx._db.execute("SELECT owner_epoch FROM task WHERE task_id=?", (tid,)).fetchone()[0]
            if lease is None:
                epoch = tx.claim_owner(tid, epoch, lease=writer).epoch
            native = NativeBinding(
                str(home), session_id, "conn-1", epoch, prompt_seq, name,
                basis="session/new" if prompt_seq == 1 else "session/load",
            )
            ref = tx.bind_turn(operation, native, {}, lease=writer)
            action = tx.begin_action(
                ref, "prompt", name, fingerprint(f"{session_id}:{name}:act"), lease=writer,
                intent={"parameters": {"prompt_text_sha256": sha(prompt.encode())}},
            )
            armed = tx.arm(action, lease=writer).action
            tx.record_write(armed, WriteEvidence("sent", len(prompt), "fixture"), lease=writer)
        proj = TurnProjection(state, ref, native)
        if terminal_kind is not None:
            proj.barrier(
                terminal=TerminalEvidence(terminal_kind, native, {"native_state": terminal_kind}),
                outcome=business,
            )
        else:
            from chancery.state.modeb_usage import queue_dsh_usage

            with state.write() as tx:
                queue_dsh_usage(tx, ref, proj.usage_stream, 1_798_200_000_000_000)
    return ref, native, tid


def test_batch2_source_ref_64mib_limit_and_explicit_source_too_large(tmp_path, monkeypatch):
    """SourceRef allows up to 64 MiB for kimi-wire and dsh-v4, keeps 4 MiB for codex/jsonl,
    and `_bound_ranges` surfaces explicit `source_too_large` instead of `no_native_source`."""
    import pytest
    from chancery.state.transcript import SourceRef, SourceUnavailable, _SOURCE_BYTES, _USAGE_SOURCE_BYTES
    from chancery.usage import modeb
    from chancery.usage.collector import Collector
    from chancery.usage.source import sha
    from threading import Event

    zero_sha = "0" * 64
    five_mib = 5 * 1024 * 1024
    for enc, prov in (("kimi-wire", "kimi"), ("dsh-v4", "dsh")):
        ref = SourceRef(prov, "alias", "sessions/a/b", "sid", "c1", 1, "t1", 0, five_mib, zero_sha, enc, 1, 1)
        assert ref.byte_length == five_mib
        with pytest.raises(ValueError):
            SourceRef(prov, "alias", "sessions/a/b", "sid", "c1", 1, "t1", 0, _USAGE_SOURCE_BYTES + 1, zero_sha, enc, 1, 1)
    for enc, prov in (("codex-rollout", "codex"), ("jsonl", "codex")):
        with pytest.raises(ValueError):
            SourceRef(prov, "alias", "sessions/a/b", "sid", "c1", 1, "t1", 0, _SOURCE_BYTES + 1, zero_sha, enc, 1, 1)

    # End-to-end >4 MiB Kimi wire log settles cleanly, and >ceiling surfaces explicit `source_too_large`.
    root = tmp_path / "root"
    home = tmp_path / "kimi-home"
    ws = tmp_path / "ws"
    ws.mkdir()
    session_id = "session_large_test"
    wd = "wd_ws_" + sha(str(ws).encode())[:12]
    sess_dir = home / "sessions" / wd / session_id
    wire_path = sess_dir / "agents/main/wire.jsonl"
    wire_path.parent.mkdir(parents=True)
    (sess_dir / "state.json").write_text(f'{{"id":"{session_id}","cwd":"{ws}"}}', encoding="utf-8")

    # Pad with >4 MiB of harmless non-usage loop events inside the turn
    big_pad = "x" * (256 * 1024)
    records = [
        {"type": "metadata", "protocol_version": "1.5", "min_protocol_version": "1.5", "created_at": "2026-12-25T01:00:00+00:00"},
        {"type": "turn.prompt", "agentId": "main", "origin": {"kind": "user"}, "trigger": "normal",
         "time": "2026-12-25T01:00:01+00:00", "turnId": 0, "promptId": "p1", "input": [{"type": "text", "text": "Large log prompt."}]},
        *[{"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:02+00:00",
           "event": {"type": "content.part", "text": big_pad}} for _ in range(18)],
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 1000, "output": 200, "inputCacheRead": 500, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:03+00:00"},
        {"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:04+00:00",
         "event": {"type": "step.end", "finishReason": "end_turn",
                   "usage": {"inputOther": 1000, "output": 200, "inputCacheRead": 500, "inputCacheCreation": 0}}},
        {"type": "turn.ended", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:05+00:00", "turnId": 0},
        {"type": "prompt.completed", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:06+00:00", "promptId": "p1"},
    ]
    wire_bytes = _jsonl(records)
    assert len(wire_bytes) > _SOURCE_BYTES
    wire_path.write_bytes(wire_bytes)

    with open_state(root) as state:
        ref, native, _ = _bind_acp_turn(
            state, provider="kimi", home=home, workspace=ws, session_id=session_id, prompt="Large log prompt.",
        )
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            units = db.execute("SELECT state, parts FROM usage_ledger WHERE kind='unit'").fetchall()
            scans = db.execute("SELECT state FROM usage_ledger WHERE kind='scan'").fetchall()
        assert len(units) == 1 and units[0]["state"] == "settled"
        assert len(scans) == 1 and scans[0]["state"] == "settled"

        # Now lower _USAGE_SOURCE_BYTES below wire_bytes size -> must surface `source_too_large`, NOT `no_native_source`
        monkeypatch.setattr(modeb, "_USAGE_SOURCE_BYTES", 1024)
        with pytest.raises(SourceUnavailable) as exc_info:
            modeb._bound_ranges(ref, native, str(ws), (sha(b"Large log prompt."),), 1, ())
        assert exc_info.value.reason == "source_too_large"


def test_batch2_kimi_git_root_ancestor_lookup_and_cwd_guard(tmp_path):
    """Kimi session keyed by ancestor Git root resolves when state.json['cwd'] matches or encloses workspace,
    and rejects unrelated sibling cwd with binding_mismatch."""
    import pytest
    from chancery.state.transcript import SourceUnavailable
    from chancery.usage import modeb
    from chancery.usage.collector import Collector
    from chancery.usage.source import sha
    from threading import Event

    root = tmp_path / "root"
    home = tmp_path / "kimi-home"
    repo = tmp_path / "repo"
    sub_ws = repo / "packages" / "sub"
    sibling_ws = repo / "packages" / "other"
    sub_ws.mkdir(parents=True)
    sibling_ws.mkdir(parents=True)

    session_id = "session_subdir_test"
    wd_repo = "wd_repo_" + sha(str(repo).encode())[:12]
    sess_dir = home / "sessions" / wd_repo / session_id
    wire_path = sess_dir / "agents/main/wire.jsonl"
    wire_path.parent.mkdir(parents=True)
    wire_path.write_bytes(_jsonl([
        {"type": "metadata", "protocol_version": "1.5", "min_protocol_version": "1.5", "created_at": "2026-12-25T01:00:00+00:00"},
        {"type": "turn.prompt", "agentId": "main", "origin": {"kind": "user"}, "trigger": "normal",
         "time": "2026-12-25T01:00:01+00:00", "turnId": 0, "promptId": "p1", "input": [{"type": "text", "text": "Subdir prompt."}]},
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 500, "output": 50, "inputCacheRead": 0, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:02+00:00"},
        {"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:03+00:00",
         "event": {"type": "step.end", "finishReason": "end_turn",
                   "usage": {"inputOther": 500, "output": 50, "inputCacheRead": 0, "inputCacheCreation": 0}}},
        {"type": "turn.ended", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:04+00:00", "turnId": 0},
        {"type": "prompt.completed", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:05+00:00", "promptId": "p1"},
    ]))

    # 1) Unrelated sibling cwd MUST reject with binding_mismatch
    (sess_dir / "state.json").write_text(f'{{"id":"{session_id}","cwd":"{sibling_ws}"}}', encoding="utf-8")
    paths = modeb._paths("kimi", home, str(sub_ws), session_id)
    assert paths == [f"sessions/{wd_repo}/{session_id}/agents/main/wire.jsonl"]
    with pytest.raises(SourceUnavailable) as exc_info:
        modeb._kimi_session(home, paths[0], session_id, workspace=str(sub_ws))
    assert exc_info.value.reason == "binding_mismatch"

    # 2) Exact subdir cwd (or enclosing repo cwd) succeeds and settles cleanly
    (sess_dir / "state.json").write_text(f'{{"id":"{session_id}","cwd":"{sub_ws}"}}', encoding="utf-8")
    with open_state(root) as state:
        _bind_acp_turn(state, provider="kimi", home=home, workspace=sub_ws, session_id=session_id, prompt="Subdir prompt.")
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            units = db.execute("SELECT state FROM usage_ledger WHERE kind='unit'").fetchall()
            scans = db.execute("SELECT state FROM usage_ledger WHERE kind='scan'").fetchall()
        assert [r["state"] for r in units] == ["settled"]
        assert [r["state"] for r in scans] == ["settled"]


def test_batch2_kimi_synthetic_notify_turn_skipped_and_units_preserved(tmp_path):
    """Synthetic background-task notify turns (trigger='notify', origin.kind='task') must NOT misalign
    follow-up prompt_seq=2, must keep read_acp_range single-turn, and must preserve verified notify units."""
    from contextlib import ExitStack
    from chancery.state.modeb_projection import read_turn_transcript
    from chancery.state.transcript import SourceRef, _open_native
    from chancery.usage.collector import Collector
    from chancery.usage.modeb import read_acp_range
    from chancery.usage.source import sha
    from threading import Event

    root = tmp_path / "root"
    home = tmp_path / "kimi-home"
    ws = tmp_path / "ws"
    ws.mkdir()
    session_id = "session_notify_test"
    wd = "wd_ws_" + sha(str(ws).encode())[:12]
    sess_dir = home / "sessions" / wd / session_id
    wire_path = sess_dir / "agents/main/wire.jsonl"
    wire_path.parent.mkdir(parents=True)
    (sess_dir / "state.json").write_text(f'{{"id":"{session_id}","cwd":"{ws}"}}', encoding="utf-8")

    # Initially only Turn 0 exists when seq=1 runs and settles; THEN notify Turn 1 + Turn 2 arrive!
    turn0 = [
        {"type": "metadata", "protocol_version": "1.5", "min_protocol_version": "1.5", "created_at": "2026-12-25T01:00:00+00:00"},
        {"type": "turn.prompt", "agentId": "main", "origin": {"kind": "user"}, "trigger": "normal",
         "time": "2026-12-25T01:00:01+00:00", "turnId": 0, "promptId": "p1", "input": [{"type": "text", "text": "Prompt one."}]},
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 1000, "output": 100, "inputCacheRead": 0, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:02+00:00"},
        {"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:03+00:00",
         "event": {"type": "step.end", "finishReason": "end_turn",
                   "usage": {"inputOther": 1000, "output": 100, "inputCacheRead": 0, "inputCacheCreation": 0}}},
        {"type": "turn.ended", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:04+00:00", "turnId": 0},
        {"type": "prompt.completed", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:05+00:00", "promptId": "p1"},
    ]
    notify_and_turn2 = [
        {"type": "turn.prompt", "agentId": "main", "origin": {"kind": "task", "taskId": "bg-1"}, "trigger": "notify",
         "time": "2026-12-25T01:00:06+00:00", "turnId": 1, "promptId": "notify-1", "input": None},
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 2000, "output": 200, "inputCacheRead": 0, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:07+00:00"},
        {"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:08+00:00",
         "event": {"type": "step.end", "finishReason": "end_turn",
                   "usage": {"inputOther": 2000, "output": 200, "inputCacheRead": 0, "inputCacheCreation": 0}}},
        {"type": "turn.ended", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:09+00:00", "turnId": 1},
        {"type": "prompt.completed", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:10+00:00", "promptId": "notify-1"},
        {"type": "turn.prompt", "agentId": "main", "origin": {"kind": "user"}, "trigger": "normal",
         "time": "2026-12-25T01:00:11+00:00", "turnId": 2, "promptId": "p2", "input": [{"type": "text", "text": "Prompt two."}]},
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 3000, "output": 300, "inputCacheRead": 0, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:12+00:00"},
        {"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:13+00:00",
         "event": {"type": "step.end", "finishReason": "end_turn",
                   "usage": {"inputOther": 3000, "output": 300, "inputCacheRead": 0, "inputCacheCreation": 0}}},
        {"type": "turn.ended", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:14+00:00", "turnId": 2},
        {"type": "prompt.completed", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:15+00:00", "promptId": "p2"},
    ]
    wire_path.write_bytes(_jsonl(turn0))
    with open_state(root) as state:
        with state.leases.try_acquire("task", "placeholder", owner_id="fixture"):
            pass
        ref1, _, tid = _bind_acp_turn(
            state, provider="kimi", home=home, workspace=ws, session_id=session_id, prompt="Prompt one.", prompt_seq=1,
        )
        Collector(state, Event(), Event()).scan_once()
        # Append synthetic notify turn + seq=2 user turn AFTER seq=1 already settled
        wire_path.write_bytes(_jsonl(turn0 + notify_and_turn2))
        ref2, _, _ = _bind_acp_turn(
            state, provider="kimi", home=home, workspace=ws, session_id=session_id,
            prompt="Prompt two.", task_id=tid, prompt_seq=2,
        )
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            units = db.execute("SELECT state, parts FROM usage_ledger WHERE kind='unit' ORDER BY id").fetchall()
            scans = db.execute("SELECT state FROM usage_ledger WHERE kind='scan' ORDER BY id").fetchall()
            turn_rows = db.execute("""
                SELECT b.*, o.provider, o.operation_id, b.owner_epoch AS turn_epoch, a.sha AS answer_sha
                FROM turn b JOIN operation o ON o.id=b.op LEFT JOIN answer_blob a ON a.op=b.op ORDER BY b.prompt_seq
            """).fetchall()
        # All 3 units (Turn 0 = 1100, late notify Turn 1 = 2200, Turn 2 = 3300) settled!
        import json
        assert [r["state"] for r in units] == ["settled", "settled", "settled"]
        assert sorted(json.loads(r["parts"])["total_tokens"] for r in units) == [1100, 2200, 3300]
        assert [r["state"] for r in scans] == ["settled", "settled"]
        # Verify read_acp_range succeeds cleanly for both Turn 0 and Turn 2 (each covers strictly 1 turn!)
        for trow, prompt_text in zip(turn_rows, ("Prompt one.", "Prompt two."), strict=True):
            src = SourceRef(**read_turn_transcript(trow)["source_refs"][0])
            with ExitStack() as stack:
                fd, size = _open_native(home, src.relative_path, stack)
                entries = read_acp_range(src, home, fd, size, session_id, sha(prompt_text.encode()))
            assert entries[-1] == {"kind": "turn", "state": "ended"}


def test_batch2_terminal_non_completed_dsh_and_kimi_settle_verified_steps_and_release_cash(tmp_path):
    """Cancelled/failed terminal turns settle verified steps (`settled`), mark scan `partial` with
    `next_due_us=None`, release PAYG cash holds, keep unverified Kimi steps `observed`, and keep
    non-terminal DSH steps `observed`."""
    from chancery.usage.collector import Collector
    from chancery.usage.source import sha
    from threading import Event

    policy = parse_policy(POLICY_TOML.encode("utf-8"))
    pricing = Pricing()
    now_us = 1_798_200_000_000_000

    # --- 1) DSH cancelled terminal turn settles verified steps and releases cash hold ---
    root = tmp_path / "root"
    dsh_home = tmp_path / "dsh-home"
    ws = tmp_path / "ws"
    ws.mkdir()
    dsh_sess = "00000000-0000-4000-8000-000000000099"
    dsh_key = "-" + str(ws).replace("/", "-") + "--"
    dsh_log = dsh_home / "sessions" / dsh_key / dsh_sess / "session.v4.jsonl"
    dsh_log.parent.mkdir(parents=True)
    dsh_log.write_bytes(_jsonl([
        {"type": "session", "version": 4, "id": dsh_sess, "cwd": str(ws), "createdAt": 1798200000000},
        {"type": "turn/start", "seq": 1, "time": 1798200001000, "data": {"turn": 1}},
        {"type": "step/start", "seq": 2, "time": 1798200001500, "data": {"turn": 1, "step": 1}},
        {"type": "user/message", "seq": 3, "time": 1798200002000, "data": {
            "role": "user", "source": {"kind": "user"}, "content": [{"type": "text", "text": "Cancel DSH."}],
        }},
        {"type": "assistant/message", "seq": 4, "time": 1798200003000, "data": {
            "turn": 1, "step": 1,
            "usage": {"inputTokens": 400, "outputTokens": 50, "cacheReadTokens": 100, "cacheWriteTokens": 0, "totalTokens": 550},
            "message": {"source": {"model": "deepseek-flash"}},
        }},
        {"type": "turn/end", "seq": 5, "time": 1798200004000, "data": {"turn": 1, "reason": {"kind": "cancelled"}}},
    ]))

    with open_state(root) as state:
        with state.write(notify=False) as tx:
            dsh_dec = resolve_dispatch_channel(tx._db, policy, "dsh", pricing=pricing)
            ensure_tariff_and_price_snapshots(
                tx, "dsh", policy.api_channels["dsh"].profiles["official"], pricing, observed_us=now_us,
            )
            dsh_sel = {"api_channel": dsh_dec.to_selection_stamp(model="deepseek-v4-flash")}
        ref, _, _ = _bind_acp_turn(
            state, provider="dsh", home=dsh_home, workspace=ws, session_id=dsh_sess,
            prompt="Cancel DSH.", terminal_kind="cancelled", business="failed", selection=dsh_sel,
        )
        with state.write(notify=False) as tx:
            op_pk = int(tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (ref.operation_id,)).fetchone()[0])
            reserve_cash_hold(
                tx, "dsh", ref.operation_id, op_pk=op_pk, channel_tag="official",
                pricing_mode="official_cny_table", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.40"), cash_p90_usd=Decimal("0.06"), now_us=now_us,
            )
            assert ref.operation_id in read_cash_journal(tx._db, "dsh").holds
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            [unit] = db.execute("SELECT state FROM usage_ledger WHERE kind='unit'").fetchall()
            [scan] = db.execute("SELECT state, next_due_us FROM usage_ledger WHERE kind='scan'").fetchall()
            holds = read_cash_journal(db, "dsh").holds
        assert unit["state"] == "settled"
        assert scan["state"] == "partial" and scan["next_due_us"] is None
        assert ref.operation_id not in holds

    # --- 2) Non-terminal DSH turn MUST stay `observed` (not prematurely settled!) ---
    root_open = tmp_path / "root-open"
    dsh_sess_open = "00000000-0000-4000-8000-000000000098"
    dsh_log_open = dsh_home / "sessions" / dsh_key / dsh_sess_open / "session.v4.jsonl"
    dsh_log_open.parent.mkdir(parents=True)
    dsh_log_open.write_bytes(_jsonl([
        {"type": "session", "version": 4, "id": dsh_sess_open, "cwd": str(ws), "createdAt": 1798200000000},
        {"type": "turn/start", "seq": 1, "time": 1798200001000, "data": {"turn": 1}},
        {"type": "user/message", "seq": 2, "time": 1798200002000, "data": {
            "role": "user", "source": {"kind": "user"}, "content": [{"type": "text", "text": "Open DSH."}],
        }},
        {"type": "assistant/message", "seq": 3, "time": 1798200003000, "data": {
            "turn": 1, "step": 1,
            "usage": {"inputTokens": 400, "outputTokens": 50, "cacheReadTokens": 100, "cacheWriteTokens": 0, "totalTokens": 550},
            "message": {"source": {"model": "deepseek-flash"}},
        }},
    ]))
    with open_state(root_open) as state:
        _bind_acp_turn(
            state, provider="dsh", home=dsh_home, workspace=ws, session_id=dsh_sess_open,
            prompt="Open DSH.", terminal_kind=None, business="pending",
        )
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            [unit] = db.execute("SELECT state FROM usage_ledger WHERE kind='unit'").fetchall()
            [scan] = db.execute("SELECT state, next_due_us FROM usage_ledger WHERE kind='scan'").fetchall()
        assert unit["state"] == "observed"
        assert scan["state"] == "partial" and scan["next_due_us"] is not None

    # --- 3) Kimi cancelled turn settles paired (usage.record + step.end) step, leaves unpaired step observed ---
    root_kimi = tmp_path / "root-kimi"
    kimi_home = tmp_path / "kimi-home"
    kimi_sess = "session_kimi_cancel"
    wd = "wd_ws_" + sha(str(ws).encode())[:12]
    sess_dir = kimi_home / "sessions" / wd / kimi_sess
    wire = sess_dir / "agents/main/wire.jsonl"
    wire.parent.mkdir(parents=True)
    (sess_dir / "state.json").write_text(f'{{"id":"{kimi_sess}","cwd":"{ws}"}}', encoding="utf-8")
    wire.write_bytes(_jsonl([
        {"type": "metadata", "protocol_version": "1.5", "min_protocol_version": "1.5", "created_at": "2026-12-25T01:00:00+00:00"},
        {"type": "turn.prompt", "agentId": "main", "origin": {"kind": "user"}, "trigger": "normal",
         "time": "2026-12-25T01:00:01+00:00", "turnId": 0, "promptId": "p1", "input": [{"type": "text", "text": "Cancel Kimi."}]},
        # Step 1: paired usage.record + step.end -> MUST promote to settled
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 1000, "output": 100, "inputCacheRead": 0, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:02+00:00"},
        {"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:03+00:00",
         "event": {"type": "step.end", "finishReason": "tool_use",
                   "usage": {"inputOther": 1000, "output": 100, "inputCacheRead": 0, "inputCacheCreation": 0}}},
        # Step 2: usage.record WITHOUT matching step.end -> MUST stay observed
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 500, "output": 20, "inputCacheRead": 0, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:04+00:00"},
        {"type": "turn.ended", "agentId": "main", "reason": "cancelled", "time": "2026-12-25T01:00:05+00:00", "turnId": 0},
    ]))
    with open_state(root_kimi) as state:
        _bind_acp_turn(
            state, provider="kimi", home=kimi_home, workspace=ws, session_id=kimi_sess,
            prompt="Cancel Kimi.", terminal_kind="cancelled", business="failed",
        )
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            units = db.execute("SELECT state, parts FROM usage_ledger WHERE kind='unit' ORDER BY id").fetchall()
            [scan] = db.execute("SELECT state, next_due_us FROM usage_ledger WHERE kind='scan'").fetchall()
        import json
        by_total = {json.loads(r["parts"])["total_tokens"]: r["state"] for r in units}
        assert by_total == {1100: "settled", 520: "partial"}
        assert scan["state"] == "partial" and scan["next_due_us"] is None


def test_batch2_dsh_close_flushes_usage_before_closing_acp(tmp_path):
    """`_flush_dsh_usage_before_close` collects pending DSH usage synchronously before `session/close`."""
    from chancery.tasks.modeb_controller import ModeBController

    root = tmp_path / "root"
    dsh_home = tmp_path / "dsh-home"
    ws = tmp_path / "ws"
    ws.mkdir()
    dsh_sess = "00000000-0000-4000-8000-000000000077"
    dsh_key = "-" + str(ws).replace("/", "-") + "--"
    dsh_log = dsh_home / "sessions" / dsh_key / dsh_sess / "session.v4.jsonl"
    dsh_log.parent.mkdir(parents=True)
    dsh_log.write_bytes(_jsonl([
        {"type": "session", "version": 4, "id": dsh_sess, "cwd": str(ws), "createdAt": 1798200000000},
        {"type": "turn/start", "seq": 1, "time": 1798200001000, "data": {"turn": 1}},
        {"type": "user/message", "seq": 2, "time": 1798200002000, "data": {
            "role": "user", "source": {"kind": "user"}, "content": [{"type": "text", "text": "Flush before close."}],
        }},
        {"type": "assistant/message", "seq": 3, "time": 1798200003000, "data": {
            "turn": 1, "step": 1,
            "usage": {"inputTokens": 300, "outputTokens": 40, "cacheReadTokens": 0, "cacheWriteTokens": 0, "totalTokens": 340},
            "message": {"source": {"model": "deepseek-flash"}},
        }},
        {"type": "turn/end", "seq": 4, "time": 1798200004000, "data": {"turn": 1, "reason": {"kind": "completed"}}},
    ]))

    with open_state(root) as state:
        ref, _, tid = _bind_acp_turn(
            state, provider="dsh", home=dsh_home, workspace=ws, session_id=dsh_sess, prompt="Flush before close.",
        )
        ctrl = ModeBController.__new__(ModeBController)
        ctrl.state = state
        ctrl.task_id = tid
        ctrl.provider = "dsh"
        ctrl._flush_dsh_usage_before_close()
        with state.read() as db:
            [unit] = db.execute("SELECT state FROM usage_ledger WHERE kind='unit'").fetchall()
            [scan] = db.execute("SELECT state FROM usage_ledger WHERE kind='scan'").fetchall()
        assert unit["state"] == "settled" and scan["state"] == "settled"


# ---------------------------------------------------------------------------
# Batch 3 tests: Codex multi-call follow-up turns, per-request price brackets,
# and AGY/global `native_us IS NULL` window-bleed isolation.
# ---------------------------------------------------------------------------


def _codex_event(total_in, total_out, last_in, last_out, *, total_cached=0, last_cached=0):
    return {
        "total": {
            "inputTokens": total_in, "outputTokens": total_out,
            "cachedInputTokens": total_cached, "cacheWriteInputTokens": 0,
            "reasoningOutputTokens": 0, "totalTokens": total_in + total_out,
        },
        "last": {
            "inputTokens": last_in, "outputTokens": last_out,
            "cachedInputTokens": last_cached, "cacheWriteInputTokens": 0,
            "reasoningOutputTokens": 0, "totalTokens": last_in + last_out,
        },
    }


def _make_codex_ctrl(state, task_id):
    from chancery.tasks.modeb_controller import ModeBController

    ctrl = ModeBController.__new__(ModeBController)
    ctrl.state = state
    ctrl.task_id = task_id
    ctrl.provider = "codex"
    ctrl._terminal = set()
    ctrl._codex_pending_answer = None
    ctrl._codex_unmetered = set()
    ctrl._codex_usage_head = None
    ctrl._codex_usage_stats = None
    ctrl._codex_usage_invalid = None
    ctrl._local_fault = None
    return ctrl


def _bind_codex_turn(state, *, task_id, session_id, prompt_seq, model="gpt-6.2-sol", lease=None):
    from contextlib import nullcontext
    from chancery.state.modeb_projection import TurnProjection

    name = f"codex-turn-{session_id[-4:]}-{prompt_seq}"
    key = AdmissionKey("codex", "followup" if task_id else "dispatch", name, fingerprint(f"{session_id}:{name}"), 1)
    op = state.admission_store.reserve(ReserveRequest(key, "/tmp/ws", "test", f"prompt {prompt_seq}", task_id=task_id)).ref
    tid = op.task_id
    lock = nullcontext(lease) if lease is not None else state.leases.try_acquire("task", tid, owner_id="fixture")
    with lock as writer:
        with state.write() as tx:
            epoch = tx._db.execute("SELECT owner_epoch FROM task WHERE task_id=?", (tid,)).fetchone()[0]
            if lease is None:
                epoch = tx.claim_owner(tid, epoch, lease=writer).epoch
            native = NativeBinding("/tmp/codex-home", session_id, "conn-1", epoch, prompt_seq, f"native-{prompt_seq}",
                                   basis="codex_start_binding")
            ref = tx.bind_turn(op, native, {"effective": {"model": {"value": model, "level": "server_reported"}}}, lease=writer)
    proj = TurnProjection(state, ref, native)
    proj.model = model
    return proj, tid


def test_batch3_codex_multicall_followup_and_per_request_price_brackets(tmp_path):
    """Codex multi-call turns on prompt_seq=1 and prompt_seq>1 (both before-barrier in-memory and
    post-barrier DB) settle without false `usage_cross_turn_delta_unattributed` or
    `ambiguous_request_price_bracket`, price standard multi-call at $2/1M, long-context at $4/1M,
    and still fail closed on mixed brackets, skipped steps, or unproven turn boundaries."""
    from chancery.usage.evidence import iter_usage_evidence

    root = tmp_path / "root"
    pricing = Pricing()
    now_us = 1_798_200_000_000_000

    with open_state(root) as state:
        # Turn 1 (prompt_seq=1): 2 steps of 180k input each -> cumulative 360k > 272k, all steps <= 272k (standard)
        proj1, tid = _bind_codex_turn(state, task_id=None, session_id="00000000-0000-7000-8000-000000000001", prompt_seq=1)
        ctrl = _make_codex_ctrl(state, tid)
        ctrl._codex_usage(proj1, 1, _codex_event(180_000, 1_000, 180_000, 1_000), {"observed_us": now_us})
        ctrl._codex_usage(proj1, 2, _codex_event(360_000, 2_000, 180_000, 1_000), {"observed_us": now_us + 10})
        # Duplicate replay stays idempotent
        ctrl._codex_usage(proj1, 3, _codex_event(360_000, 2_000, 180_000, 1_000), {"observed_us": now_us + 20})
        ctrl._finish_codex_usage(proj1, 4, "turn/completed")
        from chancery.state.modeb_store import TerminalEvidence

        proj1.barrier(terminal=TerminalEvidence("completed", proj1.native, {"native_state": "completed"}), outcome="succeeded")

        # Turn 2 (prompt_seq=2): 3 steps of 150k input each:
        #   Update 1 (in-memory) + Update 2 (BEFORE barrier, in-memory!) -> barrier() ->
        #   clear _codex_usage_head (simulate post-barrier DB lookup) -> Update 3 -> finish!
        proj2, _ = _bind_codex_turn(state, task_id=tid, session_id="00000000-0000-7000-8000-000000000001", prompt_seq=2)
        ctrl._codex_usage(proj2, 10, _codex_event(510_000, 3_000, 150_000, 1_000), {"observed_us": now_us + 100})
        ctrl._codex_usage(proj2, 11, _codex_event(660_000, 4_000, 150_000, 1_000), {"observed_us": now_us + 110})
        proj2.barrier()
        # Keep stats intact but clear _codex_usage_head to exercise DB `same_turn_proven` branch too
        saved_stats = ctrl._codex_usage_stats
        ctrl._codex_usage_head = None
        ctrl._codex_usage_stats = saved_stats
        ctrl._codex_usage(proj2, 12, _codex_event(810_000, 5_000, 150_000, 1_000), {"observed_us": now_us + 120})
        ctrl._finish_codex_usage(proj2, 13, "turn/completed")
        proj2.barrier(terminal=TerminalEvidence("completed", proj2.native, {"native_state": "completed"}), outcome="succeeded")

        # Turn 3 (prompt_seq=3): unproven boundary (total - last != 810k) -> MUST fail closed!
        proj3, _ = _bind_codex_turn(state, task_id=tid, session_id="00000000-0000-7000-8000-000000000001", prompt_seq=3)
        ctrl._codex_usage(proj3, 20, _codex_event(999_000, 6_000, 50_000, 500), {"observed_us": now_us + 200})
        proj3.barrier()

        # Separate thread for long-context (all steps > 272k)
        proj_lc, tid_lc = _bind_codex_turn(state, task_id=None, session_id="00000000-0000-7000-8000-000000000002", prompt_seq=1)
        ctrl_lc = _make_codex_ctrl(state, tid_lc)
        ctrl_lc._codex_usage(proj_lc, 1, _codex_event(300_000, 1_000, 300_000, 1_000), {"observed_us": now_us + 300})
        ctrl_lc._codex_usage(proj_lc, 2, _codex_event(610_000, 2_000, 310_000, 1_000), {"observed_us": now_us + 310})
        ctrl_lc._finish_codex_usage(proj_lc, 3, "turn/completed")
        proj_lc.barrier()

        # Separate thread for mixed bracket (200k then 300k) -> MUST emit ambiguous_request_price_bracket
        proj_mix, tid_mix = _bind_codex_turn(state, task_id=None, session_id="00000000-0000-7000-8000-000000000003", prompt_seq=1)
        ctrl_mix = _make_codex_ctrl(state, tid_mix)
        ctrl_mix._codex_usage(proj_mix, 1, _codex_event(200_000, 1_000, 200_000, 1_000), {"observed_us": now_us + 400})
        ctrl_mix._codex_usage(proj_mix, 2, _codex_event(500_000, 2_000, 300_000, 1_000), {"observed_us": now_us + 410})
        ctrl_mix._finish_codex_usage(proj_mix, 3, "turn/completed")
        proj_mix.barrier()

        # Separate thread for skipped intermediate step (step_delta != last) -> MUST fail closed
        proj_skip, tid_skip = _bind_codex_turn(state, task_id=None, session_id="00000000-0000-7000-8000-000000000004", prompt_seq=1)
        ctrl_skip = _make_codex_ctrl(state, tid_skip)
        ctrl_skip._codex_usage(proj_skip, 1, _codex_event(100_000, 1_000, 100_000, 1_000), {"observed_us": now_us + 500})
        ctrl_skip._codex_usage(proj_skip, 2, _codex_event(400_000, 3_000, 150_000, 1_000), {"observed_us": now_us + 510})
        ctrl_skip._finish_codex_usage(proj_skip, 3, "turn/completed")
        proj_skip.barrier()

        with state.read() as db:
            units, gaps = iter_usage_evidence(db, pricing, provider="codex")
        by_op = {u.operation_id: u for u in units}
        # Turn 1: 360k standard input @ standard rate -> NOT long_context, priced!
        u1 = by_op[proj1.ref.operation_id]
        assert u1.state == "settled" and u1.input_tokens == 360_000 and u1.long_context is False
        assert "ambiguous_request_price_bracket" not in u1.unknown_limits
        assert u1.official_cost_usd is not None and u1.official_cost_usd > 0
        # Turn 2: 450k standard input (3 x 150k), NO cross-turn failure, NOT long_context, priced!
        u2 = by_op[proj2.ref.operation_id]
        assert u2.state == "settled" and u2.input_tokens == 450_000 and u2.long_context is False
        assert "ambiguous_request_price_bracket" not in u2.unknown_limits
        assert u2.official_cost_usd is not None and u2.official_cost_usd > u1.official_cost_usd
        # Turn 3: unproven boundary -> scan gap with `usage_cross_turn_delta_unattributed`
        assert proj3.ref.operation_id not in by_op
        g3 = [g for g in gaps if g.operation_id == proj3.ref.operation_id]
        assert len(g3) == 1 and "usage_cross_turn_delta_unattributed" in g3[0].reasons
        # Long-context turn: all steps > 272k -> long_context=True, priced at 2x rate!
        u_lc = by_op[proj_lc.ref.operation_id]
        assert u_lc.state == "settled" and u_lc.long_context is True and u_lc.official_cost_usd is not None
        assert "ambiguous_request_price_bracket" not in u_lc.unknown_limits
        # Verify long-context unit rate per input token is strictly higher (~2x) than standard rate
        assert (u_lc.official_cost_usd / Decimal(u_lc.input_tokens)) > (u1.official_cost_usd / Decimal(u1.input_tokens)) * Decimal("1.5")
        # Mixed bracket and skipped step -> MUST fail closed with `ambiguous_request_price_bracket`
        for fail_op in (proj_mix.ref.operation_id, proj_skip.ref.operation_id):
            u_fail = by_op[fail_op]
            assert u_fail.official_cost_usd is None
            assert "ambiguous_request_price_bracket" in u_fail.unknown_limits


def test_batch3_null_native_us_bound_units_do_not_bleed_across_windows(tmp_path):
    """Bound units and scans with `native_us IS NULL` must be bounded by `COALESCE(terminal_us, accepted_us)`
    so old turns never bleed into 24h/7d windows while still reporting `missing_usage_time` inside their true window."""
    from chancery.usage.evidence import iter_usage_evidence
    from chancery.usage.modeb import provider_cost_rows

    root = tmp_path / "root"
    pricing = Pricing()
    day_us = 86_400 * 1_000_000
    now_us = 1_798_200_000_000_000
    ten_days_ago = now_us - 10 * day_us
    two_hours_ago = now_us - 2 * 3_600 * 1_000_000

    with open_state(root) as state:
        with state.write(notify=False) as tx:
            # 1) Old (10 days ago) AGY unit with native_us=None
            _insert_op(
                tx, provider="agy", op_id="op-agy-old-null", task_id="t-agy-old", turn_id="turn-agy-old",
                now_us=ten_days_ago, selection={}, active=0,
            )
            ref_old = SimpleNamespace(task_id="t-agy-old", operation_id="op-agy-old-null", turn_id="turn-agy-old", provider="agy")
            tx.apply_usage(UsageUnit(
                stream="agy:old", unit_key="unit:old", kind="unit", source_kind="acp_prompt_usage", state="settled",
                revision=1, counts={"input_tokens": 5000, "output_tokens": 500, "total_tokens": 5500},
                basis={"provider": "agy", "source_status": "native_observed"},
                ref=ref_old, model="gemini-3.1-pro", native_us=None,
            ))
            # 2) Old (10 days ago) AGY scan gap with native_us=None
            _insert_op(
                tx, provider="agy", op_id="op-agy-old-scan", task_id="t-agy-scan", turn_id="turn-agy-scan",
                now_us=ten_days_ago, selection={}, active=0,
            )
            ref_scan = SimpleNamespace(task_id="t-agy-scan", operation_id="op-agy-old-scan", turn_id="turn-agy-scan", provider="agy")
            tx.apply_usage(UsageUnit(
                stream="agy:scan", unit_key="scan:old", kind="scan", source_kind="acp_prompt_usage", state="unknown",
                revision=1, counts={}, basis={"reason": "no_native_source"},
                ref=ref_scan, native_us=None,
            ))
            # 3) Recent (2h ago) AGY unit with valid native_us
            _insert_op(
                tx, provider="agy", op_id="op-agy-recent", task_id="t-agy-rec", turn_id="turn-agy-rec",
                now_us=two_hours_ago, selection={}, active=0,
            )
            ref_rec = SimpleNamespace(task_id="t-agy-rec", operation_id="op-agy-recent", turn_id="turn-agy-rec", provider="agy")
            tx.apply_usage(UsageUnit(
                stream="agy:rec", unit_key="unit:rec", kind="unit", source_kind="acp_prompt_usage", state="settled",
                revision=1, counts={"input_tokens": 4000, "output_tokens": 400, "total_tokens": 4400},
                basis={"provider": "agy", "source_status": "native_observed"},
                ref=ref_rec, model="gemini-3.1-pro", native_us=two_hours_ago,
            ))

        with state.read() as db:
            from chancery.usage.modeb import ledger_entries
            from chancery.usage.normalization import timestamp

            # 24h & 7d windows MUST exclude the 10-day-old null-timestamp unit and scan gap!
            for span_days in (1, 7):
                since = now_us - span_days * day_us
                rows_cost = list(provider_cost_rows(db, "agy", pricing, since, now_us, detailed=True))
                units_ev, gaps_ev = iter_usage_evidence(db, pricing, provider="agy", since_us=since, until_us=now_us)
                recs, pending_scans, _, _ = ledger_entries(
                    db, {"provider": "agy", "since": timestamp(since), "until": timestamp(now_us)}, pricing,
                )
                assert len(rows_cost) == 1 and rows_cost[0][0] == two_hours_ago
                assert [u.operation_id for u in units_ev] == ["op-agy-recent"]
                assert gaps_ev == []
                assert [r["operation_id"] for r in recs] == ["op-agy-recent"]
                assert pending_scans == []

            # 25d window MUST include the 10-day-old unit (still reporting missing_usage_time, stamp=None, point window)
            since_25d = now_us - 25 * day_us
            rows_25d = list(provider_cost_rows(db, "agy", pricing, since_25d, now_us, detailed=True))
            units_25d, gaps_25d = iter_usage_evidence(db, pricing, provider="agy", since_us=since_25d, until_us=now_us)
            recs_25d, pending_25d, _, _ = ledger_entries(
                db, {"provider": "agy", "since": timestamp(since_25d), "until": timestamp(now_us)}, pricing,
            )
            null_rows = [r for r in rows_25d if r[0] is None]
            assert len(null_rows) == 1 and len(null_rows[0][2]) == 1
            assert "missing_usage_time" in null_rows[0][1]["unknown_limits"]
            assert {u.operation_id for u in units_25d} == {"op-agy-old-null", "op-agy-recent"}
            assert {r["operation_id"] for r in recs_25d} == {"op-agy-old-null", "op-agy-recent"}
            assert [s["operation_id"] for s in pending_25d] == ["op-agy-old-scan"]
            old_ev = next(u for u in units_25d if u.operation_id == "op-agy-old-null")
            assert old_ev.occurred_us is None and len(old_ev.scope_windows) == 1
            assert "missing_usage_time" in old_ev.unknown_limits
            assert [g.operation_id for g in gaps_25d] == ["op-agy-old-scan"]


# ---------------------------------------------------------------------------
# Dual-review hardening tests
# ---------------------------------------------------------------------------


def test_dual_review_cash_hold_guards_pending_zero_ledger_and_unpriced_settled(tmp_path):
    """`scan:pending(next_due_us=None)`, zero-ledger ops, and unpriced `unit:settled` + `scan:partial`
    MUST all retain their cash holds rather than being classified as terminal missing-log ops."""
    root = tmp_path / "root"
    policy = parse_policy(POLICY_TOML.encode("utf-8"))
    pricing = Pricing()
    now_us = 1_798_200_000_000_000

    with open_state(root) as state:
        with state.write(notify=False) as tx:
            dsh_dec = resolve_dispatch_channel(tx._db, policy, "dsh", pricing=pricing)
            dsh_sel = {"api_channel": dsh_dec.to_selection_stamp(model="deepseek-v4-flash")}

            # 1) scan:pending with next_due_us=None -> MUST retain hold!
            op_pend = _insert_op(
                tx, provider="dsh", op_id="op-scan-pend-none", task_id="t-spn", turn_id="turn-spn",
                now_us=now_us, selection=dsh_sel, active=0,
            )
            reserve_cash_hold(
                tx, "dsh", "op-scan-pend-none", op_pk=op_pend, channel_tag="official",
                pricing_mode="official_cny_table", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.40"), cash_p90_usd=Decimal("0.06"), now_us=now_us,
            )
            ref_spn = SimpleNamespace(task_id="t-spn", operation_id="op-scan-pend-none", turn_id="turn-spn", provider="dsh")
            tx.apply_usage(UsageUnit(
                stream="dsh:spn", unit_key="scan:turn-spn", kind="scan", source_kind="provider", state="pending",
                revision=1, counts={}, basis={"reason": "native_usage_pending"},
                ref=ref_spn, native_us=None, next_due_us=None,
            ))
            assert is_terminal_missing_log_op(tx._db, op_pend) is False
            assert "op-scan-pend-none" in read_cash_journal(tx._db, "dsh").holds

            # 2) Zero ledger rows (even with writer-exit shape) -> MUST retain hold!
            op_zero = _insert_op(
                tx, provider="dsh", op_id="op-zero-ledger", task_id="t-zl", turn_id="turn-zl",
                now_us=now_us, selection=dsh_sel, active=0, terminal_kind=None, business="unknown",
            )
            assert is_terminal_missing_log_op(tx._db, op_zero) is False

            # 3) Channel-stamped op with unpriced unit:settled + exhausted scan:partial -> MUST retain hold!
            op_unpriced = _insert_op(
                tx, provider="dsh", op_id="op-unpriced-settled", task_id="t-us", turn_id="turn-us",
                now_us=now_us, selection=dsh_sel, active=0, terminal_kind="cancelled", business="failed",
            )
            reserve_cash_hold(
                tx, "dsh", "op-unpriced-settled", op_pk=op_unpriced, channel_tag="official",
                pricing_mode="official_cny_table", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.40"), cash_p90_usd=Decimal("0.06"), now_us=now_us,
            )
            ref_us = SimpleNamespace(task_id="t-us", operation_id="op-unpriced-settled", turn_id="turn-us", provider="dsh")
            # Unknown model prevents frozen pricing snapshot on settled unit
            tx.apply_usage(UsageUnit(
                stream="dsh:us", unit_key="unit:us1", kind="unit", source_kind="dsh-v4", state="settled",
                revision=1, counts={"input_tokens": 500, "output_tokens": 50, "total_tokens": 550},
                basis={"provider": "dsh"}, ref=ref_us, model="unknown-unpriced-model", native_us=now_us,
            ))
            tx.apply_usage(UsageUnit(
                stream="dsh:us", unit_key="scan:turn-us", kind="scan", source_kind="dsh-v4", state="partial",
                revision=1, counts={}, basis={"reason": "verified_native_log"},
                ref=ref_us, native_us=None, next_due_us=None,
            ))
            assert is_terminal_missing_log_op(tx._db, op_unpriced) is False
            assert "op-unpriced-settled" in read_cash_journal(tx._db, "dsh").holds


def test_dual_review_kimi_ancestor_requires_cwd_and_completed_turn_retries(tmp_path):
    """Kimi ancestor match without valid absolute `state.json["cwd"]` fails closed with `binding_mismatch`;
    a completed Kimi turn whose `turn.ended(reason="completed")` arrived before `prompt.completed` keeps retrying."""
    from threading import Event
    import pytest
    from chancery.usage import modeb
    from chancery.usage.collector import Collector
    from chancery.usage.source import sha

    home = tmp_path / "kimi-home"
    repo_root = tmp_path / "repo"
    sub_ws = repo_root / "pkg"
    sub_ws.mkdir(parents=True)
    session_id = "session_ancestor_nocwd"
    wd_root = "wd_repo_" + sha(str(repo_root).encode())[:12]
    sess_dir = home / "sessions" / wd_root / session_id
    wire = sess_dir / "agents/main/wire.jsonl"
    wire.parent.mkdir(parents=True)
    wire.write_bytes(_jsonl([
        {"type": "metadata", "protocol_version": "1.5", "min_protocol_version": "1.5", "created_at": "2026-12-25T01:00:00+00:00"},
    ]))
    paths = modeb._paths("kimi", home, str(sub_ws), session_id)
    assert len(paths) == 1

    # Missing cwd or relative cwd MUST fail closed when require_cwd=True
    for bad_state in (f'{{"id":"{session_id}"}}', f'{{"id":"{session_id}","cwd":""}}', f'{{"id":"{session_id}","cwd":"."}}'):
        (sess_dir / "state.json").write_text(bad_state, encoding="utf-8")
        with pytest.raises(modeb.SourceUnavailable, match="binding_mismatch"):
            modeb._kimi_session(home, paths[0], session_id, workspace=str(sub_ws), require_cwd=True)

    # Kimi completed turn with turn.ended(reason="completed") before prompt.completed MUST keep retrying
    root = tmp_path / "root-retry"
    ws = tmp_path / "ws-retry"
    ws.mkdir()
    sess_retry = "session_kimi_flush_race"
    wd_exact = "wd_ws_" + sha(str(ws).encode())[:12]
    retry_dir = home / "sessions" / wd_exact / sess_retry
    retry_wire = retry_dir / "agents/main/wire.jsonl"
    retry_wire.parent.mkdir(parents=True)
    (retry_dir / "state.json").write_text(f'{{"id":"{sess_retry}","cwd":"{ws}"}}', encoding="utf-8")
    initial_lines = [
        {"type": "metadata", "protocol_version": "1.5", "min_protocol_version": "1.5", "created_at": "2026-12-25T01:00:00+00:00"},
        {"type": "turn.prompt", "agentId": "main", "origin": {"kind": "user"}, "trigger": "normal",
         "time": "2026-12-25T01:00:01+00:00", "turnId": 0, "promptId": "p1", "input": [{"type": "text", "text": "Wait flush."}]},
        {"type": "usage.record", "agentId": "main", "model": "kimi-code/k3.1-pro-highspeed",
         "usage": {"inputOther": 1000, "output": 100, "inputCacheRead": 0, "inputCacheCreation": 0},
         "usageScope": "turn", "time": "2026-12-25T01:00:02+00:00"},
        {"type": "context.append_loop_event", "agentId": "main", "time": "2026-12-25T01:00:03+00:00",
         "event": {"type": "step.end", "finishReason": "stop",
                   "usage": {"inputOther": 1000, "output": 100, "inputCacheRead": 0, "inputCacheCreation": 0}}},
        {"type": "turn.ended", "agentId": "main", "reason": "completed", "time": "2026-12-25T01:00:04+00:00", "turnId": 0},
    ]
    retry_wire.write_bytes(_jsonl(initial_lines))
    with open_state(root) as state:
        _bind_acp_turn(
            state, provider="kimi", home=home, workspace=ws, session_id=sess_retry,
            prompt="Wait flush.", terminal_kind="completed", business="succeeded",
        )
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            [scan1] = db.execute("SELECT state, next_due_us FROM usage_ledger WHERE kind='scan'").fetchall()
        assert scan1["state"] == "partial" and scan1["next_due_us"] is not None

        # Now prompt.completed flushes -> next scan settles completely!
        retry_wire.write_bytes(_jsonl([
            *initial_lines,
            {"type": "prompt.completed", "agentId": "main", "reason": "completed",
             "time": "2026-12-25T01:00:05+00:00", "promptId": "p1"},
        ]))
        with state.write(notify=False) as tx:
            tx._db.execute("UPDATE usage_ledger SET next_due_us = 1 WHERE kind='scan'")
        Collector(state, Event(), Event()).scan_once()
        with state.read() as db:
            [unit] = db.execute("SELECT state FROM usage_ledger WHERE kind='unit'").fetchall()
            [scan2] = db.execute("SELECT state, next_due_us FROM usage_ledger WHERE kind='scan'").fetchall()
        assert unit["state"] == "settled" and scan2["state"] == "settled" and scan2["next_due_us"] is None


def test_dual_review_dsh_flush_skips_exhausted_partial_and_waits_for_lease(tmp_path):
    """`_flush_dsh_usage_before_close` skips exhausted `partial` scans (`next_due_us IS NULL`)
    and waits briefly when the usage stream lease is briefly held by `Collector`."""
    from threading import Thread
    import time
    from chancery.state.modeb_usage import usage_stream
    from chancery.tasks.modeb_controller import ModeBController

    root = tmp_path / "root"
    dsh_home = tmp_path / "dsh-home"
    ws = tmp_path / "ws"
    ws.mkdir()
    dsh_sess = "00000000-0000-4000-8000-000000000078"
    dsh_key = "-" + str(ws).replace("/", "-") + "--"
    dsh_log = dsh_home / "sessions" / dsh_key / dsh_sess / "session.v4.jsonl"
    dsh_log.parent.mkdir(parents=True)
    dsh_log.write_bytes(_jsonl([
        {"type": "session", "version": 4, "id": dsh_sess, "cwd": str(ws), "createdAt": 1798200000000},
        {"type": "turn/start", "seq": 1, "time": 1798200001000, "data": {"turn": 1}},
        {"type": "user/message", "seq": 2, "time": 1798200002000, "data": {
            "role": "user", "source": {"kind": "user"}, "content": [{"type": "text", "text": "Flush contended."}],
        }},
        {"type": "assistant/message", "seq": 3, "time": 1798200003000, "data": {
            "turn": 1, "step": 1,
            "usage": {"inputTokens": 300, "outputTokens": 40, "cacheReadTokens": 0, "cacheWriteTokens": 0, "totalTokens": 340},
            "message": {"source": {"model": "deepseek-flash"}},
        }},
        {"type": "turn/end", "seq": 4, "time": 1798200004000, "data": {"turn": 1, "reason": {"kind": "completed"}}},
    ]))

    with open_state(root) as state:
        _, _, tid = _bind_acp_turn(
            state, provider="dsh", home=dsh_home, workspace=ws, session_id=dsh_sess, prompt="Flush contended.",
        )
        ctrl = ModeBController.__new__(ModeBController)
        ctrl.state = state
        ctrl.task_id = tid
        ctrl.provider = "dsh"

        # 1) Exhausted partial scan (next_due_us=None) MUST be skipped (revision unchanged)
        with state.write(notify=False) as tx:
            tx._db.execute("UPDATE usage_ledger SET state='partial', next_due_us=NULL WHERE kind='scan'")
            rev_before = tx._db.execute("SELECT revision FROM usage_ledger WHERE kind='scan'").fetchone()[0]
        ctrl._flush_dsh_usage_before_close()
        with state.read() as db:
            row = db.execute("SELECT state, revision FROM usage_ledger WHERE kind='scan'").fetchone()
        assert row["state"] == "partial" and row["revision"] == rev_before

        # 2) Active pending scan under brief lease contention waits and succeeds
        with state.write(notify=False) as tx:
            tx._db.execute("UPDATE usage_ledger SET state='pending', next_due_us=1 WHERE kind='scan'")
        stream = usage_stream("dsh", str(dsh_home), dsh_sess)
        lease = state.leases.try_acquire("host", f"usage:{stream}")
        assert lease is not None

        def _release_soon():
            time.sleep(0.1)
            lease.release()

        t = Thread(target=_release_soon)
        t.start()
        try:
            ctrl._flush_dsh_usage_before_close()
        finally:
            t.join()
        with state.read() as db:
            [unit] = db.execute("SELECT state FROM usage_ledger WHERE kind='unit'").fetchall()
            [scan] = db.execute("SELECT state FROM usage_ledger WHERE kind='scan'").fetchall()
        assert unit["state"] == "settled" and scan["state"] == "settled"


def test_dual_review_codex_corrupt_step_delta_and_forged_bracket_fail_closed(tmp_path):
    """Codex anomalous `step_delta < last` on `<= 272k` input refuses to settle; forged
    `request_bracket="standard"` on a `> 272k` single-request unit or inconsistent bounds fail closed."""
    from chancery.usage.evidence import _is_long_context
    from chancery.usage.normalization import normalize

    root = tmp_path / "root"
    pricing = Pricing()
    now_us = 1_798_200_000_000_000

    with open_state(root) as state:
        # 1) Step 2 has step_delta (50k) < last (80k) while total input (150k) <= 272k -> MUST NOT settle!
        proj, tid = _bind_codex_turn(state, task_id=None, session_id="00000000-0000-7000-8000-000000000099", prompt_seq=1)
        ctrl = _make_codex_ctrl(state, tid)
        ctrl._codex_usage(proj, 1, _codex_event(100_000, 1_000, 100_000, 1_000), {"observed_us": now_us})
        ctrl._codex_usage(proj, 2, _codex_event(150_000, 2_000, 80_000, 1_000), {"observed_us": now_us + 10})
        ctrl._finish_codex_usage(proj, 3, "turn/completed")
        proj.barrier()
        with state.read() as db:
            [unit] = db.execute("SELECT state, basis FROM usage_ledger WHERE kind='unit'").fetchall()
        assert unit["state"] == "partial"
        assert "usage_final_snapshot_unconfirmed" in unit["basis"]

    # 2) Forged single-request `request_bracket="standard"` on 300k input MUST fail closed!
    raw_300k = {
        "input_tokens": 300_000, "output_tokens": 1_000,
        "cached_input_tokens": 0, "cache_write_input_tokens": 0, "total_tokens": 301_000,
    }
    forged_single_dims = {
        "request_count": 1, "request_level": True,
        "request_bracket": "standard", "max_request_input_tokens": 200_000, "min_request_input_tokens": 200_000,
    }
    ev_single = normalize(
        "codex", "gpt-6.2-sol", now_us, "codex_event_observed",
        raw_300k, forged_single_dims, source_kind="codex_token_usage", state="settled",
    )
    assert "ambiguous_request_price_bracket" in ev_single.issues
    quote_single = ev_single.quote(pricing)
    assert quote_single["cost_usd"] is None
    assert _is_long_context(
        "codex", "gpt-6.2-sol", 300_000, issues=ev_single.issues, state="settled", dimensions=forged_single_dims,
    ) is False

    # 3) Multi-call corrupted bounds (min > max, or max > incoming) MUST fail closed!
    for bad_dims in (
        {"request_count": 2, "request_bracket": "standard", "max_request_input_tokens": 150_000, "min_request_input_tokens": 200_000},
        {"request_count": 2, "request_bracket": "standard", "max_request_input_tokens": 350_000, "min_request_input_tokens": 100_000},
        {"request_count": 2, "request_bracket": "standard", "max_request_input_tokens": 150_000},
    ):
        ev_bad = normalize(
            "codex", "gpt-6.2-sol", now_us, "codex_event_observed",
            raw_300k, bad_dims, source_kind="codex_token_usage", state="settled",
        )
        assert "ambiguous_request_price_bracket" in ev_bad.issues
        assert ev_bad.quote(pricing)["cost_usd"] is None

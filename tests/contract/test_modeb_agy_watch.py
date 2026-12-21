"""Mode B watch contracts with real CLI processes and isolated Provider facts."""

from contextlib import closing, contextmanager
import fcntl
import json
import shlex
import signal
import sqlite3
from time import monotonic, sleep

import pytest

from chancery.hosts.modeb import agy_watch_key
from chancery.state.modeb_schema import read_meta
from chancery.state import APPLICATION_ID
from chancery.state.modeb_store import ModeBState, Ref
from tests.contract.test_hosts import _child_patch
from tests.fixtures.hosts.interaction_wire import until
from tests.unit.test_modeb_hosts import _finish


SESSION = "ANTIGRAVITY_CONVERSATION_ID"


@pytest.mark.parametrize(("fault", "message"), [
    ("legacy_schema", "v0.4.0 supports only mode-b/2."),
    ("invalid_root", "Unrecognized state directory"),
    ("unsafe_root", "Unsafe state path"),
    ("unsafe_database", "Unsafe state path"),
    ("wrong_schema", "Unrecognized Mode B SQLite schema"),
])
def test_ticket_watch_reports_permanent_startup_errors(default_lab, fault, message):
    lab = default_lab
    if fault in ("invalid_root", "unsafe_root"):
        lab.root.mkdir(mode=0o700)
        if fault == "invalid_root":
            (lab.root / "unexpected").touch(mode=0o600)
        else:
            lab.root.chmod(0o755)
    else:
        with ModeBState.initialize(lab.root) as state:
            path = state.db_path
        if fault == "legacy_schema":
            with closing(sqlite3.connect(path)) as db:
                db.execute(f"PRAGMA application_id={APPLICATION_ID}")
                db.execute("PRAGMA user_version=4")
        elif fault == "unsafe_database":
            path.chmod(0o644)
        else:
            with closing(sqlite3.connect(path)) as db:
                db.execute("PRAGMA user_version=99")
    result = lab.cli("hook", "watch", "--state-dir", lab.root, "--ticket", "fixture")
    assert result.returncode == 1 and not result.stdout and message in result.stderr, result


@pytest.fixture
def watch_lab(default_lab):
    lab = default_lab
    extra = _child_patch(lab, """
from dataclasses import asdict
import os
from pathlib import Path
import sys

from chancery.common import fingerprint
from chancery.hosts import agy, modeb_watch
from chancery.state.modeb_store import NotificationStore, ReserveRequest
from chancery.state.types import AdmissionKey

def native_owner():
    if path := os.environ.get("TEST_SAMPLE"):
        with Path(path).with_suffix(".owner").open("ab") as stream:
            stream.write(b".")
    owner = int(os.environ["TEST_OWNER"])
    return {"pid": owner, "scope": "fixture", "birth": str(owner)}

agy.native_owner = native_owner
if sys.argv[1] == "serve":
    from chancery.tasks.modeb import ModeBTaskService

    def dispatch(self, audit, provider, workspace, instruction, request_key, **_):
        receipt = self.state.admission_store.reserve(ReserveRequest(
            AdmissionKey(provider, "dispatch", request_key, fingerprint(instruction), 1),
            workspace, "project", instruction, audit=audit.admission_audit(),
        ))
        return {**asdict(receipt.ref), "replayed": receipt.replayed}

    ModeBTaskService.dispatch = dispatch
else:
    if "TEST_TIMEOUT" in os.environ:
        modeb_watch.WATCH_SECONDS["agy"] = float(os.environ["TEST_TIMEOUT"])
    if "TEST_SAMPLE" in os.environ:
        observations = Path(os.environ["TEST_SAMPLE"])
        rows = modeb_watch._rows

        def sample(*args):
            result = rows(*args)
            with observations.open("ab") as stream:
                stream.write(b".")
            return result

        modeb_watch._rows = sample
    if "TEST_DROP_RECEIPT" in os.environ:
        NotificationStore.record_delivery = lambda *args, **kwargs: os._exit(27)
""")
    lab.env.update(extra)
    return lab


def _server(lab, owner, *, session=None):
    env = {"TEST_OWNER": str(owner)}
    if session is not None:
        env[SESSION] = session
    return lab.serve(client_name="antigravity-client", env=env)


def _start(lab, receipt, owner, session, **extra):
    ctx = receipt["notification"]["host_action"]["arguments"]
    return lab.start(*shlex.split(ctx["CommandLine"]), env={"TEST_OWNER": str(owner), SESSION: session, **extra})


def _result(child, *, exit_code=0):
    output, stderr = child.communicate(timeout=5)
    assert child.returncode == exit_code and stderr == b"", (child.returncode, output, stderr)
    event, = output.splitlines()
    return json.loads(event)


def _ticket(receipt):
    return receipt["notification"]["ticket"]


def _ref(receipt):
    return Ref(receipt["task_id"], receipt["operation_id"], receipt["turn_id"], receipt["provider"])


def _listening(state, receipts):
    with state.read() as db:
        return [read_meta(db, "host", agy_watch_key(_ticket(r))) for r in receipts]


def _watch_binding(state, receipt):
    with state.read() as db:
        return json.loads(db.execute("SELECT binding FROM subscription WHERE ticket=?", (_ticket(receipt),)).fetchone()[0])


@contextmanager
def _held_registry(state):
    with state.leases.registry_path.open("r+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _wait_listening(state, receipts):
    return until(lambda: _listening(state, receipts), all, description="watch did not listen", timeout=6)


@pytest.mark.parametrize("split_origins", [False, True], ids=["same-origin", "cross-origin"])
def test_concurrent_watches_survive_registry_pressure_and_deliver_their_own_completion(watch_lab, split_origins):
    lab = watch_lab
    first = _server(lab, 101, session="first")
    second = _server(lab, 202, session="second") if split_origins else first
    calls = [(first, 101, "first")] * (3 if split_origins else 6)
    if split_origins:
        calls += [(second, 202, "second")] * 3
    receipts = [server.dispatch("codex", key=f"watch-{i}") for i, (server, _, _) in enumerate(calls)]
    samples = [lab.directory / f"watch-{i}.polls" for i in range(len(calls))]
    with ModeBState.open(lab.root) as state:
        children = [_start(lab, receipt, owner, session, TEST_SAMPLE=str(sample))
                    for receipt, (_, owner, session), sample in zip(receipts, calls, samples, strict=True)]
        facts = _wait_listening(state, receipts)
        assert len({item["conn"] for item in facts}) == (2 if split_origins else 1)
        with state.read() as db:
            origins = {json.loads(row[0])["lease"]["inode"] for row in db.execute("SELECT context FROM subscription")}
        assert len(origins) == (2 if split_origins else 1)
        until(lambda: [path.is_file() for path in samples], all, description="watch did not observe", timeout=3)
        for burst in range(3):
            with _held_registry(state):
                before = [path.stat().st_size for path in samples]
                for index in range(9):
                    with state.write() as tx:
                        tx.put_meta("collector", "config", {"v": 1, "enabled": bool(index % 2)})
                    state.changes.publish()
                    sleep(.01)
                until(lambda: [path.stat().st_size > prev for path, prev in zip(samples, before, strict=True)], all,
                      description="watch did not observe while the registry was held", timeout=3)
                assert all(child.poll() is None for child in children)
                if burst == 0:
                    for server, receipt in zip((call[0] for call in calls), receipts, strict=True):
                        status = server.call("status", task_id=receipt["task_id"])["notification"]
                        assert status["can_end_turn"] is True
        assert [path.with_suffix(".owner").read_bytes() for path in samples] == [b"."] * len(receipts)
        for index, receipt in reversed(list(enumerate(receipts))):
            _finish(state, _ref(receipt), f"finish-{index}", answer=f"answer-{index}")
        for child, receipt, (server, _, _) in zip(children, receipts, calls, strict=True):
            event = _result(child)
            assert event["event"] == "completed" and event["final"] is True
            assert event["ref"]["operation_id"] == receipt["operation_id"]
            binding = _watch_binding(state, receipt)
            assert binding["watch_loss_count"] == 0 and binding["watch_last_exit"]["reason"] == "event_delivered"
            assert server.call("wait", **event["read"]["arguments"])["ref"] == event["ref"]
        assert _listening(state, receipts) == [None] * len(receipts)
        until(lambda: _consumed(state), lambda count: count == len(receipts),
              description="original read proofs did not commit", timeout=3)


@pytest.mark.parametrize("exit_method", ["eof", "kill"])
def test_one_origin_exit_stops_all_attached_watches_under_registry_contention(watch_lab, exit_method):
    lab = watch_lab
    server = _server(lab, 101, session="first")
    other = _server(lab, 202, session="other")
    receipts = [server.dispatch(key=f"close-{i}") for i in range(4)]
    other_receipt = other.dispatch(key="other-origin")
    with ModeBState.open(lab.root) as state:
        children = [_start(lab, receipt, 101, "first") for receipt in receipts]
        unaffected = _start(lab, other_receipt, 202, "other")
        _wait_listening(state, [*receipts, other_receipt])
        with _held_registry(state):
            started = monotonic()
            if exit_method == "eof":
                server.send_eof()
            else:
                assert server.kill() == -signal.SIGKILL
            for child, receipt in zip(children, receipts, strict=True):
                event = _result(child)
                assert event["state"] == "watch_origin_closed" and "event" not in event
                assert event["message"] == "原连接已退出，请按原回执核对任务。"
                assert event["ref"]["operation_id"] == receipt["operation_id"]
                binding = _watch_binding(state, receipt)
                assert binding["watch_loss_count"] == 0 and binding["watch_last_exit"]["reason"] == "watch_origin_closed"
            assert monotonic() - started < 3
            assert unaffected.poll() is None
        if exit_method == "eof":
            assert server.close() == 0
        assert _listening(state, receipts) == [None] * len(receipts)
        with state.read() as db:
            assert db.execute("SELECT count(*) FROM call_audit WHERE tool='watch_claim'").fetchone()[0] == 0
            assert db.execute("SELECT count(*) FROM delivery WHERE state<>'event'").fetchone()[0] == 0
        _finish(state, _ref(other_receipt), "other-origin", answer="done")
        event = _result(unaffected)
        assert event["event"] == "completed" and event["ref"]["operation_id"] == other_receipt["operation_id"]


def test_awaiting_watch_times_out_and_rehangs_with_the_same_ticket(watch_lab):
    lab = watch_lab
    server = _server(lab, 101)
    receipt = server.dispatch(key="rehang")
    expired = _result(_start(lab, receipt, 101, "first", TEST_TIMEOUT=".5"))
    assert expired["state"] == "no_new_event" and "沿原票重挂" in expired["message"]
    with ModeBState.open(lab.root) as state:
        assert _listening(state, [receipt]) == [None]
        with state.leases.try_acquire("host", f"watch:{_ticket(receipt)}") as lease:
            assert lease
        rehang = _start(lab, receipt, 101, "first")
        _wait_listening(state, [receipt])
        _finish(state, _ref(receipt), "rehang", answer="done")
        event = _result(rehang)
        assert event["event"] == "completed" and event["ref"]["operation_id"] == receipt["operation_id"]


@pytest.mark.parametrize(("state_name", "terminal", "expected"), [
    ("paused", False, "watch_paused"),
    ("closed", False, "watch_closed"),
    ("closed", True, "watch_ended"),
])
def test_paused_and_closed_tickets_keep_the_original_status_on_rehang(watch_lab, state_name, terminal, expected):
    lab = watch_lab
    server = _server(lab, 101, session="first")
    receipt = server.dispatch(key="state")
    with ModeBState.open(lab.root) as state:
        child = None
        if terminal:
            _finish(state, _ref(receipt), "terminal", answer="done")
        else:
            child = _start(lab, receipt, 101, "first")
            _wait_listening(state, [receipt])
        with state.write() as tx:
            tx._db.execute("UPDATE subscription SET state=? WHERE ticket=?", (state_name, _ticket(receipt)))
        results = [_result(_start(lab, receipt, 101, "first"))]
        if child is not None:
            results.append(_result(child))
            binding = _watch_binding(state, receipt)
            assert binding["watch_loss_count"] == 0 and binding["watch_last_exit"]["reason"] == expected
        for body in results:
            assert body["state"] == expected and body["ref"]["operation_id"] == receipt["operation_id"]
            if state_name == "closed":
                assert body["subscription_state"] == "closed" and body["prompt_terminal"] is terminal
                assert body["final"] is terminal
                if terminal:
                    assert body["terminal_kind"] == "completed" and body["stop_reason"] == "completed"


def test_unrecorded_delivery_is_reconciled_and_original_read_settles_it(watch_lab):
    lab = watch_lab
    server = _server(lab, 101)
    receipt = server.dispatch(key="incomplete-receipt")
    with ModeBState.open(lab.root) as state:
        _finish(state, _ref(receipt), "incomplete-receipt", answer="done")
        event = _result(_start(lab, receipt, 101, "first", TEST_DROP_RECEIPT="1"), exit_code=27)
        assert event["event"] == "completed"
        lost = _watch_binding(state, receipt)
        assert "watch_last_exit" not in lost and lost["watch_loss_count"] == 0
        with state.read() as db:
            assert db.execute("SELECT state FROM delivery WHERE state<>'event'").fetchone()[0] == "claimed"
        for _ in range(2):
            uncertain = _result(_start(lab, receipt, 101, "first"))
            assert uncertain["state"] == "delivery_unknown" and "event" not in uncertain
            binding = _watch_binding(state, receipt)
            assert binding["watch_loss_count"] == 1 and binding["watch_last_exit"]["reason"] == "delivery_unknown"
            assert binding["watch_last_loss"]["instance_id"] == lost["watch_instance_id"]
        read = server.call("wait", **event["read"]["arguments"])
        assert read["ref"] == event["ref"] and read["delivery_state"] == "delivery_unknown"
        until(lambda: _consumed(state), bool, description="original read did not consume the delivery", timeout=3)


def _consumed(state):
    with state.read() as db:
        return db.execute("SELECT count(*) FROM delivery WHERE state='consumed'").fetchone()[0]


@pytest.mark.parametrize("model,expected", [("gemini-4-neon", True), ("claude-opus-5-5", False), ("unmapped", False)])
def test_r1_agy_receipt_binds_actual_lead_model(watch_lab, model, expected):
    from tests.contract.test_quota_interfaces import _agy

    lab = watch_lab
    binary = _agy(lab)
    server = lab.serve("--agy-binary", binary, client_name="antigravity-client", env={"TEST_OWNER": "101"})
    server.call("info", section="quota", provider="agy", refresh=True)
    receipt = server.dispatch("codex", caller_model=model)
    args = shlex.split(receipt["notification"]["host_action"]["arguments"]["CommandLine"])
    if model == "unmapped":
        assert "--caller-model" not in args
    else:
        assert args[args.index("--caller-model") + 1] == model
    with ModeBState.open(lab.root) as state:
        _finish(state, _ref(receipt), "group", answer="done")
        event = _result(_start(lab, receipt, 101, "first"))
    assert event["event"] == "completed"
    assert ("quota_alert" in event) == expected
    if expected:
        assert event["quota_alert"]["level"] == "pause"


@pytest.mark.parametrize("left,tamper,expected", [(90, False, False), (2, False, True), (2, True, False)])
def test_r2_agy_hook_verifies_original_registration(watch_lab, left, tamper, expected):
    from tests.contract.test_quota_interfaces import _agy

    lab = watch_lab
    binary = _agy(lab)
    binary.write_text(binary.read_text().replace("me = Path(__file__)", '''me = Path(__file__)
RESULT["command"]["data"]["groups"][0]["buckets"][0]["remaining_fraction"] = float(me.with_suffix(".left").read_text())'''))
    meter = binary.with_suffix(".left")
    meter.write_text("0.02")
    flags = ("--kimi-permission-mode", "auto")
    lab.approve_legacy_permissions(*flags)
    default = lab.cli("quota", "--state-dir", lab.root, "--agy-binary", binary, "--provider", "agy", "--refresh", "--json")
    assert default.returncode == 0, default.stderr
    assert json.loads(default.stdout)["quota_alerts"][0]["level"] == "pause"
    meter.write_text(str(left / 100))
    server = lab.serve("--agy-binary", binary, *flags, client_name="antigravity-client", env={"TEST_OWNER": "101"})
    model = "gemini-4-neon"
    view = server.call("info", section="quota", provider="agy", refresh=True, caller_model=model)
    assert view["lead_quota_alert"]["level"] == ("pause" if left == 2 else "ok")
    receipt = server.dispatch("codex", caller_model=model)
    arguments = receipt["notification"]["host_action"]["arguments"]
    args = shlex.split(arguments["CommandLine"])
    i = args.index("--kimi-permission-mode")
    assert args[i + 1] == "auto" and "--quota-route-digest" in args
    if tamper:
        arguments["CommandLine"] = shlex.join(args[:i] + args[i + 2:])
    with ModeBState.open(lab.root) as state:
        _finish(state, _ref(receipt), "registration", answer="done")
        event = _result(_start(lab, receipt, 101, "first"))
    assert event["event"] == "completed" and ("quota_alert" in event) == expected

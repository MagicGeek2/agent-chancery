"""Check close, revocation and recovery at native write boundaries through MCP."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os

import pytest
import tomlkit

from chancery.agents.routes import program_file_identity
from chancery.native.process import ProcessExit, process_exit_state, process_identity
from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state as State
from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY
from tests.contract.mcp_cases import accepted, db_read, eventually, native_result, prompt, ref, refused, retired, settled
from tests.contract.test_v026_crash_recovery import (
    _acp_start, _crash_codex, _written_head, observe_original_processes as observe_original_processes,
)
from tests.contract.test_v026_r7_process_recovery import wrapper
from tests.contract.test_v027_agy_acp import HYDROGEN, NEON, SESSION, _attach, _configure, _update
from tests.contract.v024_cases import connect, leave_original_process_unverified, plan_acp
from tests.peers.codex_frames import initialize_steps, turn_steps
from tests.unit.codex_service_cases import child_probe, delivered_answer, finish_turn, opening


ONE_SLOT = INITIAL_POLICY_WITH_AGY + b"\n[delegation]\nmax_active=1\n"


def _read_only_codex_policy():
    # Change the permission table even when bootstrap adds more allowed pairs.
    policy = tomlkit.parse(ONE_SLOT.decode())
    assert policy["permissions"]["codex"]["default"] == "native/native"
    policy["permissions"]["codex"] = {"allowed": ["read-only/never"], "default": "read-only/never"}
    return tomlkit.dumps(policy).encode()


def _publish(lab, policy):
    with closing(State(lab.root)) as state:
        publish_policy(state, policy, expected_revision=read_file(lab.root).revision, source="policy_edit")


def _assert_unsent(lab, mcp, operation, reason):
    header = eventually(lambda: mcp.call("status", task_id=operation["task_id"]),
                        lambda body: body.get("write_status") == "not_written")
    assert {key: header[key] for key in ("task_id", "operation_id")} == ref(operation)
    assert header["prompt_terminal"] is False
    assert header["diagnostic"]["code"] == reason, header.get("diagnostic")
    assert db_read(lab, """
        SELECT c.state,c.basis,o.active FROM capacity c JOIN operation o ON o.id=c.op
        WHERE o.operation_id=?
    """, (operation["operation_id"],)) == [("released", "not_sent", 0)]


def _revoke_at(lab, owner, method, policy, trigger, *, when=None, extra=""):
    return child_probe(lab, f"""
        from pathlib import Path
        from chancery.policy.store import publish_policy, read_file
        from chancery.tasks.modeb_controller import ModeBController
        from chancery.tasks.modeb import ModeBTaskService

        {extra}
        original = getattr({owner}, {method!r})

        def revoke(self, *args, **kwargs):
            trigger = Path({str(trigger)!r})
            if trigger.exists() and ({when or "True"}):
                trigger.unlink()
                publish_policy(self.state, {policy!r},
                               expected_revision=read_file(self.state.root).revision, source="policy_edit")
            return original(self, *args, **kwargs)

        setattr({owner}, {method!r}, revoke)
    """)


@pytest.mark.parametrize("waiting_for", ("initialize", "session/new", "session/set_config_option"))
def test_agy_local_close_fences_the_waiting_original_even_after_policy_reopens(lab, enable_agy, waiting_for):
    _publish(lab, ONE_SLOT)
    if waiting_for == "session/set_config_option":
        # The configured model differs from the default, so initialize can
        # have completed without the original prompt having entered its send.
        steps = [*_attach(lab, "session/new"), *_configure(HYDROGEN, "low")]
        at = 5
    else:
        steps = _attach(lab, "session/new")
        at = 1 if waiting_for == "initialize" else 3
    steps.insert(at, {"gate": "native-reply"})
    lab.peers.plan("agy", steps)
    mcp = connect(lab)
    original = accepted(mcp.dispatch("agy", model=HYDROGEN, reasoning_effort="low"), "agy")
    task = original["task_id"]
    lab.peers.wait_gate("agy", "native-reply")
    before = lab.peers.received("agy")
    assert before[-1]["method"] == waiting_for
    try:
        _publish(lab, ONE_SLOT + b'deny=["agy"]\n')
        close = mcp.call("close", task_id=task)
        assert close["task_closed"] and close["native_close"] == "unconfirmed"
        assert close["write_status"] == "not_written"
        _assert_unsent(lab, mcp, original, "task_closed")
        _publish(lab, ONE_SLOT)
        assert mcp.call("close", task_id=task)["replayed"]
        reply = mcp.call("followup", task_id=task, request_key="closed", instruction="Do not send")
        assert reply["code"] == "recovery_unavailable" and reply["reason"] == "task_closed"
        plan_acp(lab, "kimi", "use the released slot")
        assert accepted(mcp.dispatch("kimi", instruction="use the released slot"), "kimi")
    finally:
        lab.peers.release("agy", "native-reply")
    from tests.contract.mcp_cases import released_owner
    eventually(lambda: released_owner(lab, task, 1), bool)
    assert lab.peers.received("agy") == before


@pytest.mark.parametrize("provider", ("agy", "codex"))
def test_queued_first_dispatch_rechecks_partial_model_revocation_at_launch(lab, enable_agy, provider):
    allowed = NEON if provider == "agy" else "review"
    other = HYDROGEN if provider == "agy" else "other"
    rules = f'allow=[{{provider="{provider}",model="{other}"}}'
    _publish(lab, ONE_SLOT + (rules + f',{{provider="{provider}",model="{allowed}"}}]\n').encode())
    narrowed = ONE_SLOT + (rules + "]\n").encode()
    trigger = lab.directory / "withdraw-model-at-launch"
    owner, method = "ModeBController", "_begin_acp" if provider == "agy" else "_begin_codex"
    env = _revoke_at(lab, owner, method, narrowed, trigger)
    trigger.touch()
    mcp = connect(lab, codex=provider == "codex", env=env)
    original = accepted(mcp.dispatch(provider, model=allowed), provider)
    _assert_unsent(lab, mcp, original, "not_in_allowlist")
    assert not trigger.exists() and not lab.peers.events(provider)


@pytest.mark.parametrize("provider", ("agy", "codex"))
def test_cold_followup_rechecks_the_queued_operations_model(lab, enable_agy, provider):
    chosen, alternative = (HYDROGEN, NEON) if provider == "agy" else ("other", "review")
    narrowed = ONE_SLOT + f'allow=[{{provider="{provider}",model="{alternative}"}}]\n'.encode()
    _publish(lab, ONE_SLOT)
    trigger = lab.directory / "withdraw-followup-model"
    owner, method = "ModeBController", "_begin_acp" if provider == "agy" else "_begin_codex"
    env = _revoke_at(lab, owner, method, narrowed, trigger)
    if provider == "agy":
        lab.peers.plan("agy", [
            *_acp_start(lab, "agy", SESSION), prompt(SESSION, "first"),
            native_result("first", stopReason="end_turn"),
        ])
    else:
        lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab)])
    mcp = connect(lab, codex=provider == "codex", env=env)
    first = accepted(mcp.dispatch(provider, **({"model": NEON} if provider == "agy" else {})), provider)
    if provider == "codex":
        delivered_answer(mcp, first)
    else:
        settled(mcp, first["task_id"])
    if provider == "codex":
        assert mcp.close() == 0
        mcp = connect(lab, codex=True, env=env)
    else:
        retired(lab, mcp, first["task_id"])
    trigger.touch()
    followup = accepted(mcp.call("followup", task_id=first["task_id"], request_key="queued",
                                instruction="New round", model=chosen), provider)
    _assert_unsent(lab, mcp, followup, "not_in_allowlist")
    assert not trigger.exists() and not lab.peers.events(provider, connection=2)


def test_hot_agy_followup_rechecks_partially_revoked_route_permissions(lab, enable_agy):
    policy = b'''schema=1
[permissions.agy]
allowed=["native","auto-approve"]
default="native"
[routes.runner.permissions.agy]
allowed=["native","auto-approve"]
default="native"
[delegation]
max_active=1
'''
    _publish(lab, policy)
    narrowed = policy.replace(b'[routes.runner.permissions.agy]\nallowed=["native","auto-approve"]',
                              b'[routes.runner.permissions.agy]\nallowed=["native"]')
    trigger = lab.directory / "withdraw-route-after-queue"
    env = _revoke_at(lab, "ModeBController", "_configure_acp", narrowed, trigger,
                     extra="ModeBController._ready_to_retire = lambda self: False")
    lab.peers.plan("agy", [*_attach(lab, "session/new"), *_configure(NEON, "low"), prompt(SESSION, "first"),
                          native_result("first", stopReason="end_turn")])
    mcp = connect(lab, "--route-id", "runner", env=env)
    original = accepted(mcp.dispatch("agy", model=NEON, reasoning_effort="low",
                                    permissions={"mode": "auto-approve"}), "agy")
    assert settled(mcp, original["task_id"])["attached"]
    methods = lab.peers.received("agy")
    trigger.touch()
    followup = accepted(mcp.call("followup", task_id=original["task_id"], request_key="hot",
                                instruction="New round", model=HYDROGEN, reasoning_effort="high"), "agy")
    _assert_unsent(lab, mcp, followup, "permission_not_allowed")
    assert not trigger.exists() and lab.peers.received("agy") == methods
    assert not lab.peers.events("agy", connection=2)


@pytest.mark.parametrize("provider", ("agy", "codex"))
def test_recovery_launch_checks_the_original_operations_selection(lab, enable_agy, provider):
    _publish(lab, ONE_SLOT)
    if provider == "codex":
        original = _crash_codex(lab, keep_process_identity=False)
        narrowed = _read_only_codex_policy()
    else:
        lab.peers.plan("agy", [*_acp_start(lab, "agy", SESSION), prompt(SESSION, "first")])
        owner = connect(lab)
        original = _written_head(owner, accepted(owner.dispatch("agy", model=NEON), "agy"))
        assert owner.kill() == -9
        lab.peers.wait_for("agy", lambda event: event["event"] == "exit")
        leave_original_process_unverified(lab, original)
        narrowed = ONE_SLOT + f'allow=[{{provider="agy",model="{HYDROGEN}"}}]\n'.encode()
    target, method = "ModeBTaskService", "_recover_orphan"
    trigger = lab.directory / "withdraw-history-access"
    env = _revoke_at(lab, target, method, narrowed, trigger,
                     when=f'args[0].provider == "{provider}"')
    trigger.touch()
    mcp = connect(lab, codex=provider == "codex", env=env)
    eventually(trigger.exists, lambda exists: not exists)
    head = eventually(lambda: mcp.call("status", task_id=original["task_id"]),
                      lambda value: value.get("native_access", {}).get("state") == "unavailable")
    assert ref(head) == ref(original) and head["write_status"] == "written"
    assert not head["prompt_terminal"] and not lab.peers.events(provider, connection=2)
    assert mcp.call("info")["concurrency"]["available"] == 0


@pytest.mark.usefixtures("observe_original_processes")
def test_disabled_recovery_rechecks_a_temporarily_unverified_bound_writer(lab):
    _publish(lab, ONE_SLOT)
    original = _crash_codex(lab, keep_process_identity=True)
    _publish(lab, ONE_SLOT + b'deny=["codex"]\n')
    first_check = lab.directory / "first-exit-census-unverified"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.native import process

        inspect = process.native_writer_state
        flag = Path({str(first_check)!r})
        def transient(identity):
            if identity is not None and not flag.exists():
                flag.touch()
                return process.ProcessExit.UNKNOWN
            return inspect(identity)
        process.native_writer_state = transient
    """)
    reader = connect(lab, codex=True, env=env)
    # Do not trigger another admission or close to force a second inspection.
    head = eventually(lambda: reader.call("status", task_id=original["task_id"]),
                      lambda value: value.get("prompt_terminal"))
    assert first_check.exists() and ref(head) == ref(original)
    assert head["terminal_basis"]["reason"] == "original_native_process_exited"
    assert reader.call("info")["concurrency"]["available"] == 1
    assert not lab.peers.events("codex", connection=2)


def test_hot_codex_followup_rechecks_policy_before_settings_rpc(lab):
    _publish(lab, ONE_SLOT)
    trigger = lab.directory / "withdraw-before-thread-settings"
    narrowed = ONE_SLOT + b'allow=[{provider="codex",model="review"}]\n'
    env = _revoke_at(lab, "ModeBController", "_verify_codex_settings", narrowed, trigger,
                     extra="ModeBController._ready_to_retire = lambda self: False",
                     when='self.native is not None and self.original.prompt_seq == 1')
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab)])
    mcp = connect(lab, codex=True, env=env)
    original = accepted(mcp.dispatch("codex"), "codex")
    delivered_answer(mcp, original)
    assert mcp.call("status", task_id=original["task_id"])["attached"]
    before = lab.peers.received("codex")
    trigger.touch()
    followup = accepted(mcp.call("followup", task_id=original["task_id"], request_key="hot",
                                instruction="New round", model="other"), "codex")
    _assert_unsent(lab, mcp, followup, "not_in_allowlist")
    assert not trigger.exists() and not lab.peers.events("codex", connection=2)
    assert lab.peers.received("codex") == before


def test_codex_read_only_recovery_rechecks_revocation_after_initialize(lab):
    _publish(lab, ONE_SLOT)
    original = _crash_codex(lab, keep_process_identity=False)
    steps = initialize_steps()[:2]
    steps.insert(1, {"gate": "read-only-init"})
    lab.peers.plan("codex", steps, connection=2)
    reader = connect(lab, codex=True)
    lab.peers.wait_gate("codex", "read-only-init", connection=2)
    try:
        narrowed = _read_only_codex_policy()
        _publish(lab, narrowed)
    finally:
        lab.peers.release("codex", "read-only-init", connection=2)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
    head = reader.call("status", task_id=original["task_id"])
    assert ref(head) == ref(original) and head["write_status"] == "written"
    assert not head["prompt_terminal"]
    assert reader.call("info")["concurrency"]["available"] == 0
    assert [row["method"] for row in lab.peers.received("codex", connection=2)] == ["initialize"]


def test_policy_publication_waits_for_launch_but_not_the_initialization_reply(lab, enable_agy):
    _publish(lab, ONE_SLOT)
    started = lab.directory / "inside-process-launch"
    release = lab.directory / "allow-process-launch"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.native.transport import Transport

        observe = Transport._launch
        def mark_launch(self):
            observe(self)
            Path({str(started)!r}).touch()
            until = monotonic() + 8
            while not Path({str(release)!r}).exists() and monotonic() < until:
                sleep(.01)
            assert Path({str(release)!r}).exists()
        Transport._launch = mark_launch
    """)
    steps = _attach(lab, "session/new")
    steps.insert(1, {"gate": "initialize-reply"})
    lab.peers.plan("agy", steps)
    mcp = connect(lab, env=env)
    operation = accepted(mcp.dispatch("agy", model=NEON), "agy")
    eventually(started.exists, bool)
    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            # The launch holds the policy lock, while SQLite remains writable.
            with closing(State(lab.root)) as state, state.write(timeout=.25) as db:
                assert db._db.execute("SELECT count(*) FROM task").fetchone()[0] == 1
            published = (lab.root / "policy.toml").read_bytes()
            updated = ONE_SLOT.replace(b"max_active=1", b"max_active=2")
            publisher = pool.submit(_publish, lab, updated)
            with pytest.raises(TimeoutError):
                publisher.result(timeout=.15)
            assert (lab.root / "policy.toml").read_bytes() == published
        finally:
            release.touch()
        publisher.result(timeout=5)
        lab.peers.wait_gate("agy", "initialize-reply")
        denied = ONE_SLOT + b'deny=["agy"]\n'
        try:
            pool.submit(_publish, lab, denied).result(timeout=4)
        finally:
            lab.peers.release("agy", "initialize-reply")
    _assert_unsent(lab, mcp, operation, "denied_by_policy")
    assert [row["method"] for row in lab.peers.received("agy")] == ["initialize"]


def test_policy_publication_does_not_reclassify_the_first_prompt_byte(lab, enable_agy):
    _publish(lab, ONE_SLOT)
    entered = lab.directory / "inside-first-prompt-byte"
    release = lab.directory / "allow-first-prompt-byte"
    env = child_probe(lab, f"""
        from contextlib import contextmanager
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.modeb_controller import ModeBController as Controller

        guard = Controller._first_write_guard
        @contextmanager
        def hold(self, kind, **kwargs):
            with guard(self, kind, **kwargs):
                if kind == "session/prompt":
                    Path({str(entered)!r}).touch()
                    until = monotonic() + 8
                    while not Path({str(release)!r}).exists() and monotonic() < until:
                        sleep(.01)
                    assert Path({str(release)!r}).exists()
                yield
        Controller._first_write_guard = hold
    """)
    lab.peers.plan("agy", [*_acp_start(lab, "agy", SESSION), prompt(SESSION, "first"),
                          {"gate": "keep-written-active"}])
    mcp = connect(lab, env=env)
    operation = accepted(mcp.dispatch("agy", model=NEON), "agy")
    eventually(entered.exists, bool)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            try:
                denied = ONE_SLOT + b'deny=["agy"]\n'
                publisher = pool.submit(_publish, lab, denied)
                with pytest.raises(TimeoutError):
                    publisher.result(timeout=.15)
                with closing(State(lab.root)) as state, state.write(timeout=.25) as db:
                    assert db._db.execute("SELECT state FROM capacity").fetchone()[0] == "held"
            finally:
                release.touch()
            publisher.result(timeout=5)
        lab.peers.wait_gate("agy", "keep-written-active")
        head = _written_head(mcp, operation)
        assert head["native_access"]["reason"] == "denied_by_policy"
        assert not head["prompt_terminal"] and mcp.call("info")["concurrency"]["available"] == 0
        assert len(lab.peers.received("agy", method="session/prompt")) == 1
    finally:
        lab.peers.release("agy", "keep-written-active")


@pytest.mark.parametrize("provider", ("agy", "codex"))
def test_new_turn_carries_the_program_identity(lab, enable_agy, provider):
    if provider == "agy":
        lab.peers.plan("agy", [*_acp_start(lab, "agy", SESSION), prompt(SESSION, "first"),
                              native_result("first", stopReason="end_turn")])
    else:
        startup = opening(lab)
        startup[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
        lab.peers.plan("codex", [*startup, *turn_steps(), *finish_turn(lab)])
    mcp = connect(lab, codex=provider == "codex")
    receipt = accepted(mcp.dispatch(provider, **({"model": NEON} if provider == "agy" else {})), provider)
    if provider == "codex":
        delivered_answer(mcp, receipt)
    else:
        settled(mcp, receipt["task_id"])
    from chancery.state.modeb_projection import select_operation, turn_program
    from chancery.state.modeb_store import read_turn_config

    with closing(State(lab.root)) as state, state.read() as db:
        row = select_operation(db, receipt["task_id"], operation_id=receipt["operation_id"])
        program = turn_program(row, read_turn_config(row["config"], row["selection"], row["operation_id"],
                                                      row["connection_id"]))
    identity = program_file_identity(program["path"])
    assert identity is not None and program["identity"] == identity


def test_explicit_agy_dispatch_uses_the_nonblocking_catalog_read(lab, enable_agy):
    env = child_probe(lab, """
        from contextvars import ContextVar
        from pathlib import Path
        import os
        from chancery.api.info import Info
        from chancery.tasks.modeb import ModeBTaskService as TaskService

        in_selection = ContextVar("in_selection", default=False)
        select = TaskService._selection
        lookup = Info._agy_catalog

        def track_selection(self, *args, **kwargs):
            token = in_selection.set(True)
            try:
                return select(self, *args, **kwargs)
            finally:
                in_selection.reset(token)

        def without_auth_or_transaction_probe(self, route, **kwargs):
            assert not kwargs.get("authenticate")
            if in_selection.get():
                assert not kwargs.get("query")
                Path(os.environ["CATALOG_LOOKUP_OBSERVED"]).touch()
            return lookup(self, route, **kwargs)

        TaskService._selection = track_selection
        Info._agy_catalog = without_auth_or_transaction_probe
    """)
    observed = lab.directory / "catalog-observed"
    env["CATALOG_LOOKUP_OBSERVED"] = str(observed)
    lab.peers.plan("agy", [*_acp_start(lab, "agy", SESSION), prompt(SESSION, "first"),
                          native_result("first", stopReason="end_turn")])
    mcp = connect(lab, env=env)
    receipt = accepted(mcp.dispatch("agy", model=NEON), "agy")
    assert observed.exists()
    assert settled(mcp, receipt["task_id"])["prompt_terminal"]


@pytest.mark.parametrize("late_child_exit", (False, True), ids=("before-restart", "after-restart"))
def test_crashed_agy_reconciles_the_original_writer_without_inventing_a_terminal(
    lab, enable_agy, late_child_exit, monkeypatch,
):
    import socket
    import sys
    from tempfile import TemporaryDirectory

    from chancery.native import process

    # Boot identity may be unavailable in a sandbox. Keep native_writer_state
    # unchanged: this launcher deliberately hands off its stdio to another session.
    restricted = process_identity(os.getpid()) is None
    if restricted:
        scope = f"offline-test:{lab.directory.name}"
        monkeypatch.setattr(process, "_process_scope", lambda: scope)
        if process_identity(os.getpid()) is None:
            pytest.skip("Native PID birth evidence is unavailable")
        lab.process_scope_probe = f"from chancery.native import process\nprocess._process_scope = lambda: {scope!r}\n"
    if sys.platform == "darwin":
        with TemporaryDirectory(prefix="agys", dir="/tmp") as directory, socket.socket(socket.AF_UNIX) as sock:
            try:
                sock.bind(f"{directory}/probe")
            except PermissionError:
                # The two actual participants record their inherited pipe identities. This
                # substitutes the unavailable cross-process descriptor query in the sandbox.
                # The production census still checks PID birth, group exit and endpoint matches.
                lab.process_scope_probe = getattr(lab, "process_scope_probe", "") + f"""
import json
from pathlib import Path
from time import monotonic, sleep
from chancery.native import process

fixture = Path({str(lab.directory)!r})
capture_stdio = process._stdio_keys
list_pids = process._darwin_stdio_candidates
list_fds = process._darwin_socket_fds
read_fd = process._process_pipe_key

def read_witness(role):
    return json.loads((fixture / (role + "-stdio.json")).read_text())

def pipe_keys(descriptors):
    keys, stdout = capture_stdio(descriptors)
    if stdout is not None:
        return keys, stdout
    deadline = monotonic() + 2
    while not (fixture / "launcher-stdio.json").exists() and monotonic() < deadline:
        sleep(.005)
    saved = read_witness("launcher")["keys"]
    return list(saved.values()), saved["1"]

def candidates(launcher):
    if launcher != read_witness("launcher")["pid"]:
        return list_pids(launcher)
    pid = read_witness("child")["pid"]
    try:
        birth, exited = process._process_birth(pid)
    except ProcessLookupError:
        if not process._pid_absent(pid):
            raise
        return set(), set()
    return set(), set() if exited else {{pid}}

def descriptors(pid, *, deadline=None):
    if pid == read_witness("child")["pid"]:
        return (0, 1, 2)
    return list_fds(pid, deadline=deadline)

def descriptor_key(pid, fd):
    child = read_witness("child")
    if pid == child["pid"]:
        return child["keys"].get(str(fd))
    return read_fd(pid, fd)

process._stdio_keys = pipe_keys
process._darwin_stdio_candidates = candidates
process._darwin_socket_fds = descriptors
process._process_pipe_key = descriptor_key
"""
    if getattr(lab, "process_scope_probe", ""):
        lab.env.update(child_probe(lab, "", name="detached-stdio-scope"))
    _publish(lab, ONE_SLOT)
    peer = wrapper(lab, "agy", """
        import json
        from hashlib import sha256

        def record_pipe_identity(role):
            keys = {}
            for fd in (0, 1, 2):
                info = os.fstat(fd)
                keys[str(fd)] = sha256(f"{info.st_dev}:{info.st_ino}".encode()).hexdigest()
            path = root / (role + "-stdio.json")
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps({"pid": os.getpid(), "keys": keys}))
            temporary.replace(path)

        if os.environ.get("F2_NATIVE_CHILD"):
            record_pipe_identity("child")
            class WorkingPeer(Peer):
                def wait_gate(self, gate):
                    if gate == "tool-in-progress":
                        self.record("gate_waiting", gate=gate)
                        deadline = time.monotonic() + 20
                        while not (root / "finish-child").exists() and time.monotonic() < deadline:
                            time.sleep(.02)
                        raise SystemExit(0)
                    return super().wait_gate(gate)
            raise SystemExit(main(provider, peer_factory=WorkingPeer))
        record_pipe_identity("launcher")
        child = subprocess.Popen([sys.executable, "-S", __file__, *sys.argv[1:]],
                                 start_new_session=True, env={**os.environ, "F2_NATIVE_CHILD": "1"})
        deadline = time.monotonic() + 20
        while child.poll() is None and not (root / "finish-launcher").exists() and time.monotonic() < deadline:
            time.sleep(.02)
        raise SystemExit(0)
    """)
    env = child_probe(lab, """
        from chancery.tasks import modeb_controller
        modeb_controller.snapshot_writer_processes = lambda identity: identity
    """)
    lab.peers.plan("agy", [*_acp_start(lab, "agy", SESSION), prompt(SESSION, "first"),
                          _update("tool_call", toolCallId="original-tool", title="original tool", status="in_progress"),
                          {"gate": "tool-in-progress"}])
    owner = connect(lab, "--agy-binary", peer, env=env)
    try:
        operation = accepted(owner.dispatch("agy", model=NEON), "agy")
        lab.peers.wait_gate("agy", "tool-in-progress")
        child = process_identity(lab.peers.events("agy")[0]["pid"])
        task, op = operation["task_id"], operation["operation_id"]
        original = eventually(lambda: owner.call("status", task_id=task),
                              lambda status: (status.get("native_start_evidence") or {}).get("kind") == "tool_call")
        [(identity,)] = db_read(lab, """SELECT json_extract(binding,'$.writer_process_identity')
                                       FROM turn WHERE turn_id=?""", (original["turn_id"],))
        writer = json.loads(identity)
        assert child is not None and child["pid"] != writer["pid"]
        assert "members" not in writer["stdio"]
        launcher_endpoints = json.loads((lab.directory / "launcher-stdio.json").read_text())
        child_endpoints = json.loads((lab.directory / "child-stdio.json").read_text())
        assert launcher_endpoints["keys"] == child_endpoints["keys"]
        assert (launcher_endpoints["pid"], child_endpoints["pid"]) == (writer["pid"], child["pid"])
        assert original["write_status"] == "written"
        (lab.directory / "started").touch()
        assert owner.kill() == -9
        (lab.directory / "finish-launcher").touch()
        eventually(lambda: process_exit_state(writer), lambda state: state is ProcessExit.EXITED)
        if not late_child_exit:
            (lab.directory / "finish-child").touch()
            eventually(lambda: process_exit_state(child), lambda state: state is ProcessExit.EXITED)
        reader = connect(lab, "--agy-binary", peer)
        if late_child_exit:
            assert process_exit_state(child) is ProcessExit.ALIVE
            refused(reader.dispatch("kimi", key="new-slot", instruction="new work"), "capacity_reached")
            (lab.directory / "finish-child").touch()
            eventually(lambda: process_exit_state(child), lambda state: state is ProcessExit.EXITED)
        end = eventually(lambda: reader.call("status", task_id=task),
                         lambda status: status.get("state") == "interrupted" and "recovery" not in status)
        assert ref(end) == ref(original) and end["write_status"] == "written"
        assert not end["prompt_terminal"] and end["terminal_kind"] is None and end["business_outcome"] == "unknown"
        [(native_terminal, capacity, proof)] = db_read(lab, """
            SELECT b.terminal_kind,c.state,c.proof FROM turn b JOIN capacity c ON c.op=b.op WHERE b.turn_id=?
        """, (original["turn_id"],))
        evidence = json.loads(proof)
        assert native_terminal is None and capacity == "released" and ref(evidence["binding"]) == ref(original)
        assert evidence["writer_exit_basis"]["reason"] == "original_native_process_exited"
        assert end["writer_exit_basis"] == evidence["writer_exit_basis"] and evidence["writer_process_identity"] == writer
        assert db_read(lab, """
            SELECT event_key FROM delivery WHERE op=(SELECT id FROM operation WHERE operation_id=?)
              AND state='event' AND event_key IN ('completed','failed','answer_final')
        """, (op,)) == []
        [observed] = reader.call("wait", tasks=[ref(end)], seconds=0)["completed"]
        assert ref(observed) == ref(end) and observed["writer_exit_basis"] == end["writer_exit_basis"]
        assert observed["prompt_terminal"] is False
        closed = reader.call("close", task_id=task)
        assert closed["task_closed"] and not closed["prompt_terminal"]
        assert reader.call("close", task_id=task)["replayed"]
        plan_acp(lab, "kimi", "new work")
        result = accepted(reader.dispatch("kimi", key="new-slot", instruction="new work"), "kimi")
        assert settled(reader, result["task_id"])["prompt_terminal"]
        assert len(lab.peers.received("agy", method="session/prompt")) == 1
        assert reader.close() == 0
        backup = lab.cli("state", "backup", "--state-dir", lab.root, "--backup-dir", lab.directory / "agy-backup")
        assert backup.returncode == 0, backup.stderr
        restored = lab.directory / "agy-restored"
        restore = lab.cli("state", "restore", "--state-dir", restored, "--backup", json.loads(backup.stdout)["backup"])
        assert restore.returncode == 0, restore.stderr
        restored_reader = lab.serve(root=restored)
        reopened = restored_reader.call("status", task_id=task)
        assert ref(reopened) == ref(end) and reopened["writer_exit_basis"] == end["writer_exit_basis"]
        assert reopened["state"] == "interrupted" and not reopened["prompt_terminal"] and reopened["task_closed"]
        assert restored_reader.close() == 0
        if late_child_exit:
            with State(restored) as state, state.write() as tx:
                tx._db.execute("""
                    UPDATE capacity SET proof=json_set(proof,'$.writer_exit_basis.source_ref.connection_id','wrong')
                    WHERE op=(SELECT id FROM operation WHERE operation_id=?)
                """, (op,))
            invalid = lab.cli("state", "backup", "--state-dir", restored, "--backup-dir", lab.directory / "invalid-backup")
            assert invalid.returncode != 0 and "Mode B invariant failed: capacity release" in invalid.stderr
    finally:
        (lab.directory / "finish-launcher").touch()
        (lab.directory / "finish-child").touch()

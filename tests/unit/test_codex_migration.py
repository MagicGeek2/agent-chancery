"""Exercise Codex state across historical writers and current-generation recovery."""

from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
from textwrap import dedent
from zipfile import ZipFile

import pytest

from contract.mcp_cases import (
    accepted, chunk, codex_evidence_rows, db_read, details, eventually, native_result, native_session, pages, prompt, ref,
    settled,
)
from peers.codex_frames import FINAL_TEXT, THREAD_ID, TURN_ID, frame, history_steps, initialize_steps, terminal_turn, turn_steps
from peers.control import startup_steps
from tests.fixtures.state_programs import require_pre_public_release, schema3_writer, use_command, v025_command
from unit.codex_service_cases import (
    SECOND_TURN, answer_text, delivered_answer, final_item, finish_turn, head_when, opening, report_usage, serve_codex,
)


TESTS = Path(__file__).resolve().parents[1]
FIXTURES = TESTS / "fixtures"
ARCHIVE = FIXTURES / "v024" / "v023-state.tar.gz"
BASELINE = json.loads(ARCHIVE.with_name("v023-state-expected.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def legacy_command(tmp_path_factory):
    commit = BASELINE["release_commit"]
    env = os.environ | {"GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"}
    require_pre_public_release(commit, cwd=TESTS.parent, env=env)
    source = tmp_path_factory.mktemp("legacy")
    export = subprocess.run(
        ["git", "archive", "--format=zip", commit, "src"],
        cwd=TESTS.parent, env=env,
        capture_output=True, timeout=15,
    )
    assert export.returncode == 0, export.stderr.decode(errors="replace")
    with ZipFile(BytesIO(export.stdout)) as archive:
        archive.extractall(source)
    command = source / "chancery-v023"
    command.write_text(
        "#!/bin/sh\nexport PYTHONPATH=" + shlex.quote(str(source / "src")) + "\nexec "
        + shlex.quote(sys.executable) + ' -S -B -m chancery.cli "$@"\n',
        encoding="utf-8",
    )
    command.chmod(0o700)
    return command


def cli(lab, *args):
    run = lab.cli(*args)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


def restore(lab, archive, root, backups):
    cli(lab, "state", "verify", "--backup", archive)
    body = cli(lab, "state", "restore", "--state-dir", root, "--backup-dir", backups, "--backup", archive)
    assert body["status"] == "restored"


def save(lab, backups):
    body = cli(lab, "state", "backup", "--state-dir", lab.root, "--backup-dir", backups)
    cli(lab, "state", "verify", "--backup", body["backup"])
    return body["backup"]


@pytest.fixture
def archive_directory(lab):
    backups = lab.directory / "archives"
    backups.mkdir(mode=0o700)
    return backups


def restore_frozen_root(lab, legacy_command, backups):
    private_archive = lab.directory / ARCHIVE.name
    shutil.copyfile(ARCHIVE, private_archive)
    private_archive.chmod(0o600)
    assert sha256(private_archive.read_bytes()).hexdigest() == BASELINE["archive_sha256"]
    with use_command(lab, legacy_command):
        restore(lab, private_archive, lab.root, backups)


@pytest.fixture
def legacy_root(lab, legacy_command, archive_directory):
    restore_frozen_root(lab, legacy_command, archive_directory)
    return archive_directory


def frozen_task_ids():
    return {sample["turns"][0]["task_id"] for sample in BASELINE["samples"].values()}


def assert_frozen_answers(mcp):
    for sample in BASELINE["samples"].values():
        for original in sample["turns"]:
            assert answer_text(mcp, original) == original["answer"]
        if permission := sample.get("read_permission"):
            task_id = sample["turns"][0]["task_id"]
            page, _ = pages(mcp, "result", task_id=task_id, request_id=permission["interaction"]["request_id"], limit=256)
            assert page["snapshot_sha256"] == permission["sha256"]


def seed_native_usage(lab, provider, session):
    recordings = FIXTURES / "usage"
    if provider == "kimi":
        record = recordings / "kimi-new.wire.jsonl"
        config = (recordings / "kimi-state.json").read_text(encoding="utf-8")
        native_id = json.loads(config)["id"]
        project = "wd_fixture_" + sha256(str(lab.workspace).encode()).hexdigest()[:12]
        directory = Path(lab.env["KIMI_CODE_HOME"]) / "sessions" / project / session
        stream = directory / "agents" / "main" / "wire.jsonl"
        stream.parent.mkdir(parents=True)
        (directory / "state.json").write_text(config.replace(native_id, session), encoding="utf-8")
    else:
        record = recordings / "dsh-new.session.v4.jsonl"
        native_id = json.loads(record.read_bytes().splitlines()[0])["id"]
        project = "-" + str(lab.workspace).replace("/", "-") + "--"
        stream = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / "session.v4.jsonl"
        stream.parent.mkdir(parents=True)
    stream.write_bytes(record.read_bytes().replace(native_id.encode(), session.encode())
                       .replace(b"<WORKSPACE>", str(lab.workspace).encode()))


def write_legacy_rounds(lab, mcp, stage, connection):
    rounds = []
    for provider, tokens in (("kimi", 26_045), ("dsh", 5_621)):
        session = native_session(provider, stage)
        seed_native_usage(lab, provider, session)
        body = f"offline {provider} {stage} answer"
        instruction = "Fixture usage round one."
        lab.peers.plan(provider, [
            *startup_steps(provider, lab.workspace, session_id=session), prompt(session, "legacy", instruction),
            chunk(provider, session, body), native_result("legacy", stopReason="end_turn"),
        ], connection=connection)
        receipt = accepted(mcp.dispatch(provider, key=f"{stage}-{provider}", instruction=instruction), provider)
        head = settled(mcp, receipt["task_id"])
        usage = eventually(lambda: cli(lab, "usage", "report", "--state-dir", lab.root, "--task-id", head["task_id"]),
                           lambda report: report["totals"]["total_tokens"] == tokens, timeout=8)
        [row] = [row for row in usage["records"] if row["state"] == "settled"]
        assert ref(row) == ref(head)
        rounds.append((head, body))
    return rounds


def codex_evidence(lab):
    evidence = [tuple(row[key] for key in ("event_id", "payload", "bytes", "sha256"))
                for row in codex_evidence_rows(lab, "1")]
    assert evidence
    assert all(len(raw) == size and sha256(raw).hexdigest() == digest for _, raw, size, digest in evidence)
    return {event_id: (size, digest) for event_id, _, size, digest in evidence}


@pytest.mark.usefixtures("schema3_writer")
def test_codex_extension_survives_original_candidate_original_candidate_and_cold_restore(
    lab, legacy_command, legacy_root,
):
    backups = legacy_root
    lab.env["KIMI_CODE_HOME"] = str(lab.home / ".kimi-code")
    baseline_audit = db_read(lab, "SELECT invocation_id,published_seq,input_sha256 FROM call_audit ORDER BY published_seq")
    assert len(baseline_audit) == BASELINE["published_call_seq"]
    assert not db_read(lab, "SELECT name FROM sqlite_schema WHERE name='codex_extension'")
    with use_command(lab, legacy_command):
        original = lab.serve()
        assert original.greeting["serverInfo"]["version"] == "0.2.3"
        assert_frozen_answers(original)
        before = write_legacy_rounds(lab, original, "before", 1)
        assert original.close() == 0
        save(lab, backups)

    first_text, second_text = "first accounting answer", "second accounting answer"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *finish_turn(lab, first_text, usage=("usage-first", "usage-first-final")),
        *turn_steps(turn_id=SECOND_TURN, label="accounting-next"),
        *finish_turn(lab, second_text, turn_id=SECOND_TURN, usage=("usage-second", "usage-second")),
    ])
    candidate = serve_codex(lab)
    assert_frozen_answers(candidate)
    start = accepted(candidate.dispatch("codex", key="codex-migration"), "codex")
    first = delivered_answer(candidate, start, first_text)
    continued = accepted(candidate.call("followup", task_id=first["task_id"], instruction="continue",
                                        request_key="codex-migration-next"), "codex")
    second = delivered_answer(candidate, continued, second_text, native_turn=SECOND_TURN)
    ledger = report_usage(lab, first["task_id"])
    assert {row["turn_id"]: row["total_tokens"] for row in ledger["records"]} == {
        first["turn_id"]: 41_627, second["turn_id"]: 27_109,
    }
    assert candidate.close() == 0
    evidence = codex_evidence(lab)
    [(original_lock,)] = db_read(lab, "SELECT json_extract(head_json,'$.lock_identity') FROM codex_task")

    cold = lab.directory / "cold"
    with use_command(lab, legacy_command):
        original = lab.serve()
        assert_frozen_answers(original)
        assert {row["task_id"] for row in original.call("tasks", limit=32)["tasks"]} == (
            frozen_task_ids() | {head["task_id"] for head, _ in before}
        )
        after = write_legacy_rounds(lab, original, "after", 2)
        assert original.close() == 0
        restore(lab, save(lab, backups), cold, backups)

    for root in (lab.root, cold):
        lab.root = root
        candidate = serve_codex(lab)
        assert_frozen_answers(candidate)
        for head, text in [*before, *after, (first, first_text), (second, second_text)]:
            assert answer_text(candidate, head) == text
        replay = candidate.dispatch("codex", key="codex-migration")
        assert replay["replayed"] and replay["operation_id"] == first["operation_id"]
        assert candidate.close() == 0
        assert report_usage(lab, first["task_id"]) == ledger and codex_evidence(lab) == evidence
        assert db_read(lab, "PRAGMA user_version") == [(3,)]
        assert db_read(lab, "PRAGMA integrity_check") == [("ok",)]
        assert db_read(lab, "PRAGMA foreign_key_check") == []
        assert db_read(lab, """
            SELECT invocation_id,published_seq,input_sha256 FROM call_audit WHERE published_seq<=? ORDER BY published_seq
            """, (BASELINE["published_call_seq"],)) == baseline_audit

    [(rebound_lock,)] = db_read(lab, "SELECT json_extract(head_json,'$.lock_identity') FROM codex_task")
    old, new = json.loads(original_lock), json.loads(rebound_lock)
    assert new["token"] != old["token"]
    path = cold / "locks" / f"task-{first['task_id']}.lock"
    assert path.stat().st_ino == new["inode"] and path.read_text(encoding="ascii") == new["token"]
    assert len(lab.peers.received("codex", method="turn/start")) == 2
    assert lab.peers.events("codex", connection=2) == []
    assert sha256(ARCHIVE.read_bytes()).hexdigest() == BASELINE["archive_sha256"]


def partial_write_environment(lab):
    trace = lab.directory / "partial-write"
    trace.mkdir()
    plan = {
        "directory": str(trace), "database_uri": (lab.root / "store" / "state.sqlite3").as_uri(),
        "write": {"provider": "codex", "match": {"method": "turn/start"}, "mode": "partial", "prefix_bytes": 19},
    }
    env = {"PYTHONPATH": str(FIXTURES / "v024_faults"), "CHANCERY_V024_TRACE": json.dumps(plan)}
    return env, trace


def trace_event(directory, name):
    def rows():
        return [row for path in directory.glob("*.jsonl") for line in path.read_bytes().split(b"\n")[:-1]
                if (row := json.loads(line))["event"] == name]

    [row] = eventually(rows, bool)
    return row


def process_exited(pid):
    result = subprocess.run(["/bin/ps", "-p", str(pid), "-o", "stat="],
                            capture_output=True, text=True, timeout=2)
    return result.returncode == 1 or result.stdout.strip().startswith("Z")


@pytest.mark.parametrize(("cut", "write_status"), [
    ("before-write", "not_started"), ("partial", "unknown"),
    ("unbound", "written"), ("bound", "written"),
], ids=["before-write", "partial-write", "written-unbound", "bound-before-terminal"])
@pytest.mark.usefixtures("schema3_writer")
def test_codex_cold_restore_preserves_interrupted_original_action(lab, legacy_command, legacy_root, cut, write_status):
    env, trace = partial_write_environment(lab) if cut == "partial" else (None, None)
    gate = {"gate": "archive-cut", "fault": "paused-at-migration-cut"}
    plans = {
        "before-write": [gate],
        "partial": opening(lab),
        "unbound": [*opening(lab), turn_steps()[0], gate],
        "bound": [*opening(lab), *turn_steps(), gate],
    }
    lab.peers.plan("codex", plans[cut])
    owner = serve_codex(lab, env=env)
    receipt = accepted(owner.dispatch("codex", key="migration-cut"), "codex")
    if cut == "partial":
        outgoing = trace_event(trace, "before-write")
        (trace / "before-write.release").touch()
        witness = trace_event(trace, "write-fault")
        assert witness["written"] == len(bytes.fromhex(witness["prefix_hex"])) == 19
        assert witness["frame"] == outgoing["frame"]
    else:
        lab.peers.wait_gate("codex", "archive-cut")
    before = head_when(owner, receipt, lambda row: row["write_status"] == write_status
                       and (cut != "bound" or row["native_start_evidence"])
                       and (cut != "partial" or row["native_prompt_send_unknown"]))
    assert not before["prompt_terminal"]
    task_id = receipt["task_id"]
    [action] = details(owner, task_id, "actions")["actions"]
    native = lab.peers.events("codex")[0]
    assert native["event"] == "start" and owner.kill() < 0
    eventually(lambda: process_exited(native["pid"]), bool)

    cold = lab.directory / "cold"
    with use_command(lab, legacy_command):
        original = lab.serve()
        assert {row["task_id"] for row in original.call("tasks", limit=32)["tasks"]} == frozen_task_ids()
        assert original.close() == 0
        restore(lab, save(lab, legacy_root), cold, legacy_root)
    lab.root = cold
    running = frame("turn-started")["params"]["turn"]
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[running] if cut == "bound" else []]),
    ], connection=2)
    resumed = serve_codex(lab)
    after = head_when(resumed, receipt, lambda row: row.get("observation_end_basis"))
    assert ref(after) == ref(before) and not after["prompt_terminal"] and not after["final"]
    assert after["write_status"] == ("not_written" if cut == "before-write" else write_status)
    assert after["native_prompt_send_unknown"] is (cut in {"partial", "unbound"})
    assert after["native_start_evidence"] == before["native_start_evidence"]
    replay = resumed.dispatch("codex", key="migration-cut")
    assert replay["replayed"] and ref(replay) == ref(after)
    [saved] = details(resumed, task_id, "actions")["actions"]
    for key in ("action_id", "attempt_no", "target"):
        assert saved[key] == action[key]
    for key in ("write_ref", "write_receipt_ref"):
        assert saved["evidence"].get(key) == action["evidence"].get(key)
    assert resumed.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == int(cut in {"unbound", "bound"})
    assert lab.peers.received("codex", connection=2, method="turn/start") == []
    if cut in {"unbound", "bound"}:
        queries = lab.peers.received("codex", connection=2, method="thread/turns/list")
        assert queries and all(query["params"]["threadId"] == THREAD_ID for query in queries)


def cold_rebind_crash(lab, cut, task_id):
    fixture = lab.directory / "rebind-crash"
    fixture.mkdir()
    (fixture / "sitecustomize.py").write_text(dedent(f"""
        import os
        import sqlite3

        from chancery.state import codex_extension as extension

        cut = {cut!r}
        final_name = {f"task-{task_id}.lock"!r}
        lock_dir = {str(lab.root / "locks")!r}
        opened = set()
        original_open = extension._open_private
        original_write = os.write
        original_fsync = os.fsync
        original_link = os.link
        original_sync_dir = extension._sync_dir
        original_connect = sqlite3.connect

        def trip():
            os._exit(79)

        def open_file(path, flags):
            fd = original_open(path, flags)
            if str(path.parent) == lock_dir and flags & os.O_EXCL and (
                    path.name == final_name or path.name.startswith(".codex-rebind-")):
                opened.add(fd)
                if cut == "created":
                    trip()
            return fd

        def write_token(fd, token):
            if fd in opened and cut == "partial-token":
                original_write(fd, token[:5])
                trip()
            count = original_write(fd, token)
            if fd in opened and cut == "written-token":
                trip()
            return count

        def sync_token(fd):
            original_fsync(fd)
            if fd in opened and cut == "synced-token":
                trip()

        def publish_link(source, target, **kwargs):
            original_link(source, target, **kwargs)
            if (cut == "linked-with-staged-name" and str(target.parent) == lock_dir
                    and target.name == final_name and source.name.startswith(".codex-rebind-")):
                trip()

        def sync_dir(path):
            if opened and str(path) == lock_dir and cut == "installed-lock" and (path / final_name).exists():
                trip()
            original_sync_dir(path)

        class WitnessedConnection(sqlite3.Connection):
            updates_extension = False

            def execute(self, sql, parameters=()):
                result = super().execute(sql, parameters)
                if opened and " ".join(sql.split()).startswith("UPDATE codex_extension SET install_epoch="):
                    self.updates_extension = True
                return result

            def __exit__(self, kind, error, traceback):
                if self.updates_extension and kind is None and cut == "before-commit":
                    trip()
                result = super().__exit__(kind, error, traceback)
                if self.updates_extension and kind is None and cut == "after-commit":
                    trip()
                return result

        def connect(*args, **kwargs):
            kwargs.setdefault("factory", WitnessedConnection)
            return original_connect(*args, **kwargs)

        extension._open_private = open_file
        extension._sync_dir = sync_dir
        sqlite3.connect = connect
        os.write = write_token
        os.fsync = sync_token
        os.link = publish_link
    """), encoding="utf-8")
    return {"PYTHONPATH": str(fixture)}


@pytest.mark.parametrize("cut", [
    "created", "partial-token", "written-token", "synced-token", "linked-with-staged-name", "installed-lock",
    "before-commit", "after-commit",
])
@pytest.mark.parametrize("explicit_recover", [False, True], ids=["reopen", "recover-then-reopen"])
@pytest.mark.parametrize("compact_with", [None, "legacy", "candidate"], ids=["no-compact", "legacy-compact", "candidate-compact"])
def test_codex_cold_restore_recovers_interrupted_lock_install(
    lab, legacy_command, archive_directory, v025_command, monkeypatch, cut, explicit_recover, compact_with,
):
    # The v0.2.3 compactor only supports schema 3. Exercise the other lanes on schema 4.
    if compact_with == "legacy":
        monkeypatch.setattr(lab, "command", v025_command)
        restore_frozen_root(lab, legacy_command, archive_directory)
        archiver = legacy_command
    else:
        archiver = lab.command
    rounds = ((THREAD_ID, FINAL_TEXT), ("00000000-0000-7000-8000-000000000017", "Second saved Codex round"))
    for connection, (thread_id, text) in enumerate(rounds, 1):
        lab.peers.plan("codex", [
            *opening(lab, thread_id=thread_id), *history_steps(lab.workspace, thread_id=thread_id),
            *turn_steps(thread_id=thread_id), *finish_turn(lab, text, thread_id=thread_id),
        ], connection=connection)
    owner = serve_codex(lab)
    originals = []
    for index, (_, text) in enumerate(rounds, 1):
        key = f"cold-lock-round-{index}"
        receipt = accepted(owner.dispatch("codex", key=key), "codex")
        originals.append((key, delivered_answer(owner, receipt, text), text))
    assert owner.close() == 0
    evidence = codex_evidence(lab)
    actions = db_read(lab, "SELECT * FROM codex_action ORDER BY action_id")
    prior_owners = dict(db_read(lab, "SELECT task_id,owner_epoch FROM codex_task"))
    [(prior_epoch,)] = db_read(lab, "SELECT install_epoch FROM codex_extension")
    task_id = originals[0][1]["task_id"]
    cold = lab.directory / "lock-recovery"
    with use_command(lab, archiver):
        restore(lab, save(lab, archive_directory), cold, archive_directory)
    lab.root = cold

    crashed = serve_codex(lab, ready=False, env=cold_rebind_crash(lab, cut, task_id))
    assert crashed.process.wait(timeout=8) == 79, crashed.error_output()
    [epochs] = db_read(lab, "SELECT s.install_epoch,x.install_epoch FROM state_meta s CROSS JOIN codex_extension x")
    assert epochs == (prior_epoch + 1, prior_epoch + int(cut == "after-commit"))
    locks = cold / "locks"
    first_lock = locks / f"task-{task_id}.lock"
    published = first_lock.stat() if first_lock.exists() else None
    if cut == "linked-with-staged-name":
        [staged] = list(locks.glob(".codex-rebind-*"))
        assert published is not None and os.path.samestat(published, staged.stat())
        assert not (locks / f"task-{originals[1][1]['task_id']}.lock").exists()
    expected_epoch = epochs[0]
    if compact_with is not None:
        compact_runs = 2 if cut == "linked-with-staged-name" else 1
        with use_command(lab, legacy_command if compact_with == "legacy" else lab.command):
            for _ in range(compact_runs):
                compacted = cli(lab, "state", "compact", "--state-dir", cold, "--backup-dir", archive_directory)
                expected_epoch += 1
                assert compacted["status"] == "compacted"
                assert compacted["generation"]["install_epoch"] == expected_epoch
                assert db_read(lab, """
                    SELECT s.install_epoch,x.install_epoch FROM state_meta s CROSS JOIN codex_extension x
                """) == [(expected_epoch, epochs[1])]
    def assert_installation(extension_epoch):
        metadata = db_read(lab, """
            SELECT s.install_epoch,x.install_epoch,x.lock_device,x.lock_inode
            FROM state_meta s CROSS JOIN codex_extension x
        """)
        fixed_lock = (locks / "maintenance.lock").stat()
        assert metadata == [(expected_epoch, extension_epoch, fixed_lock.st_dev, fixed_lock.st_ino)]
        for saved_task, owner_epoch, lock_identity in db_read(lab, """
            SELECT task_id,owner_epoch,json_extract(head_json,'$.lock_identity') FROM codex_task
        """):
            assert owner_epoch == prior_owners[saved_task] + 1
            installed = json.loads(lock_identity)
            lock = locks / f"task-{saved_task}.lock"
            lock_stat = lock.stat()
            assert (lock_stat.st_dev, lock_stat.st_ino) == (installed["device"], installed["inode"])
            assert lock.read_text(encoding="ascii") == installed["token"]
            if saved_task == task_id and published is not None:
                assert os.path.samestat(published, lock_stat)
        assert not list(locks.glob(".codex-rebind-*"))
        assert not (cold / "maintenance.json").exists()
        assert codex_evidence(lab) == evidence
        assert db_read(lab, "SELECT * FROM codex_action ORDER BY action_id") == actions

    if explicit_recover:
        cli(lab, "state", "recover", "--state-dir", cold)
        # If the cold fix had already committed, later compact only advances
        # the common database generation. The task locks are already rebound.
        assert_installation(epochs[1] if cut == "after-commit" else expected_epoch)

    mcp = serve_codex(lab)
    for key, final, text in originals:
        assert answer_text(mcp, final) == text
        replay = mcp.dispatch("codex", key=key)
        assert replay["replayed"] and ref(head_when(mcp, replay, lambda row: row["final"])) == ref(final)
    if compact_with == "legacy":
        assert_frozen_answers(mcp)
    assert mcp.close() == 0
    assert_installation(expected_epoch)
    assert db_read(lab, "PRAGMA integrity_check") == [("ok",)]
    assert db_read(lab, "PRAGMA foreign_key_check") == []
    assert all(len(lab.peers.received("codex", connection=n, method="turn/start")) == 1 for n in (1, 2))
    assert lab.peers.events("codex", connection=3) == []


@pytest.mark.parametrize("cold_restore", [False, True], ids=["same-root", "legacy-cold-restore"])
def test_codex_normal_shutdown_keeps_unconfirmed_round_recoverable(
    lab, legacy_command, archive_directory, v025_command, monkeypatch, cold_restore,
):
    if cold_restore:
        monkeypatch.setattr(lab, "command", v025_command)
        restore_frozen_root(lab, legacy_command, archive_directory)
    lab.peers.plan("codex", [
        *opening(lab), *history_steps(lab.workspace), *turn_steps(), {"gate": "shutdown-before-native-stop"},
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex", key="incomplete-round"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    lab.peers.wait_gate("codex", "shutdown-before-native-stop")
    assert not original["prompt_terminal"] and original["write_status"] == "written"
    assert owner.close() == 0
    assert db_read(lab, "SELECT owner_id,active_operation_id FROM codex_task") == [(None, None)]
    if cold_restore:
        cold = lab.directory / "unconfirmed-cold"
        with use_command(lab, legacy_command):
            restore(lab, save(lab, archive_directory), cold, archive_directory)
        lab.root = cold

    text = "history confirms the original interrupted observation"

    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]}),
    ], connection=2)
    reader = serve_codex(lab)
    restored = delivered_answer(reader, receipt, text)
    assert ref(restored) == ref(original) and restored["native_start_evidence"] == original["native_start_evidence"]
    assert restored["write_status"] == "written"
    assert reader.close() == 0
    calls = lab.peers.received("codex", connection=2)
    assert {call["method"] for call in calls} == {
        "initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list",
    }
    assert len(lab.peers.received("codex", method="turn/start")) == 1

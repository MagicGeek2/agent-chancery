"""State backup and maintenance contracts exercised over the installed CLI."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from copy import copy
import fcntl
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile
from threading import Event
import time

import pytest

from peers.control import recorded_steps
from tests.contract.mcp_cases import plan_acp_resume


FAULTS = Path(__file__).resolve().parents[1] / "fixtures" / "maintenance_faults"
FIRST_PROMPT = (
    "Remember this verification code for later turns: CHANCERY_CEDAR_742. "
    "Reply only with CHANCERY_CEDAR_742. Do not use tools."
)
FOLLOWUP = (
    "Reply only with the exact verification code I asked you to remember, "
    "followed by one space and the word AGAIN. No tools."
)
STATUS_FACTS = (
    "task_id", "operation_id", "turn_id", "state", "prompt_terminal",
    "terminal_kind", "stop_reason", "final", "acceptance", "answer_characters",
)
PAGE_FACTS = (
    "task_id", "operation_id", "turn_id", "state", "source", "text", "eof",
    "total_characters", "snapshot_sha256",
)


def state(lab, command, *options, env=None):
    args = ("state", command, *map(str, options))
    if command != "verify":
        args += ("--state-dir", str(lab.root))
    return lab.cli(*args, **({"env": env} if env is not None else {}))


def success(result):
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def failure(result):
    assert result.returncode != 0, result.stdout
    assert result.stderr.strip(), "maintenance failure requires a user-visible diagnosis"
    assert "Traceback (most recent call last)" not in result.stderr, result.stderr


def string_values(value):
    if isinstance(value, dict):
        for entry in value.values():
            yield from string_values(entry)
    elif isinstance(value, list):
        for entry in value:
            yield from string_values(entry)
    elif isinstance(value, str):
        yield value


def backup_files(directory):
    return {path for path in directory.iterdir() if path.is_file()}


def new_backup(lab, command, directory, *args):
    directory.mkdir(mode=0o700, exist_ok=True)
    before = backup_files(directory)
    report = success(state(lab, command, "--backup-dir", directory, *args))
    created = backup_files(directory) - before
    assert len(created) == 1, (before, created, report)
    archive, = created
    paths = set(string_values(report))
    assert str(archive) in paths or archive.name in paths, report
    assert success(state(lab, "verify", "--backup", archive))["status"] == "verified"
    return report, archive


def facts(mcp, receipt, *, current=True):
    task = receipt["task_id"]
    page = mcp.call("result", task_id=task, turn_id=receipt["turn_id"])
    assert page["eof"]
    assert hashlib.sha256(page["text"].encode()).hexdigest() == page["snapshot_sha256"]
    answer = {key: page[key] for key in PAGE_FACTS}
    if not current:
        return answer
    head = mcp.call("status", task_id=task)
    return {key: head[key] for key in STATUS_FACTS}, answer


def terminal(mcp, receipt):
    deadline = time.monotonic() + 5
    revision = {}
    while True:
        remaining = max(0, deadline - time.monotonic())
        head = mcp.call("wait", task_id=receipt["task_id"], seconds=min(remaining, 2), **revision)
        assert "code" not in head, head
        if head.get("prompt_terminal") and head["operation_id"] == receipt["operation_id"]:
            assert head["turn_id"], head
            return head
        if remaining == 0:
            pytest.fail(f"original operation did not settle: {head!r}")
        revision = {"since_revision": head["revision"]}


def seed(lab, *, followup=False, provider="kimi"):
    original = recorded_steps(f"{provider}-new", workspace=lab.workspace, negotiate=True)
    lab.peers.plan(provider, original)
    if followup:
        session = next(step["recv"]["params"]["sessionId"] for step in original
                       if step.get("recv", {}).get("method") == "session/prompt")
        plan_acp_resume(lab, provider, session,
                        recorded_steps(f"{provider}-followup", workspace=lab.workspace))
    mcp = lab.serve()
    first = mcp.dispatch(provider, key=f"{provider}-first", instruction=FIRST_PROMPT)
    head = terminal(mcp, first)
    first = {**first, "turn_id": head["turn_id"]}
    assert "CHANCERY_CEDAR_742" in facts(mcp, first)[1]["text"]
    return mcp, first


def follow(mcp, receipt, *, key="follow"):
    next_receipt = mcp.call(
        "followup", task_id=receipt["task_id"], request_key=key, instruction=FOLLOWUP,
    )
    head = terminal(mcp, next_receipt)
    next_receipt = {**next_receipt, "turn_id": head["turn_id"]}
    assert "CHANCERY_CEDAR_742 AGAIN" in facts(mcp, next_receipt)[1]["text"]
    return next_receipt


@pytest.fixture
def archived_state(lab, tmp_path):
    mcp, receipt = seed(lab)
    expected = facts(mcp, receipt)
    mcp.close()
    _, archive = new_backup(lab, "backup", tmp_path / "backups")
    return archive, receipt, expected


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_compact_preserves_old_turn_and_dispatch_idempotency(lab, tmp_path, provider):
    mcp, first = seed(lab, followup=True, provider=provider)
    old = facts(mcp, first, current=False)
    latest = follow(mcp, first)
    before = facts(mcp, latest)
    mcp.close()

    directory = tmp_path / "maintenance-backups"
    lock = lab.root / "locks" / "maintenance.lock"
    lock_inode = lock.stat().st_ino
    report, archive = new_backup(lab, "compact", directory)
    assert report and archive.parent == directory
    assert lock.stat().st_ino == lock_inode
    assert not (lab.root / "maintenance.json").exists()

    reader = lab.serve()
    assert facts(reader, first, current=False) == old
    assert facts(reader, latest) == before
    retry = reader.dispatch(provider, key=f"{provider}-first", instruction=FIRST_PROMPT)
    assert retry["replayed"] is True
    for key in ("task_id", "operation_id", "turn_id"):
        assert retry[key] == first[key]
    assert facts(reader, latest) == before
    assert len(lab.peers.received(provider, connection=2, method="session/prompt")) == 1
    assert not lab.peers.events(provider, connection=3)


def test_backup_and_restore_roll_back_to_verified_cut_then_roll_forward(lab, tmp_path):
    mcp, first = seed(lab)
    before = facts(mcp, first)
    mcp.close()

    # Use two sessions in the same root so the older cut has a positive task
    # and an independently enumerated negative task after a restore.
    backups = tmp_path / "backups"
    _, old_backup = new_backup(lab, "backup", backups)
    old_digest = hashlib.sha256(old_backup.read_bytes()).digest()
    lab.peers.plan("dsh", recorded_steps("dsh-new", workspace=lab.workspace, negotiate=True))
    writer = lab.serve()
    after = writer.dispatch("dsh", key="later-task", instruction=FIRST_PROMPT)
    latest = terminal(writer, after)
    after = {**after, "turn_id": latest["turn_id"]}
    later = facts(writer, after)
    writer.close()

    _, rollback = new_backup(lab, "restore", backups, "--backup", old_backup)
    assert hashlib.sha256(old_backup.read_bytes()).digest() == old_digest
    restored = lab.serve()
    assert facts(restored, first) == before
    assert {row["task_id"] for row in restored.call("tasks")["tasks"]} == {first["task_id"]}
    restored.close()

    new_backup(lab, "restore", backups, "--backup", rollback)
    reader = lab.serve()
    assert facts(reader, first) == before
    assert facts(reader, after) == later
    assert {row["task_id"] for row in reader.call("tasks")["tasks"]} == {
        first["task_id"], after["task_id"],
    }


def mutant_archive(original, destination, mutation):
    if mutation in {"gzip-truncated", "gzip-bad-crc"}:
        raw = original.read_bytes()
        if mutation == "gzip-truncated":
            destination.write_bytes(raw[:-4])
        else:
            changed = bytearray(raw)
            changed[-8] ^= 0x80
            destination.write_bytes(changed)
        destination.chmod(0o600)
        return

    with tarfile.open(original, "r:gz") as source:
        rows = [(copy(member), source.extractfile(member).read() if member.isfile() else None)
                for member in source.getmembers()]
    data = next((member, raw) for member, raw in rows if Path(member.name).name == "state.sqlite3")
    member, raw = data
    if mutation == "additional-member":
        extra = tarfile.TarInfo("surprise.bin")
        extra.size = 1
        rows.append((extra, b"x"))
    elif mutation == "missing-member":
        rows.remove(data)
    elif mutation == "duplicate-member":
        rows.append(data)
    elif mutation == "bad-digest":
        rows[rows.index(data)] = (member, bytes([raw[0] ^ 0x01]) + raw[1:])
    elif mutation == "bad-size":
        shorter = copy(member)
        shorter.size = len(raw) - 1
        rows[rows.index(data)] = (shorter, raw[:-1])
    elif mutation in {"traversal", "absolute-path"}:
        extra = tarfile.TarInfo("../escaped.txt" if mutation == "traversal" else "/escaped.txt")
        extra.size = 1
        rows.append((extra, b"x"))
    elif mutation in {"symlink", "hardlink", "fifo"}:
        linked = copy(member)
        linked.type = {"symlink": tarfile.SYMTYPE, "hardlink": tarfile.LNKTYPE, "fifo": tarfile.FIFOTYPE}[mutation]
        linked.linkname = "../outside-original" if mutation != "fifo" else ""
        linked.size = 0
        rows[rows.index(data)] = (linked, None)
    else:
        raise AssertionError(mutation)

    with tarfile.open(destination, "w:gz") as target:
        for info, contents in rows:
            target.addfile(info, io.BytesIO(contents) if contents is not None else None)
    destination.chmod(0o600)


@pytest.mark.parametrize("mutation", [
    "additional-member", "missing-member", "duplicate-member", "bad-digest", "bad-size",
    "traversal", "absolute-path", "symlink", "hardlink", "fifo", "gzip-truncated", "gzip-bad-crc",
])
def test_verify_rejects_bad_member_sets_bytes_and_gzip_footer(lab, archived_state, tmp_path, mutation):
    original, _, _ = archived_state
    broken = tmp_path / f"{mutation}.tar.gz"
    mutant_archive(original, broken, mutation)
    failure(state(lab, "verify", "--backup", broken))
    assert success(state(lab, "verify", "--backup", original))["status"] == "verified"


def test_failed_restore_leaves_current_generation_and_external_input_intact(lab, archived_state, tmp_path):
    original, receipt, before = archived_state
    broken = tmp_path / "damaged.tar.gz"
    mutant_archive(original, broken, "gzip-bad-crc")
    supplied = broken.read_bytes()
    target = (lab.root / "store").stat().st_ino

    failure(state(lab, "restore", "--backup", broken, "--backup-dir", tmp_path / "restore-points"))

    assert broken.read_bytes() == supplied
    assert (lab.root / "store").stat().st_ino == target
    assert not (lab.root / "maintenance.json").exists()
    reader = lab.serve()
    assert facts(reader, receipt) == before


def test_verify_is_independent_but_maintenance_excludes_two_live_servers(lab, archived_state, tmp_path):
    archive, receipt, old = archived_state
    first, second = lab.serve(), lab.serve()
    directory = tmp_path / "compaction"
    directory.mkdir(mode=0o700)
    lock_path = lab.root / "locks" / "maintenance.lock"
    entered = Event()

    def compact():
        entered.set()
        return state(lab, "compact", "--backup-dir", directory)

    with ThreadPoolExecutor(max_workers=1) as pool:
        operation = pool.submit(compact)
        try:
            assert entered.wait(timeout=2)
            for live in (first, second):
                assert facts(live, receipt) == old
                with lock_path.open("rb") as lock:
                    with pytest.raises(BlockingIOError):
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                assert not backup_files(directory)
                assert success(state(lab, "verify", "--backup", archive))["status"] == "verified"
                if operation.done():
                    failure(operation.result())
                else:
                    try:
                        failure(operation.result(timeout=0.12))
                    except FutureTimeout:
                        pass
                live.close()
        finally:
            first.close()
            second.close()
        result = operation.result(timeout=8)
    if result.returncode:
        failure(result)
        success(state(lab, "compact", "--backup-dir", directory))
    assert len(backup_files(directory)) == 1
    assert facts(lab.serve(), receipt) == old


def test_backup_output_stays_outside_state_root_and_restore_input_outside_store(lab, archived_state):
    archive, receipt, old = archived_state
    inside = lab.root / "backups"
    for command in ("backup", "compact", "restore"):
        source = ("--backup", archive) if command == "restore" else ()
        result = state(lab, command, "--backup-dir", inside, *source)
        failure(result)
        assert "Choose a backup directory outside the state directory." in result.stderr
        assert not inside.exists()
    inside_backup = lab.root / "store" / "input.tar.gz"
    inside_backup.write_bytes(archive.read_bytes())
    inside_backup.chmod(0o600)
    try:
        failure(state(lab, "restore", "--backup", inside_backup))
        assert inside_backup.read_bytes() == archive.read_bytes()
    finally:
        inside_backup.unlink()
    assert facts(lab.serve(), receipt) == old


def fault_environment(lab, tmp_path, fault):
    witness = tmp_path / f"witness-{fault}"
    return witness, {
        "PYTHONPATH": str(FAULTS),
        "CHANCERY_TEST_MAINTENANCE_FAULT": fault,
        "CHANCERY_TEST_MAINTENANCE_ROOT": str(lab.root),
        "CHANCERY_TEST_MAINTENANCE_WITNESS": str(witness),
    }


@pytest.mark.parametrize("cut", ("prepared", "old-moved", "new-moved", "installed"))
def test_maintenance_cut_fixture_stops_at_actual_rename_and_directory_sync(lab, tmp_path, cut):
    witness, env = fault_environment(lab, tmp_path, cut)
    script = """
import json
import os
import sys
from pathlib import Path

root = Path(sys.argv[1])
root.mkdir()
for name in ("store", "staged"):
    (root / name).mkdir()
    (root / name / "content").write_text(name)
directory = os.open(root, os.O_RDONLY)
def mark(phase):
    path = root / "marker.tmp"
    path.write_text(json.dumps({"phase": phase}))
    os.replace(path, root / "maintenance.json")
    os.fsync(directory)
mark("prepared")
os.rename(root / "store", root / "rollback")
os.fsync(directory)
os.rename(root / "staged", root / "store")
os.fsync(directory)
mark("installed")
"""
    process = lab.start(sys.executable, "-c", script, str(lab.root), env=env)
    assert process.wait(timeout=4) == 93, process.stderr.read().decode()
    assert json.loads(witness.read_bytes())["cut"] == cut
    expected_phase = "installed" if cut == "installed" else "prepared"
    assert json.loads((lab.root / "maintenance.json").read_bytes())["phase"] == expected_phase
    store = lab.root / "store"
    if cut == "old-moved":
        assert not store.exists()
    else:
        expected_store = "store" if cut == "prepared" else "staged"
        assert (store / "content").read_text() == expected_store
    assert (lab.root / "rollback").exists() is (cut != "prepared")


def test_maintenance_space_fixture_reports_zero_on_both_stdlib_paths(lab, tmp_path):
    witness, env = fault_environment(lab, tmp_path, "zero-available")
    script = """
import os
import shutil
assert os.statvfs(".").f_bavail == 0
assert shutil.disk_usage(".").free == 0
"""
    process = lab.start(sys.executable, "-c", script, env=env)
    assert process.wait(timeout=4) == 0, process.stderr.read().decode()
    assert witness.exists()


@pytest.mark.parametrize("cut", ("prepared", "old-moved", "new-moved", "installed"))
def test_recover_after_restore_is_killed_at_durable_switch_boundaries(lab, archived_state, tmp_path, cut):
    archive, receipt, old = archived_state
    source_bytes = archive.read_bytes()
    lab.peers.plan("dsh", recorded_steps("dsh-new", workspace=lab.workspace, negotiate=True))
    writer = lab.serve()
    newer = writer.dispatch("dsh", key="after-backup", instruction=FIRST_PROMPT)
    latest = terminal(writer, newer)
    newer = {**newer, "turn_id": latest["turn_id"]}
    later = facts(writer, newer)
    writer.close()

    backup_dir = tmp_path / "rollbacks"
    backup_dir.mkdir(mode=0o700)
    witness, env = fault_environment(lab, tmp_path, cut)
    interrupted = state(lab, "restore", "--backup", archive, "--backup-dir", backup_dir, env=env)
    assert interrupted.returncode == 93, (interrupted.stdout, interrupted.stderr)
    marker = lab.root / "maintenance.json"
    assert json.loads(witness.read_bytes())["cut"] == cut
    assert marker.is_file()
    assert (lab.root / "store").is_dir() is (cut != "old-moved")
    rollback, = backup_files(backup_dir)
    rollback_bytes = rollback.read_bytes()
    assert success(state(lab, "verify", "--backup", rollback))["status"] == "verified"

    if cut == "old-moved":
        # Two ordinary starters both hitting an outstanding maintenance marker
        # must converge under the fixed lock before opening the live store.
        readers = [lab.serve(ready=False) for _ in range(2)]

        def initialize(peer):
            peer.start({"name": "maintenance-contract", "version": "0.0.0"}, "2024-11-05")

        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(initialize, readers))
    else:
        assert success(state(lab, "recover"))
        readers = [lab.serve()]
    observed = []
    for reader in readers:
        assert facts(reader, receipt) == old
        tasks = {row["task_id"] for row in reader.call("tasks")["tasks"]}
        assert tasks in ({receipt["task_id"]}, {receipt["task_id"], newer["task_id"]})
        if cut == "installed":
            assert newer["task_id"] not in tasks
        if newer["task_id"] in tasks:
            assert facts(reader, newer) == later
        observed.append(tasks)
        reader.close()
    assert all(tasks == observed[0] for tasks in observed)
    assert not marker.exists()
    assert archive.read_bytes() == source_bytes
    assert rollback.read_bytes() == rollback_bytes
    assert success(state(lab, "recover"))


def test_compact_reports_insufficient_space_before_switching_or_publishing_backup(lab, archived_state, tmp_path):
    _, receipt, before = archived_state
    witness, env = fault_environment(lab, tmp_path, "zero-available")
    directory = tmp_path / "low-space"
    directory.mkdir(mode=0o700)
    generation = (lab.root / "store").stat().st_ino

    result = state(lab, "compact", "--backup-dir", directory, env=env)

    assert witness.is_file(), (result.stdout, result.stderr)
    failure(result)
    assert any(word in result.stderr.lower() for word in ("space", "capacity", "enospc")), result.stderr
    assert not backup_files(directory)
    assert not (lab.root / "maintenance.json").exists()
    assert (lab.root / "store").stat().st_ino == generation
    assert facts(lab.serve(), receipt) == before


def test_recover_keeps_an_unclassifiable_marker_and_the_original_store(lab, archived_state):
    archive, _, _ = archived_state
    marker = lab.root / "maintenance.json"
    original = b'{"phase":"prepared","invalid_test_marker":true}\n'
    marker.write_bytes(original)
    marker.chmod(0o600)
    store = lab.root / "store"
    inode = store.stat().st_ino
    source_hash = hashlib.sha256(archive.read_bytes()).hexdigest()

    failure(state(lab, "recover"))

    assert marker.read_bytes() == original
    assert store.stat().st_ino == inode
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == source_hash
    assert success(state(lab, "verify", "--backup", archive))["status"] == "verified"

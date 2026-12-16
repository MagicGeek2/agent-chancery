"""Lease publication across a registry owner and independent readers."""

from dataclasses import asdict
import fcntl
import json
import os
from select import select
import signal
import subprocess
import sys

import pytest

from chancery.state import StateError
from chancery.state.modeb_locks import LeaseIdentity
from chancery.state.modeb_store import ModeBState
from tests.fixtures.modeb_tasks import recorded_task
from tests.unit.test_modeb_hosts import state


KEY = "agy-origin:fixture"
_PROBE = """
import json
from pathlib import Path
import sys
from chancery.state.modeb_locks import LeaseIdentity, LeaseRegistry
from chancery.state.modeb_schema import GenerationIdentity

root, generation, key, proof, compete = sys.argv[1:]
registry = LeaseRegistry(Path(root), GenerationIdentity(**json.loads(generation)))
path = registry._path("host", key)
record = path.read_bytes().hex() if path.exists() else None
proof = LeaseIdentity(**json.loads(proof))
matches = registry.host_lease_matches(key, proof)
acquired = None
if compete == "yes":
    worker = registry.try_acquire("host", key)
    acquired = worker is not None
    if worker is not None:
        worker.release()
print(json.dumps({"record": record, "matches": matches, "acquired": acquired}))
"""


def _probe(state, proof, *, compete=False):
    result = subprocess.run(
        [sys.executable, "-c", _PROBE, str(state.root), json.dumps(asdict(state.generation)), KEY,
         json.dumps(asdict(proof)), "yes" if compete else "no"],
        capture_output=True, text=True, check=True, timeout=5,
    )
    return json.loads(result.stdout)


def test_task_and_claim_can_be_reacquired_after_the_owner_process_is_killed(state):
    original = recorded_task(state, "lease-takeover", bind=False)
    program = """
import json
from dataclasses import asdict
import sys
from chancery.state.modeb_store import ModeBState

with ModeBState.open(sys.argv[1]) as state:
    with state.leases.try_claim(sys.argv[2], "first-owner") as claim:
        with state.leases.try_acquire("task", sys.argv[2], claim=claim) as lease:
            lease.verify()
            with state.write(task=sys.argv[2]) as tx:
                owner = tx.claim_owner(sys.argv[2], 0, lease=lease)
                assert owner.epoch == 1
            print(json.dumps(asdict(lease.identity)), flush=True)
            sys.stdin.readline()
"""
    registry = state.leases
    with subprocess.Popen([sys.executable, "-c", program, str(state.root), original.task_id], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as owner:
        try:
            assert select([owner.stdout], [], [], 5)[0]
            previous = LeaseIdentity(**json.loads(owner.stdout.readline()))
            assert registry.try_claim(original.task_id, "new-owner") is None
            assert registry.try_acquire("task", original.task_id) is None
        finally:
            owner.kill()
            assert owner.wait(timeout=5) == -signal.SIGKILL
    with registry.try_claim(original.task_id, "new-owner") as claim:
        with registry.try_acquire("task", original.task_id, claim=claim) as lease:
            lease.verify()
            assert lease.owner_id == "new-owner" and lease.identity.token != previous.token
            with state.write(task=original.task_id) as tx:
                assert tx.claim_owner(original.task_id, 1, lease=lease).epoch == 2
    with state.read() as db:
        assert tuple(db.execute("SELECT owner_id,owner_epoch FROM task WHERE task_id=?", (original.task_id,)).fetchone()) == (
            "new-owner", 2,
        )
        assert [row[0] for row in db.execute("SELECT operation_id FROM operation")] == [original.operation_id]


@pytest.mark.parametrize("stale", [False, True], ids=["fresh-name", "stale-name"])
def test_host_lease_publishes_only_locked_complete_inode(state, monkeypatch, stale):
    registry = state.leases
    path = registry._path("host", KEY)
    old_identity, previous_record = None, None
    if stale:
        with registry.try_acquire("host", KEY) as previous:
            old_identity = previous.identity
            previous_record = path.read_bytes().hex()
            with registry.registry_path.open("r+b") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                previous.release(defer_cleanup=True)

    writes = 0
    write = os.write

    def split_write(fd, raw):
        nonlocal writes
        writes += 1
        if writes != 1:
            return write(fd, raw)
        written = write(fd, raw[:7])
        info = os.fstat(fd)
        # Even if the reader's expected inode equals the new inode, the
        # incomplete record must still be unreachable at the canonical path.
        apparent_reuse = LeaseIdentity(info.st_dev, info.st_ino, "0" * 32)
        assert _probe(state, apparent_reuse) == {
            "record": previous_record, "matches": False, "acquired": None,
        }
        return written

    with monkeypatch.context() as patch:
        patch.setattr(os, "write", split_write)
        lease = registry.try_acquire("host", KEY)
    assert writes == 2 and lease is not None
    with lease:
        lease.verify()
        info = os.fstat(lease._fd)
        assert os.path.samestat(info, path.stat())
        assert (lease.identity.device, lease.identity.inode) == (info.st_dev, info.st_ino)
        proof = _probe(state, lease.identity, compete=True)
        assert proof == {"record": path.read_bytes().hex(), "matches": True, "acquired": False}
        if old_identity:
            assert not state.host_lease_matches(KEY, old_identity)
        assert set(registry.directory.iterdir()) == {registry.maintenance_path, registry.registry_path, path}
    assert set(registry.directory.iterdir()) == {registry.maintenance_path, registry.registry_path}


@pytest.mark.parametrize("failure", ["write", "sync", "replace"])
def test_lease_publication_failure_removes_unpublished_file(state, monkeypatch, failure):
    registry = state.leases

    def fail_io(*_):
        raise OSError("publication failed")

    with monkeypatch.context() as patch:
        if failure == "write":
            patch.setattr(os, "write", lambda *_: 0)
        else:
            patch.setattr(os, "fsync" if failure == "sync" else "replace", fail_io)
        with pytest.raises((StateError, OSError)):
            registry.try_acquire("host", KEY)
    assert set(registry.directory.iterdir()) == {registry.maintenance_path, registry.registry_path}
    with registry.try_acquire("host", KEY) as lease:
        assert state.host_lease_matches(KEY, lease.identity)


def test_reopen_reaps_temp_lease_after_interrupted_publisher(state):
    program = """
import json, os, sys
from pathlib import Path

from chancery.state.modeb_locks import LeaseRegistry
from chancery.state.modeb_schema import GenerationIdentity

root, generation, key = sys.argv[1:]
registry = LeaseRegistry(Path(root), GenerationIdentity(**json.loads(generation)))
os.replace = lambda *_: os._exit(27)
registry.try_acquire("host", key)
"""
    result = subprocess.run([sys.executable, "-c", program, str(state.root),
                             json.dumps(asdict(state.generation)), KEY], timeout=5, check=False)
    assert result.returncode == 27
    registry = state.leases
    [temp] = registry.directory.glob("*.tmp.*.lease")
    assert temp.stat().st_size > 0
    assert not registry._path("host", KEY).exists()
    with ModeBState.open(state.root) as reopened:
        assert not temp.exists()
        with reopened.leases.try_acquire("host", KEY) as lease:
            assert reopened.host_lease_matches(KEY, lease.identity)


def test_root_opens_scan_live_leases_under_shared_registry_guard_only(state, monkeypatch):
    from chancery.state import modeb_store

    registry = state.leases
    path = registry._path("task", KEY)
    checked = []
    original = modeb_store.check_private

    def inspect(info, entry, **options):
        original(info, entry, **options)
        if entry == path:
            # Lease release and replacement both require the exclusive guard.
            with registry.registry_path.open("r+b") as other:
                fcntl.flock(other, fcntl.LOCK_SH | fcntl.LOCK_NB)
            with registry.registry_path.open("r+b") as other, pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            checked.append(info.st_ino)
        elif entry == state.db_path:
            # Do not serialize database reads, schema checks or native I/O.
            with registry.registry_path.open("r+b") as other:
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)

    monkeypatch.setattr(modeb_store, "check_private", inspect)
    with registry.try_acquire("task", KEY) as lease, ModeBState.open(state.root):
        lease.verify()
        assert checked == [path.stat().st_ino] * 2


def test_root_scan_still_rejects_linked_leases_and_respects_nonblocking_open(state, tmp_path):
    from chancery.state import UnsafeStatePath
    from chancery.state.modeb_locks import LeaseBusy

    registry = state.leases
    with registry.try_acquire("task", KEY) as lease:
        other = tmp_path / "extra-link"
        other.hardlink_to(registry._path("task", KEY))
        try:
            with pytest.raises(UnsafeStatePath):
                ModeBState.open(state.root)
        finally:
            other.unlink()
        with registry.registry_path.open("r+b") as writer:
            fcntl.flock(writer, fcntl.LOCK_EX)
            with pytest.raises(LeaseBusy):
                ModeBState.open(state.root, timeout=0)
        lease.verify()

"""Verify task locks against the live mount and their recorded schema 4 identity."""

from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from chancery import state as state_module
from chancery.state import State, StateError, task_claims
from chancery.state.generation import verify_task_locks


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_task_lock_device_drift_keeps_the_recorded_identity_and_claim(tmp_path, monkeypatch, platform):
    monkeypatch.setattr(state_module, "sys", SimpleNamespace(platform=platform))
    with closing(State(tmp_path / "state")) as state:
        with closing(state.create_task_lock("task")) as fresh:
            identity = fresh.identity
        recorded = identity | {"device": identity["device"] + 1}
        if platform != "darwin":
            with pytest.raises(StateError, match="Task lock identity mismatch"):
                state.try_task_lock("task", recorded)
            with pytest.raises(StateError, match="Task lock identity mismatch"):
                verify_task_locks(state.root, {"task": recorded})
            return

        with closing(task_claims.reserve(state.root, "task", recorded, owner_id="owner")) as claim:
            guard = state.try_task_lock("task", recorded)
            assert guard is not None
            with closing(guard):
                verify_task_locks(state.root, {"task": recorded})
                assert guard.identity == recorded
                assert task_claims.held(state.root, "task", guard.identity) == {
                    "lock_identity": recorded, "claim_id": claim.claim_id, "owner_id": "owner",
                }
                assert state.try_task_lock("task", recorded) is None


@pytest.mark.parametrize("case", [
    "other-volume", "other-volume-and-device-drift", "inode", "token", "long-token", "replaced-path",
    "read-only", "symlink", "missing", "symlinked-directory",
])
def test_task_lock_device_drift_does_not_bypass_the_live_lock_checks(tmp_path, monkeypatch, case):
    monkeypatch.setattr(state_module, "sys", SimpleNamespace(platform="darwin"))
    with closing(State(tmp_path / "state")) as state:
        with closing(state.create_task_lock("task")) as fresh:
            identity = fresh.identity
        path = state.root / "locks" / "task-task.lock"
        recorded = identity | {"device": identity["device"] + 1}
        if case.startswith("other-volume"):
            lstat = Path.lstat

            def cross_volume(candidate):
                info = lstat(candidate)
                if candidate == state.root:
                    return SimpleNamespace(st_dev=info.st_dev + 2, st_mode=info.st_mode, st_uid=info.st_uid)
                return info

            monkeypatch.setattr(Path, "lstat", cross_volume)
            if case == "other-volume":
                recorded = identity  # A matching recorded device cannot override the live root check.
        elif case in {"inode", "replaced-path"}:
            replacement = path.with_suffix(".replacement")
            replacement.write_bytes(path.read_bytes())
            replacement.chmod(0o600)
            if case == "inode":
                replacement.replace(path)
            else:
                lstat = Path.lstat
                monkeypatch.setattr(Path, "lstat", lambda candidate: lstat(replacement if candidate == path else candidate))
        elif case == "token":
            original = path.read_bytes()
            path.write_bytes((b"1" if original[:1] == b"0" else b"0") + original[1:])
        elif case == "long-token":
            path.write_bytes(path.read_bytes() + b"0")
        elif case == "read-only":
            path.chmod(0o400)
        elif case == "symlink":
            path.symlink_to(path.rename(path.with_suffix(".old")).name)
        elif case == "symlinked-directory":
            locks = path.parent
            locks.symlink_to(locks.rename(locks.with_name("moved-locks")).name, target_is_directory=True)
        else:
            path.unlink()

        with pytest.raises(StateError, match="Task lock identity mismatch|Unsafe state path"):
            state.try_task_lock("task", recorded)
        with pytest.raises(StateError, match="Task lock identity mismatch|Unsafe state path"):
            verify_task_locks(state.root, {"task": recorded})

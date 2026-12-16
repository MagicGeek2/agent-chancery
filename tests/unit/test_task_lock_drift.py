"""Check mount, token and inode integrity on the current task lease."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from chancery.state import StateError
from chancery.state.generation import open_state


@pytest.mark.parametrize("field", ["device", "inode"])
def test_task_lock_device_drift_keeps_the_recorded_identity_and_claim(tmp_path, field):
    with open_state(tmp_path / "state") as state:
        with state.leases.try_claim("task", "owner") as claim:
            with state.leases.try_acquire("task", "task", claim=claim) as lease:
                identity = lease.identity
                changed = replace(identity, **{field: getattr(identity, field) + 1})
                assert state.active_lease_matches("task", "task", identity, claim_id=claim.claim_id)
                assert not state.active_lease_matches("task", "task", changed, claim_id=claim.claim_id)
                assert state.leases.try_acquire("task", "task") is None
                assert state.leases.try_claim("task", "another") is None
                lease.verify()


@pytest.mark.parametrize("case", [
    "other-volume", "other-volume-and-device-drift", "inode", "token", "long-token", "replaced-path",
    "read-only", "symlink", "missing", "symlinked-directory",
])
def test_task_lock_device_drift_does_not_bypass_the_live_lock_checks(tmp_path, monkeypatch, case):
    with open_state(tmp_path / "state") as state:
        lease = state.leases.try_acquire("task", "task", owner_id="owner")
        path = lease._path
        original = path.read_bytes()
        with monkeypatch.context() as patch:
            if case.startswith("other-volume"):
                lstat = Path.lstat
                def cross_volume(candidate):
                    info = lstat(candidate)
                    if candidate == path:
                        return SimpleNamespace(st_dev=info.st_dev + 1, st_ino=info.st_ino,
                                               st_mode=info.st_mode, st_uid=info.st_uid, st_nlink=info.st_nlink)
                    return info
                patch.setattr(Path, "lstat", cross_volume)
                if case.endswith("drift"):
                    patch.setattr(lease, "_identity", replace(lease.identity, device=lease.identity.device+1))
            elif case in ("token", "long-token"):
                path.write_bytes(b"x" * (10000 if case == "long-token" else len(original)))
            elif case == "read-only":
                path.chmod(0o400)
            elif case == "symlinked-directory":
                target = path.parent.rename(tmp_path / "moved")
                path.parent.symlink_to(target, target_is_directory=True)
            else:
                moved = path.rename(tmp_path / "old")
                if case == "symlink":
                    path.symlink_to(moved)
                elif case != "missing":
                    path.write_bytes(original if case == "inode" else b"replacement")
                    path.chmod(0o600)
            try:
                with pytest.raises((StateError, OSError)):
                    lease.verify()
                    state._verify_root()
            finally:
                lease._release_descriptor()
                import os
                os.close(lease._maintain)

"""Identify a task lock's live claimant across processes."""

import fcntl
import json
import os
from uuid import uuid4

from chancery.common import dumps
from . import StateError, _check_task_id, _flock_try, _open_private


class TaskClaim:
    def __init__(self, fd, claim_id):
        self._fd = fd
        self.claim_id = claim_id

    def close(self):
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None


def _path(root, task_id):
    _check_task_id(task_id)
    return root / "locks" / f"task-{task_id}.claim"


def reserve(root, task_id, lock_identity, *, owner_id):
    """Publish the next owner before it takes the task's original lock."""
    fd = _open_private(_path(root, task_id), os.O_RDWR | os.O_CREAT)
    claim = TaskClaim(fd, str(uuid4()))
    try:
        if not _flock_try(fd):
            claim.close()
            return None
        record = dumps({"lock_identity": lock_identity, "owner_id": owner_id, "claim_id": claim.claim_id}).encode()
        os.ftruncate(fd, 0)
        if os.pwrite(fd, record, 0) != len(record):
            raise StateError("Could not publish the task claim")
    except BaseException:
        claim.close()
        raise
    return claim


def held(root, task_id, lock_identity):
    """Read only a claim that is currently protected by the claim lock."""
    try:
        fd = _open_private(_path(root, task_id), os.O_RDONLY)
    except FileNotFoundError:
        return None
    try:
        # Concurrent readers must not look like a live exclusive claimant.
        if _flock_try(fd, fcntl.LOCK_SH):
            return None
        try:
            record = json.loads(os.pread(fd, 1024, 0))
        except (UnicodeError, ValueError):
            return None
        if (isinstance(record, dict) and record.get("lock_identity") == lock_identity
                and isinstance(record.get("owner_id"), str) and isinstance(record.get("claim_id"), str)):
            return record
    finally:
        os.close(fd)

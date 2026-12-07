"""Coordinate access to the policy attached to a state generation."""

from contextlib import contextmanager
import fcntl
from hashlib import sha256
import os
import tomllib
from uuid import uuid4

from . import StateError, _open_private, _sync_dir


POLICY = "policy.toml"
INITIAL_POLICY = b"""schema = 1

[permissions.codex]
allowed = ["native/native"]
default = "native/native"

[permissions.kimi]
default = "yolo"

[permissions.dsh]
default = "auto-approve"
"""

# Preserve the old template for exact revision checks on existing roots.
INITIAL_POLICY_WITH_AGY = INITIAL_POLICY + b"""
[permissions.agy]
default = "native"
"""


@contextmanager
def policy_lock(root, *, exclusive=False, read_only=False):
    flags = os.O_RDONLY if read_only else os.O_RDWR | os.O_CREAT
    try:
        fd = _open_private(root / "locks" / "policy.lock", flags)
    except FileNotFoundError:
        if not read_only:
            raise
        yield
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


def parse_policy(raw):
    try:
        policy = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise StateError("Policy is not complete valid UTF-8 TOML") from exc
    if type(policy.get("schema")) is not int or policy["schema"] != 1:
        raise StateError("Unsupported policy schema")
    delegation = policy.get("delegation", {})
    if not isinstance(delegation, dict):
        raise StateError("Policy delegation must be a table")
    limit = delegation.get("max_active")
    if limit is not None and (type(limit) is not int or limit < 0):
        raise StateError("Policy max_active must be a nonnegative integer")
    try:
        from chancery.policy.config import InvalidPolicy, parse_policy as validate
    except ModuleNotFoundError as exc:
        if exc.name != "chancery.policy":
            raise
    else:
        try:
            validate(raw)
        except InvalidPolicy as exc:
            raise StateError(str(exc)) from exc
    return policy


def read_policy(path):
    with os.fdopen(_open_private(path, os.O_RDONLY), "rb") as stream:
        data = stream.read()
    return data, sha256(data).hexdigest()


def write_policy(root, data):
    parse_policy(data)
    temporary = root / f".maintenance-{uuid4().hex}.policy"
    try:
        with os.fdopen(_open_private(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, root / POLICY)
        _sync_dir(root)
    finally:
        temporary.unlink(missing_ok=True)
    return sha256(data).hexdigest()

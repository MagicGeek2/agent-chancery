"""Read or publish one revision under the same lock used for admission."""

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
import fcntl
from hashlib import sha256
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from chancery.common import ToolError, utc_now
from chancery.features import agy_enabled
from chancery.state import _open_private, _sync_dir
from .config import INITIAL_POLICY, InvalidPolicy, Policy, parse_policy


@dataclass(frozen=True)
class PolicyFile:
    data: bytes
    revision: str
    modified_at: str


@dataclass(frozen=True)
class PolicySnapshot:
    document: Policy
    revision: str
    changed_at: str
    source: str


@contextmanager
def policy_lock(root, *, exclusive=False):
    fd = _open_private(Path(root) / "locks" / "policy.lock", os.O_RDWR | os.O_CREAT)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


def _read_file(root):
    try:
        fd = _open_private(Path(root) / "policy.toml", os.O_RDONLY)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        data = stream.read()
        modified = os.fstat(stream.fileno()).st_mtime
    return PolicyFile(data, sha256(data).hexdigest(), datetime.fromtimestamp(modified, UTC).isoformat())


def read_file(root):
    with policy_lock(root):
        return _read_file(root)


def _parsed_file(current, db=None):
    if current is None:
        raise ToolError("policy_unavailable", "policy.toml is missing. Restore the approved policy before admission.",
                        reason="policy_missing")
    try:
        config = parse_policy(current.data, include_agy=agy_enabled())
    except InvalidPolicy as exc:
        raise ToolError("policy_unavailable", str(exc), reason="policy_invalid") from exc
    publication = None if db is None else db.execute(
        "SELECT revision,changed_at,source FROM v026_policy_publication WHERE singleton=1",
    ).fetchone()
    if publication and publication[0] == current.revision:
        return PolicySnapshot(config, current.revision, publication[1], publication[2])
    source = "external_edit" if publication else "unverified"
    return PolicySnapshot(config, current.revision, current.modified_at, source)


def load_policy_snapshot(root, db=None):
    """Read one policy file revision without acquiring a lock or opening SQLite.

    Admission callers hold the policy lock. Setup previews read the file alone.
    """
    try:
        current = _read_file(root)
    except (OSError, RuntimeError) as exc:
        raise ToolError("policy_unavailable", "policy.toml could not be read safely.", reason="policy_unreadable") from exc
    return _parsed_file(current, db)


@contextmanager
def admission_policy(root):
    """Hold through the root write transaction for a new operation."""
    with policy_lock(root):
        yield load_policy_snapshot(root)


@contextmanager
def policy_read(state):
    """Read policy and admission facts while retaining their shared snapshot."""
    with policy_lock(state.root), state.read() as db:
        yield load_policy_snapshot(state.root, db), db


def policy_snapshot(state):
    with policy_read(state) as (snapshot, _):
        return snapshot


def _replace(root, data, expected_revision):
    root = Path(root)
    temporary = None
    try:
        with NamedTemporaryFile(dir=root, prefix=".maintenance-policy-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        previous = _read_file(root)
        if (previous.revision if previous else None) != expected_revision:
            raise InvalidPolicy("policy.toml changed since preview. Review the current policy and retry.")
        os.replace(temporary, root / "policy.toml")
        _sync_dir(root)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def initialize_policy(root, data=INITIAL_POLICY):
    """Install the first policy of a new root while the caller holds root exclusion."""
    parse_policy(data)
    with policy_lock(root, exclusive=True):
        _replace(root, data, None)
    return sha256(data).hexdigest()


def record_publication(db, revision, changed_at, source):
    db.execute("""INSERT INTO v026_policy_publication VALUES (1,?,?,?)
                  ON CONFLICT(singleton) DO UPDATE SET revision=excluded.revision,
                    changed_at=excluded.changed_at,source=excluded.source""", (revision, changed_at, source))


def publish_policy(state, data, *, expected_revision, source):
    config = parse_policy(data, include_agy=agy_enabled())
    revision = sha256(data).hexdigest()
    with policy_lock(state.root, exclusive=True):
        changed_at = utc_now()
        with state.write() as db:
            record_publication(db, revision, changed_at, source)
            _replace(state.root, data, expected_revision)
    return PolicySnapshot(config, revision, changed_at, source)

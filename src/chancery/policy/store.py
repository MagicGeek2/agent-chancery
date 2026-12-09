"""Read or publish one revision under the same lock used for admission."""

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
import time

from chancery.common import ToolError, utc_now
from chancery.state import StateError, _open_private, _sync_dir, _validated_root
from chancery.state.policy_file import policy_lock as _policy_lock
from .config import INITIAL_POLICY, InvalidPolicy, Policy, parse_policy


POLICY_LEASE = "policy"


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


def policy_lock(root, *, exclusive=False, read_only=False):
    return _policy_lock(Path(root), exclusive=exclusive, read_only=read_only)


@contextmanager
def modeb_policy_lock(state):
    deadline = time.monotonic() + 5
    while (lease := state.leases.try_acquire("policy", POLICY_LEASE)) is None:
        if time.monotonic() >= deadline:
            raise ToolError("busy", "The Mode B policy is busy")
        time.sleep(.01)
    with lease:
        yield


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
    with policy_lock(root, read_only=True):
        return _read_file(root)


def _parsed_file(current, db=None, *, modeb=False):
    if current is None:
        raise ToolError("policy_unavailable", "policy.toml is missing. Restore the approved policy before admission.",
                        reason="policy_missing")
    try:
        config = parse_policy(current.data)
    except InvalidPolicy as exc:
        raise ToolError("policy_unavailable", str(exc), reason="policy_invalid") from exc
    if modeb:
        from chancery.state.modeb_schema import read_meta

        published = read_meta(db, "policy", "current")
        if published is None:
            return PolicySnapshot(config, current.revision, current.modified_at, "unverified")
        if current.revision != published["sha256"]:
            raise ToolError("policy_unavailable", "policy.toml does not match the published revision.",
                            reason="policy_revision_mismatch")
        published_us = published.get("published_us")
        changed = (current.modified_at if published_us is None else
                   datetime.fromtimestamp(published_us / 1_000_000, UTC).isoformat(timespec="microseconds"))
        return PolicySnapshot(config, published["revision"], changed, "committed")
    publication = None if db is None else db.execute(
        "SELECT revision,changed_at,source FROM v026_policy_publication WHERE singleton=1",
    ).fetchone()
    if publication and publication[0] == current.revision:
        return PolicySnapshot(config, current.revision, publication[1], publication[2])
    source = "external_edit" if publication else "unverified"
    return PolicySnapshot(config, current.revision, current.modified_at, source)


def load_policy_snapshot(root, db=None, *, modeb=False):
    """Read one policy file revision without acquiring a lock or opening SQLite.

    Admission callers hold the policy lock. Setup previews read the file alone.
    """
    try:
        current = _read_file(root)
    except (OSError, RuntimeError) as exc:
        raise ToolError("policy_unavailable", "policy.toml could not be read safely.", reason="policy_unreadable") from exc
    return _parsed_file(current, db, modeb=modeb)


@contextmanager
def admission_policy(root):
    """Hold through the root write transaction for a new operation."""
    with policy_lock(root):
        yield load_policy_snapshot(root)


@contextmanager
def policy_read(state):
    """Read policy and admission facts while retaining their shared snapshot."""
    from chancery.state.modeb_store import ModeBState

    if isinstance(state, ModeBState):
        with state.read() as db:
            yield load_policy_snapshot(state.root, db, modeb=True), db
        return
    with policy_lock(state.root), state.read() as db:
        yield load_policy_snapshot(state.root, db), db


def policy_snapshot(state):
    with policy_read(state) as (snapshot, _):
        return snapshot


def inspect_policy(path):
    """Inspect an initialized root without opening a service or writing to the source."""
    from chancery.state.classify import LEGACY_FORMAT, MODEB_FORMAT, classify_snapshot
    from chancery.state.readonly import read_snapshot

    root = _validated_root(path)

    def read(db):
        generation = classify_snapshot(db)["generation_format"]
        if generation not in (LEGACY_FORMAT, MODEB_FORMAT):
            raise StateError("State schema requires an explicit state migrate into a new root")
        return load_policy_snapshot(root, db, modeb=generation == MODEB_FORMAT)

    with policy_lock(root, read_only=True):
        return root, read_snapshot(root, read, private=True, require_wal=True)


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
    from chancery.state.modeb_store import ModeBTransaction

    if isinstance(db, ModeBTransaction):
        published_us = round(datetime.fromisoformat(changed_at).timestamp() * 1_000_000)
        db.put_meta("policy", "current", {"v": 1, "revision": revision, "sha256": revision,
                                          "published_us": published_us})
        return
    db.execute("""INSERT INTO v026_policy_publication VALUES (1,?,?,?)
                  ON CONFLICT(singleton) DO UPDATE SET revision=excluded.revision,
                    changed_at=excluded.changed_at,source=excluded.source""", (revision, changed_at, source))


def publish_policy(state, data, *, expected_revision, source):
    """Publish after any launch or first byte already holding the shared policy lock."""
    from chancery.state.modeb_store import ModeBState

    config = parse_policy(data)
    revision = sha256(data).hexdigest()
    modeb = isinstance(state, ModeBState)
    lock = modeb_policy_lock(state) if modeb else policy_lock(state.root, exclusive=True)
    with lock:
        changed_at = datetime.now(UTC).isoformat(timespec="microseconds") if modeb else utc_now()
        with state.write() as db:
            record_publication(db, revision, changed_at, source)
            _replace(state.root, data, expected_revision)
    return PolicySnapshot(config, revision, changed_at, "committed" if modeb else source)

"""Read or publish one revision under the same lock used for admission."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
import fcntl
from hashlib import sha256
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
import time
import tomllib

from chancery.agents.models import model_catalog_path
from chancery.common import ToolError
from chancery.state import StateError, _flock_try, _open_private, _sync_dir, _validated_root
from chancery.state.modeb_locks import check_private
from chancery.state.modeb_schema import read_meta
from .errors import StaleRevision
from .config import InvalidPolicy, Policy, parse_policy, policy_writer_version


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
    changed_at: str | None
    source: str
    overrides: tuple[dict, ...] = ()
    catalog_path: Path | None = None


@contextmanager
def modeb_policy_lock(state):
    deadline = time.monotonic() + 5
    while (lease := state.leases.try_acquire("policy", POLICY_LEASE)) is None:
        if time.monotonic() >= deadline:
            raise ToolError("busy", "The Mode B policy is busy")
        time.sleep(.01)
    with lease:
        yield


@contextmanager
def _modeb_publication_lock(root, *, exclusive=False):
    # Mode B roots have no permanent policy lock file. The root inode stays
    # fixed across policy replacements and can be locked without creating one.
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        opened = os.fstat(fd)
        check_private(opened, root, directory=True)
        deadline = time.monotonic() + 5
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        while not _flock_try(fd, mode):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ToolError("busy", "The Mode B policy publication is busy", reason="busy")
            time.sleep(min(.01, remaining))
        if not os.path.samestat(opened, root.lstat()):
            raise StateError("Mode B state root changed while reading policy")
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
    root = Path(root)
    with _modeb_publication_lock(root):
        return _read_file(root)


def read_policy_writer_version(root):
    """Read diagnostic metadata from an atomic file snapshot without taking a state lock."""
    try:
        with os.fdopen(_open_private(Path(root) / "policy.toml", os.O_RDONLY), "rb") as stream:
            return policy_writer_version(tomllib.load(stream))
    except (OSError, RuntimeError, ValueError):
        return None


def _parsed_file(current, db):
    if current is None:
        raise ToolError("policy_unavailable", "policy.toml is missing. Restore the approved policy before admission.",
                        reason="policy_missing")
    published = read_meta(db, "policy", "current")
    if published is not None and current.revision != published["sha256"]:
        raise ToolError("policy_unavailable", "policy.toml does not match the published revision.",
                        reason="policy_revision_mismatch")
    try:
        config = parse_policy(current.data)
    except InvalidPolicy as exc:
        raise ToolError("policy_unavailable", str(exc), reason="policy_invalid", **exc.details) from exc
    if published is None:
        return PolicySnapshot(config, current.revision, current.modified_at, "unverified")
    published_us = published.get("published_us")
    changed = (current.modified_at if published_us is None else
               datetime.fromtimestamp(published_us / 1_000_000, UTC).isoformat(timespec="microseconds"))
    return PolicySnapshot(config, published["revision"], changed, "committed")


def load_policy_snapshot(root, db):
    """Read one policy file revision within the caller's database snapshot."""
    try:
        current = _read_file(root)
    except (OSError, RuntimeError) as exc:
        raise ToolError("policy_unavailable", "policy.toml could not be read safely.", reason="policy_unreadable") from exc
    return replace(_parsed_file(current, db), catalog_path=model_catalog_path(root))


@contextmanager
def policy_read(state):
    """Read policy and admission facts while retaining their shared snapshot."""
    with ExitStack() as scope:
        with _modeb_publication_lock(state.root):
            db = scope.enter_context(state.read())
            snapshot = load_policy_snapshot(state.root, db)
        yield snapshot, db


def policy_snapshot(state):
    with policy_read(state) as (snapshot, _):
        return snapshot


def inspect_policy_state(path, project):
    """Materialize a projection of the policy file and one fixed database cut."""
    from chancery.state.classify import MODEB_FORMAT, classify_snapshot
    from chancery.state.readonly import read_snapshot

    root = _validated_root(path)

    def read(db):
        if classify_snapshot(db)["kind"] != MODEB_FORMAT:
            raise StateError(f"This command requires {MODEB_FORMAT}.")
        return project(load_policy_snapshot(root, db), db)

    with _modeb_publication_lock(root):
        return read_snapshot(root, read, private=True, require_wal=True)


def inspect_policy(path):
    """Inspect an initialized root without opening a service or writing to the source."""
    return _validated_root(path), inspect_policy_state(path, lambda snapshot, db: snapshot)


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
            raise StaleRevision()
        os.replace(temporary, root / "policy.toml")
        _sync_dir(root)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def publish_policy(state, data, *, expected_revision, source):
    """Publish after any launch or first byte already holding the shared policy lock."""
    config = parse_policy(data)
    revision = sha256(data).hexdigest()
    with _modeb_publication(state):
        now = datetime.now(UTC)
        with state.write() as tx:
            # Older registries lack the declaration flag. Capture the outgoing
            # policy as well, even when the first edit after upgrade removes it.
            policies = [config]
            previous = _read_file(state.root)
            published = read_meta(tx._db, "policy", "current")
            if previous and (published is None or previous.revision == published["sha256"]):
                try:
                    policies.append(parse_policy(previous.data))
                except InvalidPolicy:
                    pass  # Allow replacement of an invalid policy.
            defaults = {sub.provider for policy in policies for tag, sub in policy.subscriptions.items()
                        if tag == f"{sub.provider}-default"}
            if defaults:
                from chancery.agents.subscription_tags import remember_declared_default

                for provider in defaults:
                    remember_declared_default(tx, provider, round(now.timestamp() * 1_000_000))
            tx.put_meta("policy", "current", {"v": 1, "revision": revision, "sha256": revision,
                                              "published_us": round(now.timestamp() * 1_000_000)})
            _replace(state.root, data, expected_revision)
    return PolicySnapshot(config, revision, now.isoformat(timespec="microseconds"), "committed")


@contextmanager
def _modeb_publication(state):
    with modeb_policy_lock(state), _modeb_publication_lock(state.root, exclusive=True):
        yield

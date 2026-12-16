"""Recognize state roots before the installed commands write to them."""

import json
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import sqlite3
import stat

import pytest

from chancery import __version__
from chancery.state.classify import MODEB_FORMAT, classify_root
from conftest import TESTS
from contract.test_maintenance import seed


INITIALIZE = {
    "jsonrpc": "2.0", "id": 1, "method": "initialize",
    "params": {"protocolVersion": "2024-11-05", "capabilities": {},
               "clientInfo": {"name": "state-root-contract", "version": "1"}},
}
NOT_STATE_ROOT = "Unrecognized state directory."
STARTUP_STATE_ERROR = "chancery: Could not open the state database during startup: "
EMPTY_ROOT_HINT = "Use a new empty directory."
PRIVATE_ROOT_HINT = "Use a new private empty directory."
THREAD = "1ee78ad8-01fc-44bf-b3fb-823368bb6617"


def _snapshot(root):
    """Record file digests, directory entries, symlink targets, size, mode and modification time."""
    info = root.lstat()
    if stat.S_ISLNK(info.st_mode):
        contents = root.readlink()
    elif stat.S_ISDIR(info.st_mode):
        contents = {entry.name: _snapshot(entry) for entry in root.iterdir()}
    else:
        contents = sha256(root.read_bytes()).hexdigest()
    return info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, contents


def _private_file(path, contents):
    path.write_bytes(contents)
    path.chmod(0o600)


def _old_store(root):
    store = root / "store-v2"
    store.mkdir(mode=0o700)
    _private_file(store / "tasks.sqlite3", b"synthetic old state\x00\xff")


def _serve(lab, root):
    return lab.cli("serve", "--state-dir", root,
                   "--kimi-binary", TESTS / "peers" / "kimi", "--dsh-binary", TESTS / "peers" / "dsh",
                   "--dsh-home", lab.env["DSH_HOME"], input=json.dumps(INITIALIZE) + "\n")


def _rejected(result, error=f"chancery: {NOT_STATE_ROOT}", hint=EMPTY_ROOT_HINT):
    assert result.returncode == 1, (result.stdout, result.stderr)
    assert result.stdout == ""
    assert result.stderr.startswith(error), result.stderr
    assert hint in result.stderr, result.stderr


@pytest.mark.parametrize("layout", ("empty", "new", "locks-only"))
def test_serve_opens_empty_new_and_partial_roots(default_lab, layout):
    lab = default_lab
    if layout == "new":
        assert lab.serve().close() == 0
    else:
        lab.root.mkdir(mode=0o700)
        if layout == "locks-only":
            (lab.root / "locks").mkdir(mode=0o700)
    mcp = lab.serve()
    assert mcp.greeting["serverInfo"]["version"] == __version__
    assert mcp.call("tasks")["tasks"] == []
    assert mcp.close() == 0
    assert (lab.root / "store/state.sqlite3").is_file()
    assert classify_root(lab.root).generation_format == MODEB_FORMAT


def test_used_root_reopens_with_original_task(lab):
    mcp, receipt = seed(lab, provider="dsh")
    task_id, turn_id = receipt["task_id"], receipt["turn_id"]
    original = mcp.call("result", task_id=task_id, turn_id=turn_id)
    assert original["eof"] and original["text"]
    assert mcp.close() == 0

    mcp = lab.serve()
    assert {task["task_id"] for task in mcp.call("tasks")["tasks"]} == {task_id}
    reopened = mcp.call("result", task_id=task_id, turn_id=turn_id)
    assert reopened["text"] == original["text"]
    assert mcp.close() == 0


@pytest.mark.parametrize("layout", (
    "old", "old-parent", "unrelated", "store-only", "maintenance-only", "nonempty-locks", "symlink", "public-root",
))
def test_serve_rejects_non_state_roots_without_changing_them(lab, layout):
    root = lab.root
    unsafe_path = f"{STARTUP_STATE_ERROR}Unsafe state path: {root.name}."
    if layout == "symlink":
        target = lab.directory / "real"
        assert lab.serve(root=target).close() == 0
        root.symlink_to(target, target_is_directory=True)
        before = (_snapshot(root), _snapshot(target))
        _rejected(_serve(lab, root), error=unsafe_path, hint=PRIVATE_ROOT_HINT)
        assert (_snapshot(root), _snapshot(target)) == before
        return

    root.mkdir(mode=0o700)
    if layout in ("old", "public-root"):
        _old_store(root)
    elif layout == "old-parent":
        for provider in ("kimi", "dsh"):
            old = root / provider
            old.mkdir(mode=0o700)
            _old_store(old)
    elif layout in ("store-only", "nonempty-locks"):
        directory = root / ("store" if layout == "store-only" else "locks")
        directory.mkdir(mode=0o700)
        _private_file(directory / "notes.txt", b"keep\x00\xff")
    elif layout == "maintenance-only":
        _private_file(root / ".maintenance-notes", b"keep\x00\xff")
    else:
        _private_file(root / "existing.bin", b"keep\x00\xff")
    if layout == "public-root":
        root.chmod(0o755)
    before = _snapshot(root)
    result = _serve(lab, root)
    if layout == "public-root":
        _rejected(result, error=unsafe_path, hint=PRIVATE_ROOT_HINT)
    else:
        _rejected(result, error=f"{STARTUP_STATE_ERROR}{NOT_STATE_ROOT}")
    assert _snapshot(root) == before


def test_watch_hook_rejects_old_root_without_changes(lab):
    lab.root.mkdir(mode=0o700)
    _old_store(lab.root)
    response = {"claude_wakeup": {"ticket": "offline-ticket", "invocation_id": "offline-invocation"}}
    payload = {
        "hook_event_name": "PostToolUse", "session_id": THREAD, "tool_use_id": "offline-tool-use",
        "tool_name": "mcp__agent_chancery__dispatch",
        "tool_response": [{"type": "text", "text": json.dumps(response)}],
    }
    before = _snapshot(lab.root)
    _rejected(lab.cli("hook", "watch", "--state-dir", lab.root, input=payload, timeout=2))
    assert _snapshot(lab.root) == before


def test_restore_refuses_archive_only_target(lab):
    assert lab.serve().close() == 0
    backup = lab.cli("state", "backup", "--state-dir", lab.root)
    assert backup.returncode == 0, backup.stderr
    source = Path(json.loads(backup.stdout)["backup"])
    target = lab.directory / "recovery"
    target.mkdir(mode=0o700)
    inside = target / source.name
    _private_file(inside, source.read_bytes())

    before = _snapshot(target)
    result = lab.cli("state", "restore", "--state-dir", target, "--backup", inside)
    _rejected(result, hint="Move the backup outside the target directory")
    assert "choose another empty directory as the restore target" in result.stderr
    assert _snapshot(target) == before

@pytest.mark.parametrize("command", [
    ("serve",), ("setup", "--client", "codex", "--dry-run"), ("ps",), ("review",),
    ("usage", "report"), ("policy", "show"), ("policy", "edit"),
    ("state", "read", "--task-id", "original-task", "--turn-id", "original-turn"),
    ("agents", "list"), ("hook", "codex"), ("hook", "watch", "--service", "agent_chancery"),
    ("hook", "watch", "--ticket", "offline-ticket"),
    ("state", "init"), ("state", "compact"), ("state", "backup"), ("state", "recover"), ("agents", "probe"),
])
def test_schema_four_refused_before_any_writes(lab, command):
    root = lab.root
    root.mkdir(mode=0o700)
    (root / "locks").mkdir(mode=0o700)
    (root / "locks/maintenance.lock").touch(mode=0o600)
    (root / "store").mkdir(mode=0o700)
    database = root / "store/state.sqlite3"
    database.touch(mode=0o600)
    hook = {"hook_event_name": "Stop", "session_id": THREAD, "stop_hook_active": False, "turn_id": "offline-turn"}
    editor = lab.directory / "editor-called"
    env = {"VISUAL": "", "EDITOR": "/bin/sh -c 'touch \"$CHANCERY_TEST_EDITOR_MARKER\"'",
           "CHANCERY_TEST_EDITOR_MARKER": str(editor)}
    with closing(sqlite3.connect(database)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("PRAGMA application_id=0x43484E43")
        db.execute("PRAGMA user_version=4")
        db.execute("CREATE TABLE original(payload TEXT)")
        assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (0, 0, 0)
        with db:
            db.execute("INSERT INTO original VALUES('committed only in the live WAL')")
        for suffix in ("-wal", "-shm"):
            assert database.with_name(database.name + suffix).stat().st_size > 0
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)) as main_only:
            assert main_only.execute("SELECT * FROM original").fetchall() == []
        assert db.execute("SELECT * FROM original").fetchall() == [("committed only in the live WAL",)]
        before = _snapshot(root)
        result = lab.cli(*command, "--state-dir", root, input=hook if command[0] == "hook" else "", env=env)
        assert result.returncode != 0, (result.stdout, result.stderr)
        message = result.stderr + result.stdout
        assert "Unsupported state schema 4." in message and "mode-b/1" in message and "In-place migration" in message
        assert not editor.exists()
        assert _snapshot(root) == before

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import json
import os
import random
import shlex
import signal
import sqlite3
import stat
import subprocess
import sys
from threading import Event, Lock, get_ident
from uuid import uuid4

import pytest

from chancery.cli import main
from chancery.common import ToolError
from chancery.policy import store as policy_store
from chancery.state import ModeBState
from chancery.state import modeb_store
from chancery.state.generation import open_state
from chancery.state.modeb_projection import ModeBProjection
from chancery.state.modeb_schema import read_meta, write_meta
from chancery.state.modeb_store import (
    AdmissionKey, AuditCall, CapacityLimits, ModeBError, NativeBinding, ProviderLimit, RecipientProof,
    ReserveRequest, Subscription, TerminalEvidence, UsageUnit, WriteEvidence, prepare_answer, resolve_ref,
)


@pytest.fixture
def state(tmp_path):
    with ModeBState.initialize(tmp_path / "root") as state:
        yield state


def request(key="dispatch"):
    return ReserveRequest(AdmissionKey("kimi", "dispatch", key, sha256(key.encode()).hexdigest(), 1),
                          "workspace", "project", "prompt")


def test_unactivated_offline_copy_remains_read_only(state):
    cut = {"v": 1, "lineage": {"activation": "offline_prepared"}}
    with state.write(notify=False) as tx:
        write_meta(tx._db, "generation", "cut", cut)
    with pytest.raises(ModeBError, match="awaits activation") as blocked:
        state.admission_store.reserve(request())
    assert blocked.value.code == "offline_prepared"
    with state.read() as db:
        assert read_meta(db, "generation", "cut") == cut
        assert db.execute("SELECT count(*) FROM operation").fetchone()[0] == 0


def test_modeb_policy_cli_publication_and_backup(tmp_path, monkeypatch, capsys):
    root = tmp_path / "mode-b"
    with open_state(root):
        pass
    policy = root / "policy.toml"
    argv = ["policy", "--state-dir", str(root)]

    def files():
        return {p.relative_to(root): (p.read_bytes(), p.stat().st_mtime_ns)
                for p in root.rglob("*") if p.is_file()}

    def show():
        before = files()
        assert main([*argv, "show"]) == 0
        result = json.loads(capsys.readouterr().out)
        assert result["revision"] == sha256(policy.read_bytes()).hexdigest()
        assert result["source"] == "committed" and files() == before
        return result

    original = show()
    editor = tmp_path / "editor.py"
    editor.write_text(
        "from pathlib import Path\nimport sys\np = Path(sys.argv[1])\n"
        "p.write_text(p.read_text().replace('\"read-only/never\"]', "
        "'\"read-only/never\", \"read-only/untrusted\"]'))\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("VISUAL", shlex.join([sys.executable, str(editor)]))
    monkeypatch.setattr("builtins.input", lambda _: "no")
    assert main([*argv, "edit"]) == 0
    assert "+allowed = " in capsys.readouterr().out
    assert show() == original
    monkeypatch.setattr("builtins.input", lambda _: "yes")
    assert main([*argv, "edit"]) == 0
    assert "+allowed = " in capsys.readouterr().out
    edited = show()
    assert edited["revision"] != original["revision"]
    assert edited["permissions"]["codex"]["allowed"] == ["native/native", "read-only/never", "read-only/untrusted"]

    assert main([*argv, "default", "codex", "read-only/never"]) == 0
    default = json.loads(capsys.readouterr().out)
    assert default == show() and default["revision"] != edited["revision"]
    assert default["permissions"]["codex"]["default"] == "read-only/never"
    assert main([*argv, "posture", "codex", "conserve"]) == 0
    assert '+tier = "conserve"' in capsys.readouterr().out
    assert show() == default
    for command in (["posture", "codex", "conserve"], ["budget", "codex", "--max-runs-5h", "2"],
                    ["concurrency", "--max-open", "5"]):
        assert main([*argv, *command, "--apply"]) == 0
        assert json.loads(capsys.readouterr().out) == show()

    with ModeBState.open(root) as state:
        with state.read() as db:
            published = read_meta(db, "policy", "current")
        assert published["revision"] == published["sha256"] == sha256(policy.read_bytes()).hexdigest()
        assert type(published["published_us"]) is int
        with state.write() as tx:
            tx.put_meta("collector", "config", {"v": 1, "enabled": True})
        assert state.db_path.with_name(state.db_path.name + "-wal").stat().st_size > 0
        hot = show()
    assert hot["delegation"]["posture"]["codex"]["tier"] == "conserve"
    assert hot["delegation"]["budget"]["codex"]["max_runs_5h"] == 2
    assert hot["delegation"]["concurrency"]["max_open"] == 5
    assert {item.name for item in (root / "locks").iterdir()} == {"maintenance.lock", "registry.lock"}
    assert main(["state", "backup", "--state-dir", str(root)]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "backed_up"


def test_modeb_policy_reads_wait_for_file_and_database_publication(state, monkeypatch):
    original = policy_store.publish_policy(state, b"schema=1\n", expected_revision=None, source="policy_edit")
    changed = b"schema=1\n[delegation]\nmax_active=2\n"
    replaced, commit, waiting = Event(), Event(), Event()
    readers = set()
    gate = Lock()
    replace_file, flock = policy_store._replace, policy_store._flock_try
    root_inode = state.root.stat()

    def pause_after_replace(*args):
        replace_file(*args)
        replaced.set()
        assert commit.wait(5)

    def observed_lock(fd, mode):
        acquired = flock(fd, mode)
        if not acquired and os.path.samestat(os.fstat(fd), root_inode):
            with gate:
                readers.add(get_ident())
                if len(readers) == 3:
                    waiting.set()
        return acquired

    monkeypatch.setattr(policy_store, "_replace", pause_after_replace)
    monkeypatch.setattr(policy_store, "_flock_try", observed_lock)
    with ThreadPoolExecutor(max_workers=4) as threads:
        publish = threads.submit(policy_store.publish_policy, state, changed,
                                 expected_revision=original.revision, source="policy_edit")
        try:
            assert replaced.wait(3)
            assert (state.root / "policy.toml").read_bytes() == changed
            with state.read() as db:
                assert read_meta(db, "policy", "current")["revision"] == original.revision
            policy = threads.submit(policy_store.policy_snapshot, state)
            inspect = threads.submit(policy_store.inspect_policy, state.root)
            file = threads.submit(policy_store.read_file, state.root)
            assert waiting.wait(3)
            assert not any(future.done() for future in (policy, inspect, file))
        finally:
            commit.set()
        published = publish.result(3)
        assert policy.result(3) == published
        assert inspect.result(3) == (state.root, published)
        assert file.result(3).revision == published.revision
    assert {path.name for path in (state.root / "locks").iterdir()} == {"maintenance.lock", "registry.lock"}


def test_modeb_policy_read_keeps_the_matching_admission_snapshot(state):
    first = policy_store.publish_policy(state, b"schema=1\n", expected_revision=None, source="policy_edit")
    with policy_store.policy_read(state) as (snapshot, db):
        second = policy_store.publish_policy(state, b"schema=1\n# next\n",
                                             expected_revision=first.revision, source="policy_edit")
        assert first == snapshot and first != second
        assert read_meta(db, "policy", "current")["revision"] == first.revision
    assert policy_store.policy_snapshot(state) == second


def test_modeb_result_pages_for_an_unbound_operation(state):
    ref = state.admission_store.reserve(request()).ref
    projection = ModeBProjection(state)
    resource = projection.result(ref.task_id, "resource")
    assert resource["operation_id"] == ref.operation_id and resource["turn_id"] is None
    assert json.loads(resource["text"]) == {"attached": False, "native_session_id": None, "attachment": None}
    page = projection.result(ref.task_id, "stderr", limit=8)
    rest = projection.result(ref.task_id, "stderr", offset=page["next_offset"], snapshot_sha256=page["snapshot_sha256"])
    assert not page["eof"] and rest["eof"]
    assert json.loads(page["text"] + rest["text"]) == {"tail": "", "observation": "unknown"}
    with pytest.raises(ToolError) as error:
        projection.result(ref.task_id, "stderr", offset=8, snapshot_sha256="0" * 64)
    assert error.value.code == "snapshot_changed"


def bound(state, lease, op, native=None):
    if native is None:
        native = NativeBinding("home", "session", "native-conn", 1, 1, 7)
    with state.write(task=op.task_id) as tx:
        tx.claim_owner(op.task_id, 0, lease=lease)
        ref = tx.bind_turn(op, native, {}, lease=lease)
    return ref, native


def test_schema_and_reopen(state):
    with state.read() as db:
        assert dict(db.execute("SELECT type,count(*) FROM sqlite_schema GROUP BY type")) == {"table": 12, "index": 25}
        assert db.execute("PRAGMA application_id").fetchone()[0] == 0x43484D42
        assert db.execute("PRAGMA user_version").fetchone()[0] == 1
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        with pytest.raises(sqlite3.OperationalError):
            db.execute("DELETE FROM state_meta")
        with pytest.raises(ValueError):
            read_meta(db, "host", "arbitrary")
    with ModeBState.open(state.root) as reopened:
        assert reopened.generation == state.generation


def test_reserve_concurrent_and_lock_reclamation(state):
    with ThreadPoolExecutor(8) as pool:
        records = list(pool.map(lambda _: state.admission_store.reserve(request()), range(16)))
        assert sum(not record.replayed for record in records) == 1
        assert len({record.ref for record in records}) == 1
        with pytest.raises(ModeBError, match="different prompt"):
            state.admission_store.reserve(replace(request(), prompt="changed"))

        def lease_task(index):
            op = state.admission_store.reserve(request(str(index))).ref
            with state.leases.try_claim(op.task_id, str(index)) as claim:
                with state.leases.try_acquire("task", op.task_id, claim=claim) as lease:
                    with state.write(task=op.task_id) as tx:
                        tx.claim_owner(op.task_id, 0, lease=lease)

        list(pool.map(lease_task, range(100)))
    assert sorted(p.name for p in (state.root / "locks").iterdir()) == ["maintenance.lock", "registry.lock"]


def test_action_takeover_after_sigkill(state):
    op = state.admission_store.reserve(request()).ref
    child_code = """
import sys, time
from chancery.state import ModeBState
from chancery.state.modeb_store import Ref
state = ModeBState.open(sys.argv[1])
op = Ref(sys.argv[2], sys.argv[3], None, 'kimi')
claim = state.leases.try_claim(op.task_id, 'original')
lease = state.leases.try_acquire('task', op.task_id, claim=claim)
with state.write() as tx:
    tx.claim_owner(op.task_id, 0, lease=lease)
    action = tx.begin_action(op, 'prompt', 'prompt', 'a'*64, lease=lease, intent={})
    assert tx.arm(action, lease=lease).may_send
print('first-write-barrier', flush=True)
time.sleep(30)
"""
    child = subprocess.Popen([sys.executable, "-c", child_code, str(state.root), op.task_id, op.operation_id],
                             stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == "first-write-barrier"
        assert state.leases.try_acquire("task", op.task_id, owner_id="replacement") is None
    finally:
        child.kill()
        assert child.wait(timeout=5) == -signal.SIGKILL
        child.stdout.close()
    with state.leases.try_claim(op.task_id, "replacement") as claim:
        with state.leases.try_acquire("task", op.task_id, claim=claim) as lease:
            with state.write() as tx:
                tx.claim_owner(op.task_id, 1, lease=lease)
                action = tx.begin_action(op, "prompt", "prompt", "a" * 64, lease=lease, intent={})
                assert action.phase == "unknown"
                assert not tx.arm(action, lease=lease).may_send
            with pytest.raises(ModeBError, match="different parameters"):
                with state.write() as tx:
                    tx.begin_action(op, "prompt", "duplicate", "a" * 64, lease=lease, intent={})
            with pytest.raises(ModeBError, match="zero-effect"):
                with state.write() as tx:
                    tx.release_capacity(op, basis="not_sent")
    assert state.admission_store.capacity().uncertain == 1
    assert len(list((state.root / "locks").iterdir())) == 2


def test_answer_and_usage(state):
    op = state.admission_store.reserve(request()).ref
    with state.leases.try_acquire("task", op.task_id, owner_id="owner") as lease:
        ref, native = bound(state, lease, op)
        assert prepare_answer("短🙂").codec == "utf8"
        with state.write() as tx:
            tx.publish_answer(ref, "短🙂", final=False)
        partial = state.read_answer_page(ref)
        text = "中文🙂abc🤖\n" * 7000
        answer = prepare_answer(text)
        assert answer.codec == "zlib-seek-v1"
        with state.write() as tx:
            tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "native"}), answer=answer)
        with pytest.raises(ModeBError) as changed:
            state.read_answer_page(ref, snapshot_sha256=partial.snapshot_sha256)
        assert changed.value.code == "snapshot_changed"
        assert changed.value.current_sha256 == answer.sha256
        rng, offset, parts = random.Random(42), 0, []
        while offset < len(text):
            page = state.read_answer_page(ref, offset, rng.randint(1, 16000), answer.sha256)
            parts.append(page.text)
            offset = page.next_offset
        assert "".join(parts).encode() == text.encode()
        with state.write() as tx:
            assert not tx.publish_answer(ref, answer)
            unit = UsageUnit("usage", "zero", "unit", "native", "settled", 1, {"total": 41627}, ref=ref)
            assert tx.apply_usage(unit).contribution == {"total": 41627}
            first = replace(unit, unit_key="first", counts={"total": 80}, cumulative_key="session")
            next_ = replace(first, unit_key="next", counts={"total": 105})
            assert tx.apply_usage(first).contribution == {"total": 80}
            assert tx.apply_usage(next_).contribution == {"total": 25}
            assert not tx.apply_usage(next_).applied
            assert tx.apply_usage(replace(next_, unit_key="rollback", counts={"total": 90})).state == "conflict"


def test_notification_backfill_recovery_and_consumption(state):
    op = state.admission_store.reserve(request()).ref
    host_session = str(uuid4())
    notifications = state.notification_store
    with state.write() as tx:
        notifications.publish_event(tx, op, "completed", "1", {})
        tx.insert_call_audit(AuditCall("origin", "conn", "dispatch", ref=op))
        ticket = notifications.subscribe(tx, Subscription(op, "origin", "conn", "codex", "recipient", "session",
                                                           session=host_session))
    notice, = notifications.list_pending(ticket=ticket)
    recipient = RecipientProof("codex", "conn", host_session)
    key = f"delivery:{notice.notification_id}"
    with state.leases.try_acquire("host", key) as lease:
        with state.write() as tx:
            assert notifications.claim_delivery(tx, notice.notification_id, recipient, lease=lease)
            assert notifications.claim_delivery(tx, notice.notification_id, recipient, lease=lease) is None
    with state.leases.try_acquire("host", key) as lease:
        with state.write() as tx:
            assert notifications.recover_delivery(tx, notice.notification_id, lease=lease)
            assert notifications.claim_delivery(tx, notice.notification_id, recipient, lease=lease) is None
    assert notifications.list_pending()[0].state == "delivery_unknown"
    with state.write() as tx:
        tx.insert_call_audit(AuditCall("read", "conn", "result", "host_proof", op))
        tx.publish_call_audit("read", {
            "client_info": {"name": "codex-mcp-client"}, "client_meta": {"threadId": host_session},
            "host_observations": [[ticket, "completed", "1"]], "frame_bytes": 16, "bytes_written": 16, "flushed": True,
        })
        assert notifications.consume(tx, notice.notification_id, recipient, invocation_id="read")
    assert not notifications.list_pending()


PERMISSION_METHOD = "session/request_permission"


def wire(message):
    return (json.dumps({"jsonrpc": "2.0", **message}, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def original_request(document, *, rpc=7):
    return wire({"id": rpc, "method": PERMISSION_METHOD, "params": document["request"]["params"]})


def original_reply(rpc=7):
    return wire({"id": rpc, "result": {"outcome": {"outcome": "selected", "optionId": "allow"}}})


def record_permission(tx, ref, native, document, *, rpc=7, seq=8, request_id=None):
    return tx.record_interaction(
        ref, part="request", conn=native.connection_id, body=original_request(document, rpc=rpc),
        method=PERMISSION_METHOD, rpc=rpc, seq=seq, generation=1, request_id=request_id,
        binding={"kind": "permission", "tool_call_id": "tool-1", "native_record_ref": "callback:8"},
    )


def record_update(tx, ref, document, seq):
    binding = document["binding"]
    data = {"sessionUpdate": "tool_call_update", "toolCallId": binding["tool_call_id"], "title": f"原件 {seq}"}
    item = {key: binding[key] for key in ("task_id", "operation_id", "turn_id", "session_id", "connection_id")}
    item.update(observed_sequence=seq, native_record_ref=f"update:{seq}", data=data)
    update = tx.record_interaction(
        ref, part="update", conn=binding["connection_id"],
        body=wire({"method": "session/update", "params": {"sessionId": binding["session_id"], "update": data}}),
        seq=seq, generation=1, request_id=binding["request_id"], part_key=f"update-{seq}",
        binding={"kind": "permission", "tool_call_id": binding["tool_call_id"], "native_record_ref": f"update:{seq}"},
    )
    return update, item


@pytest.fixture
def permission(state):
    op = state.admission_store.reserve(request()).ref
    with state.leases.try_claim(op.task_id, "owner") as claim:
        with state.leases.try_acquire("task", op.task_id, claim=claim) as lease:
            ref, native = bound(state, lease, op)
            scope = {
                "task_id": ref.task_id, "operation_id": ref.operation_id, "turn_id": ref.turn_id,
                "session_id": native.session_id, "connection_id": native.connection_id,
            }
            params = {
                "sessionId": native.session_id, "toolCall": {"toolCallId": "tool-1", "title": "读取原件 📄"},
                "options": [{"optionId": "allow", "kind": "allow_once", "name": "Allow"}],
            }
            document = {
                "representation": "raw_updates",
                "binding": {**scope, "request_id": "review-request", "native_request_id": 7,
                            "tool_call_id": "tool-1", "request_native_record_ref": "callback:8"},
                "request": {**scope, "request_id": "review-request", "native_request_id": 7, "kind": "permission",
                            "method": PERMISSION_METHOD, "origin": "native_callback", "native_record_ref": "callback:8",
                            "observed_sequence": 8, "params": params},
                "updates": [], "update_count": 0, "first_ref": None, "last_ref": None,
            }
            with state.write() as tx:
                record_permission(tx, ref, native, document, request_id="review-request")
                _, original_update = record_update(tx, ref, document, 3)
            document.update(updates=[original_update], update_count=1, first_ref="update:3", last_ref="update:3")
            yield ref, native, lease, claim, document


def freeze(state, ref, document):
    with state.write() as tx:
        return tx.freeze_review(ref, document["binding"]["request_id"], document, generation=1, latest_frontier=8)


def capacity_row(state, ref):
    with state.read() as db:
        return db.execute("""
            SELECT c.* FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?
        """, (ref.operation_id,)).fetchone()


def test_permission_snapshot_preserves_original_bytes_and_publishes_after_retention(state, permission):
    ref, native, lease, _, document = permission
    raw = (json.dumps(document, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    sha = sha256(raw).hexdigest()
    with state.write(task=ref) as tx:
        review = tx.freeze_review(ref, "review-request", raw, generation=1, latest_frontier=8)
        assert review.source_sha == sha
        assert review.file_rel == f"permissions/review-request/{sha}.json"
        path = state.store / review.file_rel
        assert path.read_bytes() == raw
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert list(path.parent.iterdir()) == [path]
        with state.read() as db:
            assert db.execute("SELECT count(*) FROM interaction WHERE part='snapshot'").fetchone()[0] == 0
    with state.read() as db:
        snapshot, = db.execute("SELECT * FROM interaction WHERE part='snapshot'")
        assert (snapshot["body"], snapshot["sha"].hex(), snapshot["file_rel"]) == (None, sha, review.file_rel)
        stored, = db.execute("SELECT * FROM interaction WHERE part='request'")
        assert stored["body"] == original_request(document)
        assert stored["sha"] == sha256(stored["body"]).digest()
        revision = resolve_ref(db, ref).revision
    with state.write(task=ref, expected_revision=revision) as tx:
        assert tx.freeze_review(ref, "review-request", raw, generation=1, latest_frontier=8) == review
    with state.write(task=ref, expected_revision=revision) as tx:
        reply = tx.begin_reply(review, original_reply(), lease=lease)
    with state.write(task=ref, epoch=native.owner_epoch) as tx:
        assert tx.arm(reply, lease=lease).may_send
    with state.read() as db:
        saved, = db.execute("SELECT * FROM interaction WHERE part='reply'")
        assert (saved["parent"], saved["conn"], saved["body"], saved["sha"]) == (
            stored["id"], native.connection_id, original_reply(), sha256(original_reply()).digest(),
        )


def test_failed_directory_fsync_leaves_no_review_until_retry(state, permission, monkeypatch):
    ref, _, _, _, document = permission
    sync = modeb_store._sync_dir

    def broken_sync(path):
        if path.name == "review-request":
            raise OSError("simulated directory fsync failure")
        sync(path)

    with monkeypatch.context() as fault:
        fault.setattr(modeb_store, "_sync_dir", broken_sync)
        with pytest.raises(OSError, match="directory fsync failure"):
            freeze(state, ref, document)
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM interaction WHERE part='snapshot'").fetchone()[0] == 0
    retained, = (state.store / "permissions" / "review-request").iterdir()
    inode = retained.stat().st_ino
    review = freeze(state, ref, document)
    assert retained == state.store / review.file_rel
    assert retained.stat().st_ino == inode
    assert sha256(retained.read_bytes()).hexdigest() == review.source_sha
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM interaction WHERE part='snapshot'").fetchone()[0] == 1


@pytest.mark.parametrize(("field", "value", "code"), [
    ("review_sha", "0" * 64, "invalid_scope"),
    ("source_sha", "0" * 64, "invalid_scope"),
    ("generation", 2, "stale"),
    ("latest_frontier", 9, "stale"),
    ("file_rel", "permissions/other/original.json", "invalid_scope"),
])
def test_begin_reply_rejects_mismatched_review(state, permission, field, value, code):
    ref, _, lease, _, document = permission
    review = freeze(state, ref, document)
    changes = {field: value}
    if field == "source_sha":
        changes["file_rel"] = f"permissions/{review.request_id}/{value}.json"
    with state.read() as db:
        revision = resolve_ref(db, ref).revision
    with pytest.raises(ModeBError) as error, state.write() as tx:
        tx.begin_reply(replace(review, **changes), original_reply(), lease=lease)
    assert error.value.code == code
    with state.read() as db:
        assert resolve_ref(db, ref).revision == revision
        assert db.execute("SELECT count(*) FROM action WHERE kind='reply'").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM interaction WHERE part='reply'").fetchone()[0] == 0


@pytest.mark.parametrize("at_arm", [False, True], ids=["begin-reply", "arm"])
@pytest.mark.parametrize("damage", ["missing", "changed", "hardlink", "advanced", "late-earlier-update"])
def test_permission_rechecks_the_original_at_each_barrier(state, permission, at_arm, damage):
    ref, _, lease, _, document = permission
    review = freeze(state, ref, document)
    if at_arm:
        with state.write() as tx:
            action = tx.begin_reply(review, original_reply(), lease=lease)
    path = state.store / review.file_rel
    if damage == "missing":
        path.unlink()
    elif damage == "changed":
        path.write_bytes(path.read_bytes() + b" ")
    elif damage == "hardlink":
        os.link(path, state.root.parent / "unindexed-link")
    else:
        with state.write() as tx:
            record_update(tx, ref, document, 11 if damage == "advanced" else 5)
    with state.read() as db:
        revision = resolve_ref(db, ref).revision
    with pytest.raises(ModeBError) as error, state.write() as tx:
        if at_arm:
            tx.arm(action, lease=lease)
        else:
            tx.begin_reply(review, original_reply(), lease=lease)
    assert error.value.code == ("invalid_scope" if damage in ("missing", "changed", "hardlink") else "stale")
    with state.read() as db:
        assert resolve_ref(db, ref).revision == revision
        assert [tuple(row) for row in db.execute("SELECT phase,attempt FROM action WHERE kind='reply'")] == (
            [("intent", 0)] if at_arm else []
        )


@pytest.mark.parametrize("part", ["request", "update"])
def test_freeze_review_rejects_changed_original_payload_with_same_native_scope(state, permission, part):
    ref, _, _, _, document = permission
    forged = deepcopy(document)
    if part == "request":
        forged["request"]["params"]["toolCall"]["title"] = "different request"
    else:
        forged["updates"][0]["data"]["title"] = "different update"
    with pytest.raises(ModeBError) as error, state.write() as tx:
        tx.freeze_review(ref, "review-request", forged, generation=1, latest_frontier=8)
    assert error.value.code == "invalid_scope"
    assert list((state.store / "permissions").iterdir()) == []


def test_native_request_replay_is_byte_exact_and_rpc_types_are_distinct(state, permission):
    ref, native, _, _, document = permission
    with state.read() as db:
        before = resolve_ref(db, ref).revision
    with state.write(notify=False) as tx:
        replayed = record_permission(tx, ref, native, document, seq=12)
        assert (replayed.request_id, replayed.seq, replayed.sha256) == (
            "review-request", 8, sha256(original_request(document)).hexdigest(),
        )
    with state.read() as db:
        assert resolve_ref(db, ref).revision == before
    changed = deepcopy(document)
    changed["request"]["params"]["toolCall"]["title"] = "另一份原件"
    with pytest.raises(ModeBError) as error, state.write() as tx:
        record_permission(tx, ref, native, changed)
    assert error.value.code == "conflict"
    with state.write() as tx:
        distinct = record_permission(tx, ref, native, document, rpc="7", seq=13)
        assert distinct.request_id != replayed.request_id
    with state.read() as db:
        assert [tuple(row) for row in db.execute("SELECT rpc,seq FROM interaction WHERE part='request' ORDER BY seq")] == [
            ("7", 8), ('"7"', 13),
        ]


def test_interaction_resolution_is_scoped_and_only_clears_its_own_pause(state, permission):
    ref, native, lease, _, document = permission
    review = freeze(state, ref, document)
    with state.write() as tx:
        other = record_permission(tx, ref, native, document, rpc="other", seq=13)
        assert tx.pause_capacity(ref, review.request_id, 1, lease=lease, kind="permission")
        assert tx.resolve_interaction(ref, other.request_id, 1, state="resolved", reason="native_request_resolved",
                                      lease=lease)
    assert state.admission_store.capacity().waiting == 1
    with pytest.raises(ModeBError, match="generation"), state.write() as tx:
        tx.resolve_interaction(ref, review.request_id, 2, state="resolved", reason="native_request_resolved", lease=lease)
    with state.write() as tx:
        assert tx.resolve_interaction(ref, review.request_id, 1, state="resolved", reason="native_request_resolved",
                                      lease=lease)
        assert not tx.resolve_interaction(ref, review.request_id, 1, state="resolved", reason="native_request_resolved",
                                          lease=lease)
    with state.read() as db:
        assert set(db.execute("SELECT state FROM interaction WHERE part='request'").fetchone()) == {"resolved"}
    assert state.admission_store.capacity().waiting == 0
    with pytest.raises(ModeBError, match="generation or received frontier"), state.write() as tx:
        tx.begin_reply(review, original_reply(), lease=lease)


@pytest.mark.parametrize("legacy_close_head", [False, True])
def test_native_close_commit_fences_followup_and_prepared_action_at_store(state, legacy_close_head):
    original = replace(request(), key=AdmissionKey("dsh", "dispatch", "dispatch", "a" * 64, 1))
    op = state.admission_store.reserve(original).ref
    with state.leases.try_acquire("task", op.task_id, owner_id="owner") as lease:
        ref, native = bound(state, lease, op)
        with state.write(task=ref) as tx:
            tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "fixture"}))
            configured = tx.begin_action(ref, "configure", "before-close", "b" * 64, lease=lease, intent={})
            close = tx.begin_action(ref, "close", "close", "c" * 64, lease=lease, intent={})
            armed = tx.arm(close, lease=lease).action
            sent = tx.record_write(armed, WriteEvidence("sent", 42, "transport"), lease=lease)
            tx.record_write(sent, WriteEvidence("confirmed", 42, "session_close_response", native_confirmed=True),
                            lease=lease)
            assert json.loads(tx._db.execute("SELECT head FROM task").fetchone()[0])["closed"] is True
        if legacy_close_head:
            with state.write() as tx:
                tx._db.execute("UPDATE task SET head=json_remove(head,'$.closed')")
        followup = replace(original, key=AdmissionKey("dsh", "followup", "after-close", "d" * 64, 1), task_id=ref.task_id)
        with pytest.raises(ModeBError, match="close barrier"):
            state.admission_store.reserve(followup)
        with pytest.raises(ModeBError, match="close barrier"), state.write() as tx:
            tx.arm(configured, lease=lease)
        with state.read() as db:
            assert db.execute("SELECT count(*) FROM operation").fetchone()[0] == 1
            assert db.execute("SELECT attempt FROM action WHERE action_id=?", (configured.action_id,)).fetchone()[0] == 0


def test_pause_still_counts_as_open_and_requires_the_exact_live_claim(state, permission):
    ref, _, lease, claim, _ = permission
    limits = CapacityLimits(max_open=1, max_active=1, providers=(ProviderLimit("kimi", 1),))
    with pytest.raises(ModeBError) as mismatch, state.write() as tx:
        tx.pause_capacity(ref, "review-request", 1, lease=lease, kind="question")
    assert mismatch.value.code == "invalid_scope"
    with state.write() as tx:
        assert tx.pause_capacity(ref, "review-request", 1, lease=lease, kind="permission")
    snapshot = state.admission_store.capacity(limits=limits)
    assert (snapshot.open, snapshot.active, snapshot.waiting, snapshot.available) == (1, 0, 1, 1)
    pool = next(pool for pool in snapshot.providers if pool.provider == "kimi")
    assert (pool.open, pool.active, pool.waiting, pool.blocked_by) == (1, 0, 1, ("open",))
    with pytest.raises(ModeBError) as full:
        state.admission_store.reserve(replace(request("blocked"), limits=limits))
    assert full.value.code == "capacity_reached"
    claim.close()
    with state.leases.try_claim(ref.task_id, claim.owner_id, claim_id=claim.claim_id) as replacement:
        assert replacement.identity != claim.identity
        assert not state.active_lease_matches("task", ref.task_id, lease.identity,
                                              owner_id=claim.owner_id, claim_id=claim.claim_id)
        snapshot = state.admission_store.capacity(limits=limits)
        assert (snapshot.open, snapshot.active, snapshot.waiting) == (1, 1, 0)
        with pytest.raises(ModeBError) as stale, state.write() as tx:
            tx.begin_action(ref, "cancel", "cancel", "a" * 64, lease=lease, intent={})
        assert stale.value.code == "stale"


@pytest.mark.parametrize(("transition", "state_name", "resume_reason"), [
    ("owner", "held", "owner_changed"),
    ("reply", "held", "reply"),
    ("prompt-unknown", "held_unknown", "send_unknown"),
    ("cancel-unknown", "held", "send_unknown"),
    ("native-terminal", "released", "native_terminal"),
    ("not-sent", "released", "not_sent"),
])
def test_pause_is_cleared_in_the_same_transaction(state, permission, transition, state_name, resume_reason):
    ref, native, lease, claim, document = permission
    review = freeze(state, ref, document) if transition == "reply" else None
    if transition in ("prompt-unknown", "cancel-unknown", "not-sent"):
        kind = "cancel" if transition == "cancel-unknown" else "prompt"
        with state.write() as tx:
            intent = tx.begin_action(ref, kind, "action", "a" * 64, lease=lease, intent={})
            armed = tx.arm(intent, lease=lease).action
        if transition == "not-sent":
            with state.write() as tx:
                tx.record_write(armed, WriteEvidence("not_sent", 0, "guard_refused", zero_effect=True), lease=lease)
    with state.write() as tx:
        assert tx.pause_capacity(ref, "review-request", 1, lease=lease, kind="permission")
    assert state.admission_store.capacity().waiting == 1
    with state.read() as db:
        revision = resolve_ref(db, ref).revision
    if transition == "owner":
        lease.close()
        claim.close()
        with state.leases.try_claim(ref.task_id, "new-owner") as new_claim:
            with state.leases.try_acquire("task", ref.task_id, claim=new_claim) as new_lease:
                with state.write(task=ref, epoch=1, expected_revision=revision) as tx:
                    assert tx.claim_owner(ref.task_id, 1, lease=new_lease).epoch == 2
                    assert capacity_row(state, ref)["pause"] is not None
    else:
        with state.write(task=ref, epoch=1, expected_revision=revision) as tx:
            if transition == "reply":
                tx.begin_reply(review, original_reply(), lease=lease)
            elif transition.endswith("-unknown"):
                tx.record_write(armed, WriteEvidence("unknown", 2, "short_write"), lease=lease)
            elif transition == "native-terminal":
                tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "native"}))
            else:
                assert tx.release_capacity(ref, basis="not_sent")
            assert capacity_row(state, ref)["pause"] is not None
    row = capacity_row(state, ref)
    assert (row["state"], row["pause"], row["resume_reason"]) == (state_name, None, resume_reason)
    with state.read() as db:
        assert resolve_ref(db, ref).revision == revision + 1
    counts = state.admission_store.capacity()
    assert (counts.open, counts.active, counts.waiting, counts.uncertain) == (
        int(state_name != "released"), int(state_name != "released"), 0, int(state_name == "held_unknown"),
    )
    if transition == "not-sent":
        with pytest.raises(ModeBError) as error, state.write() as tx:
            tx.arm(armed, lease=lease, attempt=2)
        assert error.value.code == "stale"


def test_pending_reply_prevents_republication_of_pause(state, permission):
    ref, _, lease, _, document = permission
    review = freeze(state, ref, document)
    with state.write() as tx:
        tx.begin_reply(review, original_reply(), lease=lease)
    with pytest.raises(ModeBError) as error, state.write() as tx:
        tx.pause_capacity(ref, review.request_id, review.generation, lease=lease, kind="permission")
    assert error.value.code == "invalid_scope"
    assert state.admission_store.capacity().waiting == 0


def test_reply_is_pinned_to_the_original_task_operation_turn_and_request(state, permission):
    ref, native, lease, _, document = permission
    review = freeze(state, ref, document)
    other = state.admission_store.reserve(request("other")).ref
    for wrong in (
        replace(ref, task_id=other.task_id), replace(ref, operation_id=other.operation_id),
        replace(ref, turn_id="other-turn"), replace(ref, provider="dsh"),
    ):
        with pytest.raises(ModeBError) as error, state.write() as tx:
            tx.begin_reply(replace(review, ref=wrong), original_reply(), lease=lease)
        assert error.value.code == "invalid_scope"
    with pytest.raises(ModeBError) as error, state.write() as tx:
        tx.begin_reply(replace(review, request_id="update-3"), original_reply(), lease=lease)
    assert error.value.code == "invalid_scope"
    with pytest.raises(ModeBError) as error, state.write() as tx:
        tx.begin_reply(review, original_reply(rpc="7"), lease=lease)
    assert error.value.code == "invalid_scope"
    with state.leases.try_acquire("task", other.task_id, owner_id="other") as other_lease:
        other_ref, other_native = bound(state, other_lease, other, replace(native, session_id="other-session"))
        with pytest.raises(ModeBError) as error, state.write() as tx:
            tx.begin_reply(replace(review, ref=other_ref), original_reply(), lease=other_lease)
        assert error.value.code == "invalid_scope"
        with pytest.raises(ModeBError) as error, state.write() as tx:
            record_permission(tx, other_ref, other_native, document)
        assert error.value.code == "conflict"


@pytest.mark.parametrize("corruption", ["non-request-parent", "reply-bytes"])
def test_reply_arm_revalidates_the_original_parent_and_bytes(state, permission, corruption):
    ref, _, lease, _, document = permission
    review = freeze(state, ref, document)
    with state.write() as tx:
        action = tx.begin_reply(review, original_reply(), lease=lease)
    # Simulate invalid imported facts that the table-level constraints allow.
    with closing(sqlite3.connect(state.db_path)) as db, db:
        if corruption == "non-request-parent":
            db.execute("""
                UPDATE action SET interaction=(SELECT id FROM interaction WHERE part='update') WHERE action_id=?
            """, (action.action_id,))
        else:
            db.execute("UPDATE interaction SET body=? WHERE part='reply'", (original_reply(rpc="7"),))
    with pytest.raises(ModeBError) as error, state.write() as tx:
        tx.arm(action, lease=lease)
    assert error.value.code == "invalid_scope"
    with state.read() as db:
        assert tuple(db.execute("SELECT phase,attempt FROM action WHERE action_id=?", (action.action_id,)).fetchone()) == (
            "intent", 0,
        )


def test_old_epoch_cannot_arm_stale_intent_or_reply(state, permission):
    ref, _, lease, claim, document = permission
    review = freeze(state, ref, document)
    with state.write(task=ref, epoch=1) as tx:
        action = tx.begin_action(ref, "cancel", "cancel", "a" * 64, lease=lease, intent={})
    lease.close()
    claim.close()
    with state.leases.try_claim(ref.task_id, "new-owner") as new_claim:
        with state.leases.try_acquire("task", ref.task_id, claim=new_claim) as new_lease:
            with state.write() as tx:
                tx.claim_owner(ref.task_id, 1, lease=new_lease)
            with pytest.raises(ModeBError) as error, state.write(task=ref, epoch=1):
                pytest.fail("Stale epoch opened a write transaction")
            assert error.value.code == "stale"
            for stale_action in (action, replace(action, epoch=2)):
                with pytest.raises(ModeBError) as error, state.write() as tx:
                    tx.arm(stale_action, lease=new_lease)
                assert error.value.code == "stale"
            with pytest.raises(ModeBError) as error, state.write() as tx:
                tx.begin_reply(review, original_reply(), lease=new_lease)
            assert error.value.code == "stale"
            with state.write(task=ref, epoch=2) as tx:
                replay = tx.begin_action(ref, "cancel", "cancel", "a" * 64, lease=new_lease, intent={})
                assert (replay.action_id, replay.attempt, replay.epoch) == (action.action_id, 0, 2)
                assert tx.arm(replay, lease=new_lease).may_send


def test_answer_continuations_reject_wrong_scope_offset_and_snapshot(state, permission):
    ref, _, _, _, _ = permission
    with state.write() as tx:
        tx.publish_answer(ref, "原 🙂", final=False)
    page = state.read_answer_page(ref)
    eof = state.read_answer_page(ref, page.total_characters, snapshot_sha256=page.snapshot_sha256)
    assert (eof.text, eof.eof, eof.next_offset) == ("", True, page.total_characters)
    for wrong, params, code in (
        (replace(ref, turn_id="wrong"), {}, "invalid_scope"),
        (replace(ref, turn_id=None), {"offset": 1}, "invalid_params"),
        (ref, {"offset": page.total_characters + 1}, "invalid_params"),
        (ref, {"snapshot_sha256": "invalid"}, "invalid_params"),
        (ref, {"offset": 1, "snapshot_sha256": "0" * 64}, "snapshot_changed"),
    ):
        with pytest.raises(ModeBError) as error:
            state.read_answer_page(wrong, **params)
        assert error.value.code == code
        if code == "snapshot_changed":
            assert error.value.current_sha256 == page.snapshot_sha256


def test_capacity_cannot_release_on_business_failure_or_sent_prompt(state, permission):
    ref, _, lease, _, _ = permission
    with state.write() as tx:
        tx.record_outcome(ref, "failed", {"reason": "business_failed"})
        prompt = tx.begin_action(ref, "prompt", "prompt", "a" * 64, lease=lease, intent={})
        armed = tx.arm(prompt, lease=lease).action
        tx.record_write(armed, WriteEvidence("sent", 4, "complete_write"), lease=lease)
    for basis in ("native_terminal", "not_sent"):
        with pytest.raises(ModeBError) as error, state.write() as tx:
            tx.release_capacity(ref, basis=basis)
        assert error.value.code == "invalid_scope"
    assert capacity_row(state, ref)["state"] == "held"


def test_capacity_rejects_zero_write_proof_from_another_task(state, permission):
    ref, _, lease, _, _ = permission
    other = state.admission_store.reserve(request("other")).ref
    with state.write() as tx:
        prompt = tx.begin_action(ref, "prompt", "prompt", "a" * 64, lease=lease, intent={})
        armed = tx.arm(prompt, lease=lease).action
        tx.record_write(armed, WriteEvidence("not_sent", 0, "guard_refused", zero_effect=True), lease=lease)
    with closing(sqlite3.connect(state.db_path)) as db, db:
        db.execute("UPDATE action SET task=(SELECT id FROM task WHERE task_id=?) WHERE action_id=?",
                   (other.task_id, prompt.action_id))
    with pytest.raises(ModeBError) as error, state.write() as tx:
        tx.release_capacity(ref, basis="not_sent")
    assert error.value.code == "invalid_scope"
    assert capacity_row(state, ref)["state"] == "held"


def test_action_retries_only_on_definite_zero_effect_and_preserves_history(state, permission):
    ref, _, lease, _, _ = permission
    scope = "original-prompt"
    fingerprint = "a" * 64
    with state.write() as tx:
        original = tx.begin_action(ref, "prompt", scope, fingerprint, lease=lease, intent={"payload_sha256": fingerprint})
        first = tx.arm(original, lease=lease)
        assert first.may_send and first.action.attempt == 1
    for evidence in (
        WriteEvidence("not_sent", 0, "no_confirmation"),
        WriteEvidence("not_sent", None, "unknown_count", zero_effect=True),
        WriteEvidence("not_sent", 1, "partial_write", zero_effect=True),
    ):
        with pytest.raises(ValueError, match="lacks evidence"), state.write() as tx:
            tx.record_write(first.action, evidence, lease=lease)
    with pytest.raises(ModeBError, match="proof of zero effect"), state.write() as tx:
        tx.arm(first.action, lease=lease, attempt=2)
    zero = WriteEvidence("not_sent", 0, "guard_refused", zero_effect=True, recorded_us=100)
    with state.write() as tx:
        unsent = tx.record_write(first.action, zero, lease=lease)
    with state.read() as db:
        revision = resolve_ref(db, ref).revision
    with state.write(expected_revision=revision, task=ref) as tx:
        replayed = tx.begin_action(ref, "prompt", scope, fingerprint, lease=lease, intent={})
        assert replayed == unsent
        assert not tx.arm(replayed, lease=lease).may_send
        assert tx.record_write(first.action, zero, lease=lease) == unsent
    with state.write(expected_revision=revision, task=ref) as tx:
        retry = tx.arm(replayed, lease=lease, attempt=2)
        assert retry.may_send and retry.action.attempt == 2 and retry.action.action_id == original.action_id
    with state.write() as tx:
        tx.record_write(retry.action, WriteEvidence("unknown", 2, "partial_write", recorded_us=200), lease=lease)
    with pytest.raises(ModeBError, match="written bytes"), state.write() as tx:
        tx.record_write(retry.action, zero, lease=lease)
    with pytest.raises(ModeBError, match="proof of zero effect"), state.write() as tx:
        tx.arm(retry.action, lease=lease, attempt=3)
    with state.read() as db:
        row = db.execute("SELECT receipt,intent,fingerprint FROM action WHERE action_id=?", (original.action_id,)).fetchone()
        assert json.loads(row["receipt"])["v"] == 3 and row["fingerprint"].hex() == fingerprint
        assert fingerprint not in row["receipt"] and fingerprint not in row["intent"]
        attempts = modeb_store.action_attempts(row["receipt"])
        assert [(item["attempt"], item["phase"]) for item in attempts] == [(1, "not_sent"), (2, "unknown")]
        assert (attempts[0]["bytes_written"], attempts[0]["zero_effect"], attempts[0]["recorded_us"]) == (0, True, 100)
        assert (attempts[1]["bytes_written"], attempts[1]["zero_effect"], attempts[1]["recorded_us"]) == (2, False, 200)

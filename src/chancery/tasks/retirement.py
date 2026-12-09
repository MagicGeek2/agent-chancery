"""Replay observed resource retirement without repeating native work."""

from contextlib import contextmanager
from itertools import chain
import json
import logging
import os
from queue import Empty, SimpleQueue
import sqlite3
import sys
from threading import Event, Thread
from time import monotonic

from chancery.common import ToolError, dumps, utc_now
from chancery.state import SCHEMA_VERSION, StateError, write_busy
from chancery.state import codex_observation, retirement as files
from chancery.state.codex_extension import evidence_ref
from chancery.state.generation import verify_task_locks
from chancery.state.v026 import OperationRef
from chancery.state.v026_store import observations
from .process_recovery import reconcile_released_writers
from .records import operation_row, pending_codex_answers, task_row, turn_row, update_task_head


WRITE_ATTEMPT = 0.25
_SCAN_BATCH = 16
_REPLAY_RETRY = 0.5
_PROCESS_RECHECK_INTERVAL = 5.0
_ERRORS = (OSError, ValueError, StateError, ToolError, sqlite3.Error)


def _processed(db, key):
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='retirement_replay' AND type='table'").fetchone():
        return db.execute("SELECT phase,sha256 FROM retirement_replay WHERE receipt_id=?", (key,)).fetchone()


def _mark(db, receipt, phase):
    db.execute("""
        CREATE TABLE IF NOT EXISTS retirement_replay (
            receipt_id TEXT PRIMARY KEY, phase TEXT NOT NULL CHECK(phase IN ('prepared','released')),
            sha256 TEXT NOT NULL
        ) WITHOUT ROWID
    """)
    db.execute("""
        INSERT INTO retirement_replay VALUES(?,?,?)
        ON CONFLICT(receipt_id) DO UPDATE SET phase=excluded.phase WHERE sha256=excluded.sha256
    """, (receipt.key, phase, receipt.digest))


def _check_processed(applied, receipt):
    if applied is not None and applied["sha256"] != receipt.digest:
        raise files.InvalidRetirement("Retirement receipt differs from the original processed receipt")
    return applied is not None and (applied["phase"] == "released" or receipt.released_at is None)


def _operation(receipt):
    b = receipt.binding
    return OperationRef(b["provider"], b["task_id"], b["operation_id"])


def _verify_scope(db, receipt):
    origin = receipt.prepared["generation"]
    identity = db.execute("""
        SELECT root_id,install_epoch,state_root_id FROM state_meta,v025_settings
        WHERE state_meta.singleton=1 AND v025_settings.singleton=1
    """).fetchone()
    if identity is None or any(identity[name] != origin[name] for name in identity.keys()):
        raise files.InvalidRetirement("Retirement belongs to a different state generation")
    operation = _operation(receipt)
    task = task_row(db, operation.task_id)
    epoch = receipt.binding["owner_epoch"]
    if (task["provider"] != operation.provider or task["owner_epoch"] < epoch
            or (task["owner_epoch"] == epoch and task["owner_id"] not in {None, receipt.prepared["owner_id"]})
            or json.loads(task["head_json"]).get("lock_identity") != receipt.prepared["lock_identity"]):
        raise files.InvalidRetirement("Retirement does not match the task lock and writer epoch")
    saved = operation_row(db, operation.operation_id, operation.provider)
    if saved is None or (saved["task_id"], saved["provider"]) != (operation.task_id, operation.provider):
        raise files.InvalidRetirement("Retirement does not match the original operation")
    turn = turn_row(db, operation.operation_id, operation.provider)
    if (turn_id := receipt.binding.get("turn_id")) is not None and (turn is None or turn["turn_id"] != turn_id):
        raise files.InvalidRetirement("Retirement does not match the original turn")
    return task, turn, operation


def _record_acp(db, receipt, operation, turn):
    resource = receipt.prepared["resources"]
    binding = receipt.binding
    connection_id = binding.get("connection_id")
    session_id = binding.get("native_session_id")
    if not resource or not connection_id or (binding.get("turn_id") is not None and (
            turn["connection_id"] != connection_id or json.loads(turn["prompt_rpc_json"]) != binding.get("prompt_rpc_id"))):
        return "unconfirmed", None, "native_resource_exit_unconfirmed"
    if source := receipt.prepared["source"]:
        row = db.execute("""
            SELECT e.seq, m.file_rel, m.sha256 FROM native_event e
            JOIN native_member m ON (m.task_id,m.first_seq)=(e.task_id,e.member_first_seq)
            WHERE e.task_id=? AND e.seq=? AND e.connection_id=? AND e.operation_id=? AND e.turn_id=?
        """, (operation.task_id, turn["terminal_seq"], connection_id, operation.operation_id, turn["turn_id"])).fetchone()
        if row is None or dict(row) != source:
            return "unconfirmed", None, "native_resource_evidence_unavailable"
    saved = db.execute("""
        UPDATE attachment SET facts_json=json_set(facts_json,'$.retirement',json(?))
        WHERE task_id=? AND connection_id=? AND owner_epoch=?
          AND (? IS NULL OR EXISTS (
              SELECT 1 FROM native_session WHERE session_key=attachment.session_key AND native_session_id=?
          ))
    """, (dumps(resource), operation.task_id, connection_id, binding["owner_epoch"],
          session_id, session_id)).rowcount == 1
    if not saved:
        return "unconfirmed", None, "native_resource_exit_unconfirmed"
    source = f"attachment:{connection_id}"
    if resource.get("resources_released") is True and resource.get("native_receive_drain_complete") is True:
        return "closed", source, "native_process_group_exited"
    if (resource.get("transport_open") or resource.get("stdout_reader_alive") or resource.get("stderr_reader_alive")
            or resource.get("process_started") and not resource.get("process_exited")):
        return "retryable", source, "native_resources_still_alive"
    return ("unconfirmed", source, "native_resource_exit_unconfirmed" if resource.get("native_receive_drain_complete")
            else "native_receive_drain_unconfirmed")


def record_codex_resources(db, task, receipt, *, event=None):
    if event is None:
        from .codex_projection import codex_event

        event = codex_event
    binding, resources = receipt.binding, receipt.prepared["resources"]
    tree_exit = resources.get("process_tree_exit")
    closed = tree_exit == "exited" and resources.get("resources_released") is True
    state = "closed" if closed else "retryable" if tree_exit == "alive" else "unconfirmed"
    children = {"child_processes_ref": resources["child_processes_ref"]} if "child_processes_ref" in resources else {
        "child_processes": resources.get("codex_child_processes", []),
    }
    ref = event(db, task, {
        **{name: binding[name] for name in ("provider", "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch")},
        "kind": "native_retirement", "state": state, "task_lock_released_at": receipt.released_at,
        "transport_closed": resources.get("transport_open") is False, "process_tree_exit": tree_exit or "unknown",
        **children,
    })
    if ref is None:
        raise StateError("Codex retirement resource evidence was not bound")
    reason = (None if closed else "native_resources_still_alive" if state == "retryable"
              else "native_resource_exit_unverified")
    return state, f"codex_evidence:{ref['event_id']}", reason


def _codex_source_matches(db, receipt, turn):
    source = receipt.prepared["source"]
    if source is None:
        return False
    binding = receipt.binding
    event_id = source["event_id"]
    if (turn is None or turn["terminal_seq"] != event_id or turn["thread_id"] != binding.get("native_session_id")
            or turn["native_turn_id"] != binding.get("native_turn_id")):
        return False
    row = db.execute("""
        SELECT event_id,bytes,sha256 FROM codex_evidence
        WHERE event_id=? AND task_id=? AND operation_id=? AND turn_id=? AND connection_id=? AND owner_epoch=?
    """, (event_id, binding["task_id"], binding["operation_id"], binding["turn_id"], binding.get("connection_id"),
          binding["owner_epoch"])).fetchone()
    return row is not None and evidence_ref(row) == source


def _write_receipt(db, receipt, *, with_resources, store, record_codex):
    if _check_processed(_processed(db, receipt.key), receipt):
        return
    task, turn, operation = _verify_scope(db, receipt)
    b = receipt.binding
    epoch = b["owner_epoch"]
    state, source, reason = "unconfirmed", None, "native_resource_evidence_unavailable"
    released = receipt.released_at is not None
    if not released:
        reason = "task_lock_release_unconfirmed"
    elif operation.provider != "codex":
        if with_resources:
            state, source, reason = _record_acp(db, receipt, operation, turn)
            if source is not None and task["owner_epoch"] == epoch:
                head = json.loads(task["head_json"])
                resources = receipt.prepared["resources"]
                if any(head.get(field) != value for field, value in resources.items()):
                    update_task_head(db, operation.task_id, **resources)
    elif receipt.prepared["source"] is None and with_resources:
        reason = "recovered_resources_unverified"
    elif with_resources and task["owner_epoch"] == epoch and _codex_source_matches(db, receipt, turn):
        state, source, reason = record_codex(db, task, receipt)
        resources = receipt.prepared["resources"]
        if head := resources.get("head"):
            update_task_head(db, operation.task_id, **head, codex_child_processes=resources.get("codex_child_processes"),
                             codex_child_processes_ref=resources.get("child_processes_ref"))
    prepared = receipt.prepared["evidence"]
    evidence = {**prepared, "observed_at": max(utc_now(), prepared["observed_at"], receipt.released_at or ""),
                "source_ref": source, **({"reason": reason} if reason is not None else {})}
    store.record_retirement(db, operation, {
        "owner_epoch": epoch, "state": state, "write_released_at": receipt.released_at, "evidence": evidence,
    })
    if released:
        table = "codex_task" if operation.provider == "codex" else "task"
        db.execute(f"""
            UPDATE {table} SET owner_id=NULL,revision=revision+1 WHERE task_id=? AND owner_id=? AND owner_epoch=?
        """, (operation.task_id, receipt.prepared["owner_id"], epoch))
    _mark(db, receipt, "released" if released else "prepared")


def _check_readback(db, receipt, applied, store):
    if not _check_processed(applied, receipt):
        raise StateError("Retirement receipt failed SQLite readback")
    if store is observations:
        operation, epoch = _operation(receipt), receipt.binding["owner_epoch"]
        row = db.execute("""
            SELECT operation_id,write_released_at FROM v026_retirement WHERE provider=? AND task_id=? AND owner_epoch=?
        """, (operation.provider, operation.task_id, epoch)).fetchone()
        if row is None or row["operation_id"] != operation.operation_id or (
                receipt.released_at is not None and row["write_released_at"] is None):
            raise files.InvalidRetirement("Retirement facts failed SQLite readback")


def apply_receipt(directory_fd, receipt, *, root, read, write, try_task_lock=None, store=observations,
                  record_codex=record_codex_resources):
    with read() as db:
        applied = _processed(db, receipt.key)
        processed = _check_processed(applied, receipt)
        if processed:
            _check_readback(db, receipt, applied, store)
        else:
            task, _, _ = _verify_scope(db, receipt)
    if processed:
        if applied["phase"] == "released" and receipt.resource_error is None:
            receipt.acknowledge(directory_fd)
        return False
    verify_task_locks(root, {task["task_id"]: receipt.prepared["lock_identity"]})
    lock = None
    if receipt.released_at is None:
        if try_task_lock is None:
            return False
        if task["owner_epoch"] == receipt.binding["owner_epoch"]:
            lock = try_task_lock(task["task_id"], receipt.prepared["lock_identity"])
            if lock is None:
                return False
    with_resources = not receipt.resource_failed and receipt.resource_error is None
    try:
        with write() as db:
            _write_receipt(db, receipt, with_resources=with_resources, store=store, record_codex=record_codex)
    except _ERRORS as exc:
        if (write_busy(exc) or receipt.released_at is None or not with_resources
                or isinstance(exc, files.InvalidRetirement)):
            raise
        # A resource trigger can abort its statement or roll back the entire
        # SQLite transaction. Publish the durable release alone in a new one.
        try:
            receipt.remember_resource_failure(directory_fd)
        except OSError as storage_exc:
            logging.getLogger(__name__).warning("Could not retain retirement resource write failure: %s",
                                               storage_exc.strerror)
        with write() as db:
            _write_receipt(db, receipt, with_resources=False, store=store, record_codex=record_codex)
    finally:
        if lock is not None:
            lock.close()
    with read() as db:
        applied = _processed(db, receipt.key)
        _check_readback(db, receipt, applied, store)
    if applied["phase"] == "released" and receipt.resource_error is None:
        receipt.acknowledge(directory_fd)
    return True


def replay_before_backup(root, store, coordination):
    """Drain verifiable releases before a maintenance checkpoint under the root lease."""
    from chancery.state.generation import _connect

    with files.directory(store) as directory_fd:
        if directory_fd is None:
            return
        with _connect(store) as db:
            if db.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION:
                return
            root_id, epoch, state_root_id = db.execute("""
                SELECT root_id,install_epoch,state_root_id FROM state_meta,v025_settings
                WHERE state_meta.singleton=1 AND v025_settings.singleton=1
            """).fetchone()
        origin = files.generation(root_id, epoch, state_root_id, os.fstat(coordination))

        @contextmanager
        def transaction(*, writer=False):
            with _connect(store) as db, db:
                db.execute("BEGIN IMMEDIATE" if writer else "BEGIN")
                yield db

        with os.scandir(directory_fd) as entries:
            for entry in entries:
                if not entry.name.endswith(".prepared") or not files.artifact_name(entry.name):
                    continue
                key = entry.name.split(".")[0]
                try:
                    with files.load(directory_fd, key, root=root, origin=origin) as receipt:
                        if receipt is not None and receipt.released_at is not None:
                            apply_receipt(directory_fd, receipt, root=root, read=transaction,
                                          write=lambda: transaction(writer=True))
                            if receipt.resource_error is not None:
                                raise receipt.resource_error
                except _ERRORS as exc:
                    # The backup includes the unchanged private files when the
                    # receipt cannot be proved and replayed at this cut.
                    logging.getLogger(__name__).warning("Retirement %s retained at backup: %s", key, type(exc).__name__)


class RetirementRecovery:
    def __init__(self, service, *, terminal_rowid):
        self.service = service
        self.state = service.state
        self.pending = SimpleQueue()
        self.wake = Event()
        self.stopping = Event()
        self._terminal_rowid = terminal_rowid
        self.thread = Thread(target=self._run, name="chancery-retirement", daemon=True)
        self._unsubscribe = self.state.changes.subscribe(self.wake.set)
        try:
            self.thread.start()
        except BaseException:
            self._unsubscribe()
            raise

    def close(self, timeout):
        self.stopping.set()
        self._unsubscribe()
        self.service._recovery_ready.set()
        self.wake.set()
        self.thread.join(timeout)

    def submit(self, key):
        self.pending.put(key)
        self.state.changes.publish()

    def report(self, exc, task_id=None):
        if not write_busy(exc):
            self.service._log_retirement_failure(exc, task_id)

    def apply(self, directory_fd, receipt, **options):
        if apply_receipt(directory_fd, receipt, root=self.state.root, read=self.state.read,
                         write=lambda: self.state.write(timeout=WRITE_ATTEMPT),
                         try_task_lock=self.state.try_task_lock, **options):
            if receipt.resource_error is not None:
                self.report(receipt.resource_error, receipt.binding["task_id"])
            if receipt.released_at is not None:
                reconcile_released_writers(self.state, task_id=receipt.binding["task_id"])
            self.service.changed()
            return True
        return False

    def replay_current(self, task):
        """Give a sealed release priority over automatic recovery of its old owner."""
        root, origin = self.state.root, self.state.retirement_generation
        scope = task["provider"], task["task_id"], task["owner_epoch"]
        key = files.receipt_id(origin, *scope)
        checked = {key}
        leased = False
        try:
            with files.directory(self.state.store) as directory_fd:
                if directory_fd is not None:
                    for candidate in chain((key,), files.drifted_keys(directory_fd, root, origin, scope)):
                        checked.add(candidate)
                        with files.load(directory_fd, candidate, root=root, origin=origin) as receipt:
                            if receipt is not None and receipt.released_at is not None:
                                self.apply(directory_fd, receipt)
                                return True
                            if receipt is None:
                                try:
                                    os.stat(f"{candidate}.prepared", dir_fd=directory_fd, follow_symlinks=False)
                                except FileNotFoundError:
                                    continue
                                leased = True
                                break
        except (files.InvalidRetirement, OSError) as exc:
            self.report(exc, task["task_id"])
            return False
        with self.state.read() as db:
            for candidate in checked:
                applied = _processed(db, candidate)
                if applied is not None and applied["phase"] == "released":
                    return True
            if sys.platform == "darwin" and not leased and db.execute("""
                SELECT 1 FROM v026_retirement WHERE (provider,task_id,owner_epoch,operation_id)=(?,?,?,?)
                AND write_released_at IS NOT NULL
            """, (*scope, task["current_operation_id"])).fetchone():
                # A concurrent replay may have removed the old key before the scan.
                return True
        if leased:
            raise ToolError("recovery_unavailable", "The original release receipt is being saved",
                            reason="owner_release_pending")
        return False

    def _run(self):
        self.service._recovery_ready.wait()
        rechecks = {}
        while not self.stopping.is_set():
            self.wake.clear()
            now = monotonic()
            next_checks = {}

            def check_due(turn_id):
                # Give history recovery a chance to claim a newly released
                # turn before publishing the process-only fallback.
                next_check = now + _PROCESS_RECHECK_INTERVAL
                due = rechecks.get(turn_id, next_check)
                next_checks[turn_id] = due if due > now else next_check
                return due <= now

            deadline = float("inf")
            try:
                if reconcile_released_writers(self.state, check_due=check_due):
                    self.service.changed()
                rechecks = next_checks
                deadline = min(rechecks.values(), default=deadline)
                if self._schedule_exited_codex_answers():
                    deadline = now
                with files.directory(self.state.store) as directory_fd:
                    if directory_fd is not None:
                        if self._drain_pending(directory_fd) | self._scan(directory_fd):
                            deadline = min(deadline, monotonic() + _REPLAY_RETRY)
            except _ERRORS as exc:
                self.report(exc)
                deadline = monotonic() + _REPLAY_RETRY
            if not self.stopping.is_set():
                delay = None if deadline == float("inf") else max(0, deadline - monotonic())
                self.wake.wait(delay)

    def _schedule_exited_codex_answers(self):
        # Any service can commit the exit, including one that is shutting
        # down. Page the shared terminal ledger so an online service can pick
        # up the original answer without a public read or a restart.
        probes = []
        with self.state.read() as db:
            terminals = db.execute("""
                SELECT rowid,turn_id,CASE WHEN provider='codex' AND kind='native_stop'
                    THEN json_extract(evidence_json,'$.reconciled_after_local_retirement') END AS local_retirement
                FROM v026_native_terminal WHERE rowid>? ORDER BY rowid LIMIT ?
            """, (self._terminal_rowid, _SCAN_BATCH)).fetchall()
            now = codex_observation.time()
            for terminal in terminals:
                if not terminal["local_retirement"]:
                    continue
                for turn in pending_codex_answers(db, turn_id=terminal["turn_id"]):
                    delay = codex_observation.delay_until_due(db, turn, now)
                    if delay != float("inf"):
                        probes.append((turn["task_id"], turn["turn_id"], delay))
        for task_id, turn_id, delay in probes:
            if delay == 0 and self.service.controller(task_id) is not None:
                self.service.schedule_recovery(task_id, codex_turn_id=turn_id)
            else:
                self.service.schedule_codex_answer_recovery(task_id, delay=delay)
        if terminals:
            self._terminal_rowid = terminals[-1]["rowid"]
        return len(terminals) == _SCAN_BATCH

    def _scan(self, directory_fd):
        retry = False
        # Keep the cursor between batches so a failed receipt cannot crowd
        # later candidates out of the scan.
        with os.scandir(directory_fd) as entries:
            for step, entry in enumerate(entries, 1):
                if self.stopping.is_set():
                    break
                name = entry.name
                if name.endswith(".prepared") and files.artifact_name(name):
                    retry |= self._recover(directory_fd, name.split(".")[0])
                if step % _SCAN_BATCH == 0:
                    retry |= self._drain_pending(directory_fd)
        return retry

    def _drain_pending(self, directory_fd):
        retry = False
        for _ in range(_SCAN_BATCH):
            if self.stopping.is_set():
                break
            try:
                key = self.pending.get_nowait()
            except Empty:
                break
            retry |= self._recover(directory_fd, key)
        if not self.pending.empty():
            self.wake.set()
        return retry

    def _recover(self, directory_fd, key):
        leased = False

        def on_leased():
            nonlocal leased
            leased = True

        try:
            with files.load(directory_fd, key, root=self.state.root, origin=self.state.retirement_generation,
                            on_leased=on_leased) as receipt:
                if receipt is not None and not self.apply(directory_fd, receipt) and receipt.released_at is None:
                    with self.state.read() as db:
                        leased = _processed(db, key) is None
        except _ERRORS as exc:
            self.report(exc)
            return write_busy(exc)
        return leased

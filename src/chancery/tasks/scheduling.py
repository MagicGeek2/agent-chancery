"""Publish waiting evidence from the original native writer."""

from contextlib import ExitStack
import json
import sqlite3

from chancery.common import ToolError
from chancery.state import StateError, write_busy
from chancery.state.v026_scheduling import clear_pause, publish_pause
from .records import (
    PENDING_CONTROL, by_scope, delivery, has_steer_storage, operation_row, prompt_action, task_recovery_pending, turn_row,
)

PAUSE_WRITE_ATTEMPT = 0.05


class InteractionPause:
    def __init__(self, owner):
        self.owner = owner
        self.condition = owner.condition
        self.enabled = False
        self.candidate = None
        self.published = False

    def reset(self):
        """Forget the in-memory proof after a control or observation commits."""
        with self.condition:
            self.published = False
            self.candidate = None

    def observation_finished(self, db, task):
        operation = task["active_operation_id"]
        return (operation is not None and (self.published or self.candidate is not None)
                and self.owner._owned(db)["active_operation_id"] != operation)

    def receive(self, condition, read):
        # Take the database writer before the receive lock, as in reply
        # admission. A native read here is nonblocking and already poll-ready.
        owner = self.owner
        while True:
            with condition:
                if owner.stopping or not self.published:
                    result = read()
                    if not result[0]:
                        self.candidate = None
                    return result
            result = None
            try:
                with ExitStack() as locked:
                    with owner.state.write(timeout=PAUSE_WRITE_ATTEMPT) as db:
                        locked.enter_context(condition)
                        if owner.stopping or not self.published:
                            return read()
                        task = owner._owned(db)
                        result = read()
                        clear_pause(db, task["provider"], owner.task_id, "native_progress" if result[0] else "eof")
                    self.published = False
                    if not result[0]:
                        self.candidate = None
            except (sqlite3.Error, OSError, StateError, ToolError) as exc:
                # Once read, the bytes belong to the transport even if the
                # bookkeeping transaction failed. Never read them twice.
                if result is not None:
                    return result
                if owner.stopping or write_busy(exc):
                    continue
                raise
            owner.service.changed()
            return result

    def disconnect(self, *, reason="disconnect"):
        owner = self.owner
        try:
            if self.published:
                with owner.state.write(timeout=.25) as db:
                    task = owner._owned(db)
                    clear_pause(db, task["provider"], owner.task_id, reason)
        except (OSError, sqlite3.Error, StateError, ToolError):
            # Releasing the claim invalidates any marker left on disk.
            pass
        finally:
            self.reset()

    def refresh(self, condition, observable, select_request):
        owner = self.owner
        if (not self.enabled or self.candidate is None or self.published or not observable()
                or owner.guard.claim_id is None):
            return
        try:
            with ExitStack() as locked:
                with owner.state.write(timeout=PAUSE_WRITE_ATTEMPT) as db:
                    locked.enter_context(condition)
                    if self.candidate is None or self.published or not observable():
                        return
                    task = owner._owned(db)
                    owner.guard.verify()
                    turn = self._original_live_turn(db, task)
                    witness = select_request(db, turn) if turn is not None else None
                    # The same callback can acquire its durable review later.
                    # Only subsequent native traffic or a local action invalidates it.
                    if witness is None:
                        return
                    request, kind = witness
                    published = publish_pause(db, task, turn, request, kind, owner.guard.identity, owner.guard.claim_id)
                self.published = published
        except sqlite3.OperationalError as exc:
            if not write_busy(exc):
                raise
            return
        if published:
            owner.service.changed()

    def _original_live_turn(self, db, task):
        owner = self.owner
        provider, op = task["provider"], task["active_operation_id"]
        if (op is None or op != task["current_operation_id"] or task_recovery_pending(task)
                or task["consumed_seq"] != task["durable_seq"] or owner.service._local_close(db, task)):
            return None
        turn = turn_row(db, op, provider)
        if (turn is None or turn["terminal_kind"] is not None or turn["connection_id"] != owner.connection
                or turn["thread_id" if provider == "codex" else "session_key"] != owner.session_key):
            return None
        if not owner.transport.resource_snapshot()["transport_open"]:
            return None
        prompt = prompt_action(db, op, provider)
        if (prompt is None or prompt["turn_id"] != turn["turn_id"] or prompt["phase"] not in ("sent", "confirmed")
                or delivery(prompt)["write_status"] != "written"):
            return None
        if (cancel := by_scope(db, f"cancel:{op}", provider)) is not None and cancel["phase"] in PENDING_CONTROL:
            return None
        outcome = json.loads(operation_row(db, op, provider)["outcome_json"])
        if outcome.get("observation_end_basis") or outcome.get("native_prompt_send_unknown"):
            return None
        codex = provider == "codex"
        if codex and has_steer_storage(db) and db.execute("""
            SELECT 1 FROM v025_steer WHERE turn_id=? AND state='send_unknown' LIMIT 1
        """, (turn["turn_id"],)).fetchone():
            return None
        actions, requests = ("codex_action", "codex_interaction") if codex else ("action", "interaction")
        if db.execute(f"""
            SELECT 1 FROM {actions} WHERE operation_id=? AND kind='reply'
              AND (phase IN ('intent','attempting','unknown') OR (? AND phase='sent'))
        """, (op, codex)).fetchone() or db.execute(f"""
            SELECT 1 FROM {requests} WHERE turn_id=?
              AND (state IN ('reply_unknown','auto_pending','conflict') OR (? AND state='reply_written'))
        """, (turn["turn_id"], codex)).fetchone():
            return None
        return turn

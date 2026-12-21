"""Codex visibility receipts are independent of prompt and local close outcomes."""

from contextlib import ExitStack, nullcontext
from hashlib import sha256
from pathlib import Path
import time
from uuid import UUID, uuid4

from chancery.common import ToolError
from chancery.native.codex.connection import CodexError
from chancery.policy.store import load_policy_snapshot
from chancery.state.modeb_projection import native_binding, ref_for, select_operation, turn_record
from chancery.state.modeb_schema import dump_json, load_json
from . import delegation_state as ds
from .codex import CodexBinding, CodexDriver
from .delegation_contract import can_archive_on_close


def settings(row):
    startup = load_json(row["startup"])
    return startup.get("settings", startup)


def receipt(row):
    return settings(row).get("session_hygiene", {})


def ownership_issue(row):
    if row["provider"] != "codex":
        return "other_provider"
    startup, plan = load_json(row["startup"]), ds.saved_plan(row)
    launch = startup.get("settings", {})
    sources = (startup, startup.get("delegation", {}), launch, launch.get("delegation", {}), plan)
    if any(source.get("state") == "taken_over" for source in sources):
        return "taken_over"
    origins = [source["origin"] for source in sources if "origin" in source]
    if not origins or any(origin != "chancery_created" or not can_archive_on_close(origin) for origin in origins):
        return "unverified_origin"
    if any(source.get("keep_visible") for source in sources):
        return "keep_visible"
    saved_receipt = receipt(row)
    if saved_receipt.get("local_only") is True:
        return "local_only"
    if (saved_receipt.get("local_only") is not False
            and isinstance(plan.get("close_effect"), dict)
            and plan["close_effect"].get("archive_native_session") is False):
        return "local_only"
    return None


def candidate(db, row, *, ignore_attempt=None):
    """Return only a native binding verified against the released original turn."""
    if issue := ownership_issue(row):
        return None, issue
    saved = receipt(row)
    if (saved.get("status") in ("attempting", "outcome_unknown")
            and (not ignore_attempt or saved.get("attempt") != ignore_attempt)):
        return None, "outcome_unknown"
    if saved.get("chancery_archived") is True:
        return None, "already_archived"
    if (row["active"] or row["business"] in ("pending", "unknown") or row["capacity_state"] != "released"
            or row["release_basis"] != "native_terminal" or not row["terminal_kind"] or not row["turn_id"]
            or load_json(row["terminal_basis"] or "{}").get("source") == "process"
            or row["prompt_phase"] not in ("sent", "confirmed")):
        return None, "unsettled"
    key = row["task_key"]
    if db.execute("""
        SELECT 1 FROM operation o JOIN capacity c ON c.op=o.id
        WHERE o.task=? AND (o.active OR c.state!='released')
        UNION ALL SELECT 1 FROM action WHERE task=? AND (phase IN ('intent','attempting','unknown')
            OR (phase='sent' AND kind IN ('steer','cancel','close')))
        UNION ALL SELECT 1 FROM interaction i JOIN operation o ON o.id=i.op
        WHERE o.task=? AND i.part='request' AND i.state NOT IN
        ('resolved','unobservable','confirmed','ended','answered','reply_written') LIMIT 1
    """, (key, key, key)).fetchone():
        return None, "pending_write_or_interaction"
    try:
        native = native_binding(turn_record(db, ref_for(row)))
        if (isinstance(native.native_turn_id, str) and native.native_turn_id and native.home
                and str(UUID(native.session_id)) == native.session_id
                and row["session_scope"] == row["native_scope"]
                and load_json(row["session_scope"]) == ["codex", native.home, native.session_id]):
            return native, None
    except (ValueError, TypeError, AttributeError, KeyError):
        pass
    return None, "unverified_binding"


def _save(tx, row, saved):
    path = "$.settings.session_hygiene" if "settings" in load_json(row["startup"]) else "$.session_hygiene"
    tx._db.execute("UPDATE task SET startup=json_set(startup,?,json(?)) WHERE id=?",
                   (path, dump_json(saved), row["task_key"]))
    tx._touch(row["task_key"], row["task_id"])


def detach_on_close(tx, row, *, local_only=False):
    if load_json(row["head"]).get("closed"):
        return bool(ownership_issue(row))
    issue = ownership_issue(row)
    saved = receipt(row)
    if not local_only and not issue and saved.get("chancery_archived") is True:
        return False
    if not local_only and not issue:
        try:
            if load_policy_snapshot(tx._state.root, tx._db).document.codex_session_hygiene != "off":
                return False
        except ToolError:
            pass
    # A legacy close may infer an origin for display. Never upgrade missing
    # creation evidence into permission to archive on a subsequent sweep.
    if local_only or issue == "unverified_origin":
        saved = {**saved, "local_only": True}
    elif saved.get("local_only") is not True:
        saved = {**saved, "local_only": False}
    if saved.get("status") not in ("attempting", "outcome_unknown"):
        saved = {**saved, "status": "kept_visible"}
    _save(tx, row, saved)
    return True


def close_fields(row):
    saved = receipt(row)
    closed = (saved.get("chancery_archived") is True and not ownership_issue(row)
              and saved.get("status") not in ("attempting", "outcome_unknown")
              and saved.get("thread_id") == ds.session_link(row).session_id)
    return {"native_close": "closed" if closed else "unconfirmed", "native_session_closed": closed,
            "archive_status": saved.get("status", "kept_visible")}


def _cold(stack, row, binding, native, options, lease):
    # Only use the invoking route. A saved workspace or binary is not trusted for launch.
    def authorize(frame, method, _binding, action):
        lease.verify()
        if (action or method not in ("initialize", "initialized", "thread/archive")
                or method == "thread/archive" and frame.get("params") != {"threadId": native.session_id}):
            raise ToolError("binding_mismatch", "Only the verified archive request is authorized")

    driver = CodexDriver(
        workspace=str(Path.cwd()), connection_id=uuid4().hex, owner_epoch=row["owner_epoch"],
        binary=options.get("codex_binary") or "codex", home=options.get("codex_home"),
        rpc_timeout=min(5.0, options.get("native_rpc_timeout", 5.0)), nested_delegation="deny",
        record=lambda event: {"seq": event.get("receive_seq", 0),
                              "sha256": sha256(dump_json(event["frame"]).encode()).hexdigest()},
        emit=lambda *_: None, owner_guard=lambda _: nullcontext(), authorize_write=authorize, prepare_prompt=None,
        prepare_callback_error=None, reply_attempted=lambda _: False,
    )
    stack.callback(driver.shutdown)
    driver.open(binding, thread_id=native.session_id, initialize_only=True)
    return driver


def _failure(exc):
    if getattr(exc, "code", None) == "native_protocol_unsupported":
        return "unsupported"
    if getattr(exc, "code", None) == "archive_ineligible":
        return "skipped"
    if getattr(exc, "origin", None) == "native_rpc_error":
        return "failed"
    return "failed" if getattr(exc, "write_status", None) == "not_written" else "outcome_unknown"


def _enabled(state, db, reason):
    if reason == "legacy":
        return True
    mode = load_policy_snapshot(state.root, db).document.codex_session_hygiene
    return mode == "archive_on_idle" or reason == "close" and mode == "archive_on_close"


def _change(state, row, native, reason, driver, binding, options, lease=None, *, abort=None):
    task, operation = row["task_id"], row["operation_id"]
    archiving = reason != "followup"
    attempt = uuid4().hex
    prior = receipt(row)

    def matches(db, current):
        if current["operation_id"] != operation or ownership_issue(current):
            return False
        if not archiving:
            return (current["active"] and current["kind"] == "followup"
                    and not load_json(current["head"]).get("closed")
                    and load_json(current["session_scope"]) == ["codex", native.home, native.session_id]
                    and prior.get("chancery_archived") is True and prior.get("thread_id") == native.session_id)
        return candidate(db, current, ignore_attempt=attempt)[0] == native

    def check():
        if abort is not None and abort():
            raise ToolError("archive_ineligible", "Codex archive aborted before write")
        with state.read() as db:
            current = select_operation(db, task)
            if (receipt(current).get("attempt") != attempt or not matches(db, current)
                    or archiving and not _enabled(state, db, reason)):
                raise ToolError("archive_ineligible", "Codex archive eligibility changed")

    if abort is not None and abort():
        return "skipped"
    with state.write(task=task) as tx:
        current = select_operation(tx._db, task)
        if receipt(current) != prior or not matches(tx._db, current):
            return "skipped"
        saved = {**prior, "attempt": attempt, "status": "attempting", "thread_id": native.session_id,
                 "operation_id": operation, "reason": reason, "attempted_at_us": time.time_ns() // 1000}
        saved.pop("response_sha256", None)
        _save(tx, current, saved)
    try:
        with ExitStack() as stack:
            if driver is None:
                try:
                    driver = _cold(stack, row, binding, native, options, lease)
                except Exception as exc:
                    status = ("unsupported" if getattr(exc, "code", None) == "native_protocol_unsupported"
                              else "failed")
                    driver = None
            if driver is not None:
                ref = driver.set_archived(binding, native.session_id, native.home, archived=archiving, check=check)
                status = "archived" if archiving else "unarchived"
                saved.update(chancery_archived=archiving, response_sha256=ref.get("sha256"))
                if archiving:
                    saved.update(archive_reason=reason, archived_at_us=time.time_ns() // 1000)
                else:
                    saved["unarchived_at_us"] = time.time_ns() // 1000
    except Exception as exc:
        status = _failure(exc)
    with state.write(task=task) as tx:
        current = select_operation(tx._db, task)
        if receipt(current).get("attempt") != attempt:
            return "outcome_unknown"
        saved["status"] = status
        _save(tx, current, saved)
        # Keep this operation's receipt after later followups replace the task marker.
        path = "$.codex_archive" if archiving else "$.codex_unarchive"
        tx._db.execute("UPDATE operation SET facts=json_set(facts,?,json(?)) WHERE operation_id=?",
                       (path, dump_json(saved), operation))
    return status


def _reconcile_unknown(state, row, original, driver, binding, saved):
    archived = driver.read_archive_state(binding, original.session_id, original.home)
    if archived is None:
        raise CodexError("archive_outcome_unknown", "Verify the previous archive or unarchive in Codex App.")
    if archived and not (saved.get("chancery_archived") is True
                         or saved.get("reason") in ("idle", "close", "legacy")):
        raise CodexError("archive_outcome_unknown", "Verify the previous archive state in Codex App.")
    now_us = time.time_ns() // 1000
    reconciled = {**saved, "chancery_archived": archived,
                  "status": "archived" if archived else "unarchived", "reconciled_at_us": now_us}
    if archived:
        reconciled.setdefault("archived_at_us", now_us)
    else:
        reconciled["unarchived_at_us"] = now_us
    with state.write(task=row["task_id"]) as tx:
        current = select_operation(tx._db, row["task_id"])
        if receipt(current) != saved:
            raise CodexError("archive_outcome_unknown", "Archive state changed concurrently.")
        _save(tx, current, reconciled)
        return select_operation(tx._db, row["task_id"]), archived


def restore(state, ref, original, driver, binding):
    with state.read() as db:
        row = select_operation(db, ref.task_id)
        saved = receipt(row)
    if saved.get("status") in ("attempting", "outcome_unknown"):
        if ownership_issue(row) or saved.get("thread_id") != original.session_id:
            raise CodexError("archive_outcome_unknown", "Verify the previous unarchive in Codex App.")
        row, archived = _reconcile_unknown(state, row, original, driver, binding, saved)
        if not archived:
            return False
    elif saved.get("chancery_archived") is not True:
        return False
    status = _change(state, row, original, "followup", driver, binding, {})
    if status != "unarchived":
        raise CodexError("thread_unarchive_" + status, "Cannot restore the original Codex thread.")
    return True


def archive(state, task, reason, *, driver=None, options=None, expected=None, abort=None):
    """Run on the controller thread or take an exclusive cold task lease."""
    try:
        if abort is not None and abort():
            return "skipped"
        with ExitStack() as stack:
            lease = None
            if driver is None:
                lease = state.leases.try_acquire("task", task, owner_id=uuid4().hex)
                if lease is None:
                    return "skipped"
                stack.enter_context(lease)
            with state.read() as db:
                row = select_operation(db, task)
                if reason == "idle" and load_json(row["head"]).get("closed"):
                    reason = "close"
                native, issue = candidate(db, row)
                if not issue and not _enabled(state, db, reason):
                    return "kept_visible"
            if issue:
                return issue if issue in ("already_archived", "outcome_unknown") else "skipped"
            if expected is not None and expected != native.session_id:
                return "skipped"
            binding = CodexBinding(task, row["operation_id"], row["turn_id"])
            return _change(state, row, native, reason, driver, binding, options or {}, lease, abort=abort)
    except Exception:
        # Visibility must never invalidate a committed terminal or local close.
        return "failed"

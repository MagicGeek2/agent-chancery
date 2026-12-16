"""Share the Codex history-reader process budget across all tasks in one MCP."""

from collections.abc import Callable
from dataclasses import dataclass
import heapq
from itertools import count
from math import inf
from threading import Condition, Thread

from chancery.native.process import ProcessExit


@dataclass
class _RetiringObservation:
    inspect: Callable[[bool], tuple[ProcessExit, list[dict]]]
    diagnose: Callable[[ProcessExit, list[dict], float | None], None]
    state: ProcessExit
    release_after: float
    check_after: float
    reported_processes: list[dict] | None = None


@dataclass(frozen=True)
class OriginalHistory:
    active: bool
    retryable: bool
    writer_state: ProcessExit | None
    blocked: bool = False


class CodexObservationBudget:
    # Real cross-process handshakes in the phase-0 captures took 0.38–0.52 s.
    # Two slots overlap that latency while spacing out the expensive launches.
    LIMIT = 2
    START_INTERVAL = 0.25
    REAP_INTERVAL = 0.1
    # Give an unverified exit another full transport-shutdown window.
    EXIT_QUARANTINE = 3.0
    LIVE_RECHECK = 1.0

    def __init__(self, clock):
        self._clock = clock
        self._condition = Condition()
        self._queue = []
        self._order = count()
        self._active = {}
        self._launching = None
        self._next_start = 0.0
        self._stopping = False
        self._worker = Thread(target=self._run, name="chancery-codex-observations", daemon=True)
        self._worker.start()

    def _available(self):
        return self._launching is None and len(self._active) < self.LIMIT

    def _reserve(self):
        slot = object()
        self._active[slot] = None
        self._launching = slot
        return slot

    def reserve(self, after):
        """Let an executor start immediately if no ready task is already queued."""
        with self._condition:
            now = self._clock()
            if (not self._stopping and self._available() and now >= max(after, self._next_start)
                    and (not self._queue or self._queue[0][0] > now)):
                return self._reserve()
            return None

    def submit(self, after, grant):
        with self._condition:
            if not self._stopping:
                ready = max(self._clock(), after)
                heapq.heappush(self._queue, (ready, next(self._order), grant))
                self._condition.notify()

    def waiting_for_slot(self):
        with self._condition:
            # An unknown exit has a bounded release time. A known live
            # process may keep its slot, so a retrying reader can still yield.
            return (len(self._active) >= self.LIMIT and self._launching is None
                    and all(retiring is None or retiring.state is ProcessExit.ALIVE
                            for retiring in self._active.values()) and bool(self._queue)
                    and max(self._next_start, self._queue[0][0]) <= self._clock())

    def started(self, slot):
        # Count from the actual spawn, even if preparing the connection took time.
        with self._condition:
            if self._launching is slot:
                self._launching = None
                self._next_start = self._clock() + self.START_INTERVAL
                self._condition.notify()

    def release(self, slot, *, inspect=None, diagnose=None):
        retiring = None
        if inspect is not None:
            state, _ = inspect(True)
            if state is not ProcessExit.EXITED:
                now = self._clock()
                deadline = now + self.EXIT_QUARANTINE if state is ProcessExit.UNKNOWN else inf
                retiring = _RetiringObservation(inspect, diagnose, state, deadline, now)
        with self._condition:
            if slot not in self._active:
                return
            if retiring is not None:
                self._active[slot] = retiring
            else:
                del self._active[slot]
            if self._launching is slot:
                self._launching = None
            self._condition.notify()

    def stop(self):
        with self._condition:
            self._stopping = True
            self._queue.clear()
            self._condition.notify()

    def join(self, timeout):
        self._worker.join(timeout)

    def _reap(self, slot, observation):
        now = self._clock()
        state, processes = observation.inspect(observation.state is ProcessExit.ALIVE or now >= observation.release_after)
        if state is ProcessExit.EXITED:
            self.release(slot)
            return
        if state is not observation.state:
            with self._condition:
                observation.state = state
            observation.release_after = now + self.EXIT_QUARANTINE if state is ProcessExit.UNKNOWN else inf
        if state is ProcessExit.ALIVE:
            if processes != observation.reported_processes:
                observation.diagnose(state, processes, None)
                observation.reported_processes = processes
            observation.check_after = self._clock() + self.LIVE_RECHECK
        elif now >= observation.release_after:
            observation.diagnose(state, processes, self.EXIT_QUARANTINE)
            self.release(slot)
        else:
            observation.check_after = self._clock() + self.REAP_INTERVAL

    def _run(self):
        while True:
            retiring = None
            with self._condition:
                while not self._stopping:
                    now = self._clock()
                    checks = [(min(status.release_after, status.check_after), slot, status)
                              for slot, status in self._active.items() if status is not None]
                    delay = None
                    if checks:
                        due, retire_slot, status = min(checks, key=lambda check: check[0])
                        delay = due - now
                        if delay <= 0:
                            retiring = retire_slot, status
                            break
                    if self._available() and self._queue:
                        due = max(self._next_start, self._queue[0][0])
                        remaining = due - now
                        if remaining <= 0:
                            _, _, grant = heapq.heappop(self._queue)
                            slot = self._reserve()
                            break
                        delay = remaining if delay is None else min(delay, remaining)
                    self._condition.wait(delay)
                else:
                    return
            if retiring is not None:
                self._reap(*retiring)
            else:
                grant(slot)


def read_original_history(service, lease, ref, native, row, *, cancel=False, audit=None):
    """Read the original thread and, on explicit request, cancel its verified active turn."""
    from contextlib import contextmanager, nullcontext
    from dataclasses import replace
    from hashlib import sha256
    import time
    from uuid import uuid4

    from chancery.common import ToolError
    from chancery.state import StateError
    from chancery.native import NativeError, encode
    from chancery.native.process import native_writer_state
    from chancery.native.transport import observe_transport_start
    from chancery.permissions.source import source_text
    from chancery.state.modeb_projection import identity, native_binding, select_operation, turn_record
    from chancery.state.modeb_schema import load_json
    from chancery.state.modeb_store import (
        TerminalEvidence, WriteEvidence, read_turn_config, read_turn_transcript, steer_actions,
        steer_conflict, steer_state,
    )
    from .codex import CodexBinding, CodexDriver, CodexError, ReceiveStopped
    from .delegation_state import require_attached

    connection, epoch = uuid4().hex, row["owner_epoch"]
    binding = CodexBinding(ref.task_id, ref.operation_id, ref.turn_id)
    ended = row["terminal_kind"]
    terminal_basis = load_json(row["terminal_basis"] or "{}")
    confirmed_writer_exit = (ended == "interrupted" and terminal_basis.get("source") == "process"
                             and terminal_basis.get("event") == "original_native_process_exit")
    published = False
    verified_home = False
    history_read = False
    retryable = False
    answer_retry = False
    answer_reason = None
    original_active = False
    writer_state = None
    cancel_attempt = None
    cancel_bytes = 0
    cancel_rpc = None
    cancel_binding = replace(binding, action_id=uuid4().hex, attempt_no=1)

    @contextmanager
    def guard(_binding):
        if service.stopped.is_set():
            raise ReceiveStopped()
        lease.verify()
        with service.native_access(ref, selected, read_only=not cancel):
            yield

    def record(evidence):
        frame = evidence.get("frame")
        method = evidence.get("method")
        proof = {"seq": evidence.get("receive_seq", 0), "method": method,
                 "sha256": sha256(source_text(frame).encode()).hexdigest()}
        if (evidence.get("direction") == "in" and method in ("thread/items/list", "thread/items/read")
                and evidence.get("thread_id") == native.session_id):
            entries = (frame.get("result") or {}).get("data")
            if isinstance(entries, list):
                items = []
                for entry in entries:
                    item = entry.get("item", {})
                    if (entry.get("outputDeferred", False) is False and item.get("type") == "agentMessage"
                            and item.get("phase") == "final_answer" and isinstance(text := item.get("text"), str)):
                        items.append({"turn_id": entry.get("turnId"), "item_id": item.get("id"),
                                      "sha256": sha256(text.encode()).hexdigest()})
                proof["answer_items"] = items
        return proof

    def verify_exited():
        if (native.native_turn_id is None or
                native_writer_state(native.writer_process_identity) is not ProcessExit.EXITED):
            raise ToolError("owner_unavailable", "The original Codex writer exit is unverified", **identity(ref))

    def authorize(frame, method, action_binding, is_action):
        nonlocal cancel_attempt, cancel_bytes, cancel_rpc
        if not is_action and method == "thread/items/read":
            params = frame.get("params") or {}
            item_ids = params.get("itemIds")
            if (not verified_home or params.get("threadId") != native.session_id
                    or not native.native_turn_id or params.get("turnId") != native.native_turn_id
                    or not isinstance(item_ids, list) or len(item_ids) != 1 or not isinstance(item_ids[0], str)):
                raise ToolError("binding_mismatch", "The original Codex item read is outside its bound turn")
            return
        if not is_action and method in (
                "initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"):
            return
        if not cancel or not verified_home or method not in ("thread/resume", "turn/interrupt"):
            raise ToolError("binding_mismatch", "A Codex history reader cannot write native actions")
        verify_exited()
        with service.state.write(task=ref, epoch=epoch) as tx:
            saved = select_operation(tx._db, ref.task_id, operation_id=ref.operation_id)
            if (not saved["is_current"] or not saved["active"] or saved["terminal_kind"] is not None
                    or native_binding(turn_record(tx._db, ref)) != native):
                raise ToolError("binding_mismatch", "The original Codex operation changed", **identity(ref))
            if method == "thread/resume":
                return
            if (not is_action or driver.active_turn != native.native_turn_id or action_binding != cancel_binding
                    or frame.get("params") != {"threadId": native.session_id, "turnId": native.native_turn_id}):
                raise ToolError("binding_mismatch", "The recovered request does not target the original active turn")
            if cancel_attempt is not None:
                tx.recheck_armed(cancel_attempt, lease=lease)
                return
            raw = encode(frame)
            digest = sha256(raw).hexdigest()
            call = service.action_audit(tx, audit, ref)
            action = tx.begin_action(ref, "cancel", "cancel", digest, lease=lease, invocation_id=call,
                                     intent={"command": method, "native_rpc_id": frame["id"],
                                             "native_turn_id": native.native_turn_id,
                                             "source_ref": {"connection_id": connection, "owner_epoch": epoch}})
            armed = tx.arm(action, lease=lease)
            if not armed.may_send:
                raise ToolError("send_unconfirmed", "The original cancel already has a durable attempt")
            cancel_attempt, cancel_bytes, cancel_rpc = armed.action, len(raw), frame["id"]

    def steering(bound):
        if (bound.task_id, bound.operation_id, bound.turn_id) != (ref.task_id, ref.operation_id, ref.turn_id):
            return {}
        with service.state.read() as db:
            return {action["client_id"]: "conflict" if steer_conflict(action) else steer_state(action)
                    for action in steer_actions(db, ref.turn_id)}

    def receive(event):
        nonlocal ended, published, native, original_active, cancel_attempt, answer_retry, answer_reason
        if (event.get("kind") == "initialized" and event.get("connection_id") == connection
                and (tracker := driver._server.transport.process_tracker) is not None):
            tracker.observe()
        same_home = verified_home or driver._codex_home == native.home
        if not same_home or (event.get("task_id"), event.get("operation_id"), event.get("turn_id"),
                event.get("thread_id"), event.get("connection_id"), event.get("owner_epoch")) != (
                ref.task_id, ref.operation_id, ref.turn_id, native.session_id, connection, epoch):
            return
        turn_id = event.get("native_turn_id")
        kind = event["kind"]
        if kind == "write_receipt" and event["method"] == "turn/interrupt" and cancel_attempt is not None:
            if (turn_id, event.get("action_id"), event.get("rpc_id")) == (
                    native.native_turn_id, cancel_binding.action_id, cancel_rpc):
                phase = {"written": "sent", "not_written": "not_sent", "unknown": "unknown"}[event["write_status"]]
                count = cancel_bytes if phase == "sent" else 0 if phase == "not_sent" else None
                with service.state.write(task=ref, epoch=epoch) as tx:
                    cancel_attempt = tx.record_write(cancel_attempt, WriteEvidence(
                        phase, count, event.get("code", "native_transport"), cancel_rpc, zero_effect=phase == "not_sent",
                    ), lease=lease)
            return
        if kind == "diagnostic" and not ended and event["method"] in (
                "thread/read", "thread/turns/list", "thread/items/list"):
            if ((turn_id is None or turn_id == native.native_turn_id)
                    and event["code"] in ("native_turn_association_missing", "native_turn_association_ambiguous",
                                         "native_history_invalid", "native_rpc_error", "native_rpc_timeout",
                                         "native_protocol_unsupported", "native_history_terminal_unconfirmed")):
                evidence = event.get("native_record_ref") or {}
                raw_error = event.get("raw_error") or {}
                rpc_code = raw_error.get("code") if isinstance(raw_error, dict) else None
                with service.state.write(task=ref, epoch=epoch) as tx:
                    saved = turn_record(tx._db, ref)
                    progress = load_json(saved["progress"])
                    progress.setdefault("stage", {})["native_history"] = {
                        "code": event["code"], "method": evidence.get("method") or event["method"],
                        "connection_id": connection,
                        "owner_epoch": epoch, **{key: evidence[key] for key in ("seq", "sha256") if key in evidence},
                    }
                    if type(rpc_code) is int:
                        progress["stage"]["native_history"]["native_rpc_code"] = rpc_code
                    if event["code"] == "native_rpc_timeout" or rpc_code == -32603:
                        previous = load_json(saved["progress"]).get("stage", {}).get("native_history") or {}
                        progress["stage"]["native_history"]["attempt"] = previous.get("attempt", 0) + 1
                    tx.record_turn_summary(ref, native, through_seq=saved["last_seq"],
                                           transcript=read_turn_transcript(saved), progress=progress)
            return
        if not verified_home or not turn_id or native.native_turn_id not in (None, turn_id):
            return
        if kind == "turn_bound" and native.native_turn_id is None:
            if event.get("client_user_message_id") != native.client_user_message_id:
                return
            native = replace(native, native_turn_id=turn_id)
            with service.state.write(task=ref, epoch=epoch) as tx:
                config = read_turn_config(row["config"], row["selection"], ref.operation_id, native.connection_id)
                tx.bind_turn(ref, native, config)
        if kind == "recovered_active" and event["method"] == "thread/turns/list" and turn_id == native.native_turn_id:
            original_active = True
            evidence = event.get("native_record_ref") or {}
            if evidence.get("sha256"):
                with service.state.write(task=ref, epoch=epoch) as tx:
                    saved = turn_record(tx._db, ref)
                    progress = load_json(saved["progress"])
                    progress.setdefault("stage", {})["recovered_active_history"] = {
                        "connection_id": connection, "owner_epoch": epoch,
                        "native_turn_id": turn_id, "seq": evidence["seq"], "sha256": evidence["sha256"],
                    }
                    tx.record_turn_summary(ref, native, through_seq=saved["last_seq"],
                                           transcript=read_turn_transcript(saved), progress=progress)
        if kind == "native_start" and event["method"] == "thread/turns/list" and turn_id == native.native_turn_id:
            evidence = event.get("native_record_ref") or {}
            if evidence.get("sha256"):
                with service.state.write(task=ref, epoch=epoch) as tx:
                    saved = turn_record(tx._db, ref)
                    progress = load_json(saved["progress"])
                    if "native_start_evidence" not in progress:
                        progress["native_start_evidence"] = {
                            "kind": event["method"], "started_at": event.get("started_at"),
                            "native_record_ref": {"source": "codex_app_server", "method": event["method"],
                                                  "sequence": evidence["seq"], "sha256": evidence["sha256"],
                                                  "connection_id": connection, "owner_epoch": epoch,
                                                  "native_turn_id": turn_id},
                        }
                        tx.record_turn_summary(ref, native, through_seq=saved["last_seq"],
                                               transcript=read_turn_transcript(saved), progress=progress)
        if kind == "steer_item" and event["method"] == "thread/items/list":
            evidence = event.get("native_record_ref") or {}
            if evidence.get("sha256") and turn_id == native.native_turn_id:
                with service.state.write(task=ref, epoch=epoch) as tx:
                    tx.record_steer_item(ref, native, event["client_user_message_id"], event["item_id"],
                                         evidence["sha256"], lease=lease, history=True)
        if kind == "terminal" and not ended:
            basis = {"source": "codex", "event": event["method"], "native_state": event["stop_reason"],
                     "source_ref": {"connection_id": connection, "owner_epoch": epoch, "native_turn_id": turn_id}}
            evidence = event.get("native_record_ref") or {}
            if evidence.get("sha256"):
                basis["sha256"] = evidence["sha256"]
                basis["sequence"] = evidence["seq"]
            if detail := event.get("terminal_basis"):
                if reason := detail.get("reason"):
                    basis["reason"] = reason
                if status := detail.get("thread_status_ref"):
                    basis["source_ref"]["thread_status"] = {
                        key: status[key] for key in ("seq", "sha256") if key in status
                    }
            state = event["state"]
            outcome = None if state == "completed" else "unknown" if state == "cancelled" else "failed"
            with service.state.write(task=ref, epoch=epoch) as tx:
                tx.record_terminal(ref, TerminalEvidence(state, native, basis), defer_completion=state == "completed",
                                   outcome=outcome)
                if (cancel_attempt is not None and cancel_attempt.phase == "sent" and state == "cancelled"
                        and event["method"] == "turn/completed" and evidence.get("sha256")):
                    cancel_attempt = tx.record_write(cancel_attempt, WriteEvidence(
                        "confirmed", cancel_bytes, "native_prompt_cancelled", cancel_rpc,
                        native_confirmed=True, source_sha256=evidence["sha256"],
                    ), lease=lease)
            ended = state
        if kind == "answer" and (ended == "completed" or confirmed_writer_exit):
            evidence = event.get("native_record_ref") or {}
            final = event.get("final") is True
            if final:
                text = event.get("text")
                if not isinstance(text, str):
                    return
                expected = {"turn_id": turn_id, "item_id": event.get("item_id"), "sha256": sha256(text.encode()).hexdigest()}
                if (event["method"] != evidence.get("method") or expected not in evidence.get("answer_items", ())
                        or not evidence.get("seq")):
                    return
            else:
                answer_reason = event["reason"]
                answer_retry = (answer_reason in ("native_write_intent_unavailable", "native_rpc_timeout", "native_rpc_error")
                                and not event.get("observation_unrecoverable"))
            with service.state.write(task=ref, epoch=epoch) as tx:
                if evidence.get("seq") and evidence.get("sha256"):
                    saved = turn_record(tx._db, ref)
                    progress = load_json(saved["progress"])
                    progress.setdefault("stage", {})["native_answer"] = {
                        "method": evidence.get("method") or event["method"],
                        "seq": evidence["seq"], "sha256": evidence["sha256"],
                        "connection_id": connection, "owner_epoch": epoch, "native_turn_id": turn_id,
                        **({"reason": answer_reason} if not final else {}),
                    }
                    tx.record_turn_summary(ref, native, through_seq=saved["last_seq"],
                                           transcript=read_turn_transcript(saved), progress=progress)
                if final:
                    tx.publish_answer(ref, text)
                elif ended == "completed":
                    tx.note_codex_answer_observation(ref, answer_reason)
            published = final

    selected = load_json(row["selection"]).get("settings", {}).get("resolved", {})
    settings = service.native_settings(ref.provider, selected)
    driver = CodexDriver(
        workspace=row["workspace"], connection_id=connection, owner_epoch=epoch,
        record=record, emit=receive, owner_guard=guard, authorize_write=authorize,
        prepare_prompt=None, prepare_callback_error=lambda *_: None, reply_attempted=lambda *_: False,
        steer_states=steering,
        binary=settings.get("codex_binary") or "codex", home=settings.get("codex_home"),
        permissions=settings["permissions"] if cancel else None,
        nested_delegation="deny", managed_turns=True,
        rpc_timeout=settings.get("native_rpc_timeout", 30.0), write_timeout=10.0,
    )
    def temporary(error):
        if not isinstance(error, CodexError):
            return False
        raw = error.raw_error if isinstance(error.raw_error, dict) else {}
        return (error.code in ("native_rpc_timeout", "native_write_intent_unavailable")
                or error.code == "native_rpc_error" and raw.get("code") == -32603)

    try:
        require_attached(row)
        if cancel:
            verify_exited()
        transport = driver._server.transport
        transport.launch_guard = lambda: service.native_access(ref, selected, read_only=not cancel)
        with observe_transport_start(lambda opened: opened.track_observation_processes()) if cancel else nullcontext():
            driver.open(binding, thread_id=native.session_id)
        if driver._codex_home != native.home:
            if cancel:
                raise ToolError("binding_mismatch", "The Codex recovery home differs from the original", **identity(ref))
            return OriginalHistory(False, False, None, blocked=True)
        verified_home = True
        writer_state = native_writer_state(native.writer_process_identity)
        turn_id = driver.recover_turn(binding, native.client_user_message_id, native.native_turn_id,
                                      saved_terminal=bool(ended), answer_pending=ended == "completed" or confirmed_writer_exit,
                                      owner_exited=writer_state is ProcessExit.EXITED)
        history_read = driver.recovery_error is None or answer_reason is not None
        retryable = temporary(driver.recovery_error)
        if cancel and not ended:
            if (turn_id != native.native_turn_id or not driver.recovery_original_in_progress
                    or driver.recovery_error is not None or driver.recovery_other_turn_active):
                raise ToolError("owner_unavailable", "Codex did not confirm the exact original active turn", **identity(ref))
            driver.resume(binding)
            verify_exited()
            turn_id = driver.recover_turn(binding, native.client_user_message_id, native.native_turn_id, owner_exited=True)
            if not ended:
                if (turn_id != native.native_turn_id or driver.active_turn != turn_id or
                        not driver.recovery_original_in_progress or driver.recovery_error is not None
                        or driver.recovery_other_turn_active):
                    raise ToolError("owner_unavailable", "The restored writer could not confirm the original active turn",
                                    **identity(ref))
                driver.interrupt(cancel_binding, turn_id)
        until = time.monotonic() + (3 if (cancel or (original_active and not ended)) else settings.get("native_rpc_timeout", 30.0))
        while (turn_id and not published and not answer_retry and not service.stopped.is_set() and time.monotonic() < until
               and (((cancel or original_active) and not ended) or driver.has_answer_read(turn_id) or driver.has_steer_read(turn_id))):
            if not driver.poll(.1) and driver._eof:
                break
    except (NativeError, ToolError, OSError, StateError, ReceiveStopped) as exc:
        # No authenticated terminal means the operation must remain unsettled.
        if cancel and cancel_attempt is None:
            if isinstance(exc, ToolError):
                raise
            raise ToolError("owner_unavailable", "Could not recover the original Codex writer", **identity(ref)) from exc
        retryable = temporary(exc)
        if isinstance(exc, (ToolError, StateError, ReceiveStopped)):
            history_read = False
    finally:
        driver._server.transport.stop_writes(observation=True)
        if not cancel and published:
            lease.close()
        if not cancel and driver._server.transport.process_tracker is not None:
            driver._server.transport.process_tracker.observe_retiring()
        driver.shutdown()
        if (verified_home and history_read and not service.stopped.is_set() and ended == "completed"
                and not published and not (answer_retry or retryable)):
            try:
                with service.state.write(task=ref, epoch=epoch) as tx:
                    current = select_operation(tx._db, ref.task_id, operation_id=ref.operation_id)
                    if current["active"] and not service.stopped.is_set():
                        tx.finish_codex_answer(ref, reason=answer_reason or "native_final_answer_missing")
            except StateError:
                if not service.stopped.is_set():
                    raise
    if cancel:
        return cancel_attempt is not None
    retry = not published and (retryable or answer_retry)
    return OriginalHistory(original_active and not ended, retry, writer_state,
                           blocked=service.stopped.is_set() or not verified_home or (
                               ended == "completed" and not history_read and not retry))

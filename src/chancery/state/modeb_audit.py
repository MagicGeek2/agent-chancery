"""Selective MCP audit and durable stdout proofs for a Mode B root."""

from hashlib import sha256
from contextlib import ExitStack, suppress
from dataclasses import asdict, replace
import os
from pathlib import Path
import re
from queue import Empty
import sqlite3
from time import monotonic, monotonic_ns, time_ns

from chancery.providers import CALLER_HOSTS, EXECUTOR_PROVIDERS
from chancery.api.audit import AuditCall as InMemoryCall, AuditLog, PUBLISH_BATCH_SIZE, SAVE_ERRORS, STORE_ERRORS
from chancery.api.schema import MUTATING
from chancery.common import ToolError, decode_cursor, encode_cursor, fingerprint, is_utf8
from chancery.hosts import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT
from chancery.hosts.codex_wait import uuid
from . import StateBusy, is_maintenance_pending_error, write_busy
from .modeb_locks import LeaseIdentity
from .modeb_schema import FORMAT, dump_json, load_json, read_meta
from .modeb_store import (
    AUDIT_RPC_LIMIT, AuditCall as StoreCall, ModeBError, ModeBTransaction, RecipientProof, Ref,
    audit_rpc_json, resolve_ref,
)

COVERAGE = "mutations_host_proofs_failures_v1"
READ_BATCH = 64
_PROVIDERS = EXECUTOR_PROVIDERS
_RANK = {None: 0, "host_proof": 1, "mutation": 2, "failure": 3}
_LABEL = re.compile(r"[a-zA-Z0-9_.:-]{1,128}")
_SHA = re.compile(r"[0-9a-f]{64}")
_COMPLETION_TIMING = ("poll_ms", "stdout_ms", "slow_stacks")
LONG_POLL_AUDIT_MS = 1000.0


def _label(value, default):
    return value if isinstance(value, str) and _LABEL.fullmatch(value) else default


def _identifier(value):
    return isinstance(value, str) and 0 < len(value) <= 1024 and "\0" not in value and is_utf8(value)


def _rpc(value):
    if type(value) is int and -(2**63) <= value < 2**63 or isinstance(value, str) and is_utf8(value):
        return value
    return None


def _full_write(output, ceiling=None):
    size = output.get("frame_bytes")
    written = output.get("bytes_written")
    return (output.get("flushed") is True and output.get("is_error", False) is False
            and type(size) is int and type(written) is int and 0 < size == written
            and (ceiling is None or size <= ceiling))


def needs_persistence(call, effects=None, write_status=None):
    """Promote at admission, decoration and stdout completion.

    effects holds the persistence classes observed at the current stage.
    write_status is supplied only when stdout has reached a terminal outcome.
    """
    with call._lock:
        output = call._output
        effects = effects or ()
        if isinstance(effects, str):
            effects = (effects,)
        if (call.tool in MUTATING or call.refresh or "mutation" in effects
                or output.get("catalog_probed") or output.get("quota_probed")):
            kind = "mutation"
        elif ("host_proof" in effects or call.host_wait_registered
              or call.codex_events and output.get("client_info", {}).get("name") == "codex-mcp-client"
              or call.watch_read or call.schedule_read or call.claude_wakeup):
            kind = "host_proof"
        else:
            kind = None
        if ("failure" in effects or output.get("is_error") or output.get("audit_errors")
                or write_status is not None and (write_status != "flushed" or not _full_write(output))):
            kind = "failure"
        if _RANK[kind] > _RANK[call.classification]:
            call.classification = kind
        # Genuine long polls and sampled slow reads qualify even without a host proof;
        # sub-second read-only polls keep Mode B's zero-WAL-write read path.
        # Pure cold-read info(refresh=False) calls are also exempt from unsolicited
        # handler-only slow_stacks WAL writes (v5 Section 2.3 cold-read invariant).
        poll_ms = call._timing.get("poll_ms")
        long_poll = isinstance(poll_ms, (int, float)) and not isinstance(poll_ms, bool) and poll_ms >= LONG_POLL_AUDIT_MS
        slow = call._timing.get("slow_stacks")
        pure_cold_info = (
            call.tool == "info"
            and not call.refresh
            and call.classification is None
            and isinstance(slow, dict)
            and set(slow.keys()) <= {"handler"}
        )
        return call.classification is not None or (bool(slow) and not pure_cold_info) or long_poll


class AuditCall(InMemoryCall):
    def __init__(self, log, rpc_id, tool, args, client, meta, started, ingress_ms, *, caller=None):
        super().__init__(log, rpc_id, tool, args, client, meta, started, ingress_ms, caller=caller)
        self.received_ns = time_ns()
        self.audit_rpc = _rpc(rpc_id)
        self.audit_rpc_json = None if self.audit_rpc is None else audit_rpc_json(self.audit_rpc)
        self.classification = None
        self.watch_read = self.schedule_read = None
        self.schedule_reply = False
        self.claude_wakeup = False
        self.host_session = self.host_context = None
        self.delivery_proofs = []
        self.notice_group = None
        self.publication_events = ()
        self.publish_effect = None
        self.finalizers = []
        self.parent_invocation = None
        self._discarded = False
        self.refresh = isinstance(args, dict) and args.get("refresh") is True
        scope_fields = ("request_key",) if tool == "dispatch" else ("task_id", "turn_id", "request_id", "request_key")
        self.request_scope = {key: args[key] for key in scope_fields
                              if isinstance(args, dict) and _identifier(args.get(key))}
        self.workspace = None
        needs_persistence(self)

    def record_workspace(self, value):
        if not _identifier(value):
            return
        try:
            path = Path(os.path.abspath(Path(value).expanduser())).resolve(strict=True)
            if path.is_dir() and _identifier(workspace := str(path)):
                self.workspace = workspace
        except (OSError, RuntimeError, ValueError):
            pass

    def stack(self, stage, frames):
        # The stdio sampler supplies only filename basenames, lines and function names.
        summary = [
            [{"file": _label(frame["file"], "unknown"), "line": frame["line"],
              "function": _label(frame["function"], "unknown")} for frame in thread[-8:]]
            for thread in frames[:2] if thread
        ]
        with self._lock:
            if summary and not self._written:
                stacks = self._timing.setdefault("slow_stacks", {})
                if len(stacks) < 4:
                    stacks.setdefault(stage, summary)

    def digest(self, args):
        # Question answers can have sensitive inputs. The frozen store already
        # takes the complete reply digest separately for its own idempotency.
        if self.tool == "respond" and isinstance(args.get("content", {}).get("answers"), dict):
            args = {**args, "content": {**args["content"], "answers": {}}}
        self.input_sha256 = fingerprint(args)

    def admission_audit(self, ref=None, *, final=False):
        """Pass this DTO to ReserveRequest.audit in the same admission transaction."""
        _, binding, measured, output = self._snapshot()
        host = "codex" if self.host_client() == "codex-mcp-client" else self.caller.family
        identity = {"v": 1, "caller_family": self.caller.family, "caller_identity_source": self.caller.source}
        if self.caller.handshake_family is not None:
            identity["handshake_caller_family"] = self.caller.handshake_family
        if self.caller.source != "conflict" and host in CALLER_HOSTS:
            identity["host"] = host
        if self.host_session:
            identity["host_session"] = self.host_session
        if self.host_context:
            identity["host_context"] = self.host_context
        for key in ("client_info", "client_meta"):
            if output.get(key):
                identity[key] = output[key]
        if key := self.request_scope.get("request_key"):
            identity["request_key"] = key
        if self.workspace is not None:
            identity["workspace"] = self.workspace
        lineage = {key: value for key, value in (self.request_scope | binding).items()
                   if key in ("task_id", "operation_id", "turn_id", "request_id", "action_id") and _identifier(value)}
        if self.parent_invocation:
            lineage["invocation_id"] = self.parent_invocation
        if lineage:
            identity["lineage"] = lineage
        provider = binding.get("provider")
        timing = {"v": 1, "received_ns": self.received_ns}
        if final:
            timing.update({key: measured[key] for key in ("done_ns", "elapsed_us", *_COMPLETION_TIMING)
                           if key in measured})
        return StoreCall(self.invocation_id, self.log.connection_id, _label(self.tool, "unknown_tool"),
                         self.classification or ("host_proof" if final else "mutation"), ref,
                         provider if provider in _PROVIDERS else None, self.audit_rpc, identity, self.input_sha256,
                         timing, self.audit_rpc_json)

    def ensure_durable(self, tx: ModeBTransaction, *, ref=None, final=False):
        """Enlist a side effect and its invocation in the caller's fenced transaction."""
        if not needs_persistence(self):
            needs_persistence(self, "mutation")
        row = tx._db.execute("SELECT connection_id,op FROM call_audit WHERE invocation_id=?",
                             (self.invocation_id,)).fetchone()
        if row is None:
            tx.insert_call_audit(self.admission_audit(ref, final=final))
        elif row["connection_id"] != self.log.connection_id or (
                ref is not None and row["op"] != tx._resolve(ref)["op_pk"]):
            raise ToolError("audit_unavailable", "The invocation is already bound to another operation or connection.")

    def admit(self, tx: ModeBTransaction, **identity):
        needs_persistence(self, "mutation")
        self.bind(**identity)
        ref = _ref(identity)
        self.ensure_durable(tx, ref=ref)
        with self._lock:
            self._output["admitted"] = True

    def audit_effect(self, tx: ModeBTransaction, ref: Ref, *, tool: str, stage: str) -> str:
        """Enlist a read-triggered business write with its own operation scope.

        A mixed wait can already have a connection-scoped proof in the
        database. Its origin cannot be rebound to a task by a recovery write.
        """
        from uuid import uuid4

        needs_persistence(self, "mutation")
        audit = self.admission_audit(ref)
        identity = {**audit.identity, "lineage": {"invocation_id": self.invocation_id}}
        effect = replace(audit, invocation_id=uuid4().hex, tool=tool, ref=ref, provider=ref.provider,
                         classification="mutation", identity=identity)
        tx.insert_call_audit(effect)
        tx.publish_call_audit(effect.invocation_id, {"v": 1, "stage": stage})
        return effect.invocation_id

    def before_probe(self, *_args):
        needs_persistence(self, "mutation")
        with self.log.state.write(notify=False) as tx:
            self.ensure_durable(tx)

    def record_catalog_probe(self, status, reason):
        super().record_catalog_probe(status, reason)
        if status in (None, "unknown", "timeout", "empty", "error", "auth_required") or (
                status in ("unverified", "unsupported") and reason is not None):
            self.record_error("catalog_probe", _label(reason, "catalog_probe_failed"), None)
        else:
            needs_persistence(self, "mutation")

    def record_quota_probe(self, provider, outcome, reason, elapsed_ms):
        super().record_quota_probe(provider, outcome, reason, elapsed_ms)
        if outcome not in ("observed", "partial"):
            self.record_error("quota_probe", _label(reason, "quota_probe_failed"), None)
        else:
            needs_persistence(self, "mutation")

    def record_error(self, stage, code, message, **identity):
        self.bind(**identity)
        # Exception messages and raw native/stdio data are outside the audit whitelist.
        error = {"stage": _label(stage, "handler"), "code": _label(code, "internal_error")}
        with self._lock:
            if error in self._output.get("audit_errors", ()):
                return
            self._output["audit_errors"] = [*self._output.get("audit_errors", ()), error]
            self._output["audit_failure_at_ns"] = time_ns()
            self.classification = "failure"
            finished = self._published or self._discarded
        if finished:
            self.log.late_failure(self, error)

    def record_frame(self, payload):
        if needs_persistence(self):
            with self._lock:
                self._output["wire_sha256"] = sha256(payload).hexdigest()

    def written(self, status, frame_bytes, accepted_bytes, error=None, *, payload=None):
        with self._lock:
            if self._written:
                return
            self._output.update(write_status=status, frame_bytes=frame_bytes, bytes_written=accepted_bytes,
                                flushed=status == "flushed")
            self._timing.update(done_ns=time_ns(), elapsed_us=(monotonic_ns() - self.started) // 1000)
            self._written = True
        persist = needs_persistence(self, write_status=status)
        if not persist:
            with self._lock:
                persist = self.classification is not None
                self._discarded = not persist
        if persist:
            if payload is not None:
                self.record_frame(payload)
            self.log.enqueue(self)
        else:
            self.log.release(self)

    def publication(self):
        with self._lock:
            saved = self._output.copy()
            kind = self.classification or "host_proof"
            stage = "stdout" if not _full_write({**saved, "is_error": False}) else "tool"
            code = "incomplete_stdout" if stage == "stdout" else _label(
                (saved.get("error") or {}).get("code"), "internal_error")
            if saved.get("handler_error_type"):
                stage, code = "handler", "internal_error"
            if errors := saved.get("audit_errors"):
                stage, code = errors[-1]["stage"], errors[-1]["code"]
            output = {key: saved[key] for key in ("is_error", "flushed", "frame_bytes", "bytes_written",
                                                  "write_status", "wire_sha256", "diagnostic") if key in saved}
            if action := self._identity.get("action_id"):
                output["action_id"] = action
            if delivery := saved.get("operation_delivery"):
                output["operation_delivery"] = delivery
            body_sha = saved.get("host_body_sha256")
            if body_sha:
                output["receipt_sha256"] = body_sha
            output["v"] = 1
            if self.codex_events and self.host_client_unlocked() == "codex-mcp-client":
                output["host_observations"] = [list(item[:3]) for item in self.codex_events]
            if self.host_wait_registered:
                output["host_wait_registered"] = True
            if self.watch_read:
                output["watch_read"] = True
            if self.schedule_read:
                output["schedule_read"] = True
            if self.claude_wakeup:
                output["claude_wakeup"] = True
            if self.notice_group:
                output["delivery_proofs"] = self.notice_group
            elif self.delivery_proofs:
                output["delivery_proofs"] = self.delivery_proofs
            if not self.notice_group and _identifier(notice := saved.get("notification_id")):
                output["notification_id"] = notice
            if kind == "failure":
                output.update(stage=stage, code=code)
                if errors:
                    output["reason"] = code
                at = saved.get("audit_failure_at_ns") or time_ns()
            else:
                at = None
                if saved.get("quota_probed"):
                    output.update(stage="quota_probe", code=saved["quota_outcome"])
                elif saved.get("catalog_probed"):
                    output.update(stage="catalog_probe", code=saved["catalog_status"])
            return kind, output, at

    def host_client_unlocked(self):
        return self._output.get("client_info", {}).get("name")


def _ref(binding):
    task, op, turn, provider = (binding.get(key) for key in ("task_id", "operation_id", "turn_id", "provider"))
    if _identifier(task) and _identifier(op) and provider in _PROVIDERS and (turn is None or _identifier(turn)):
        return Ref(task, op, turn, provider)
    return None


def _bound_ref(db, binding):
    ref = _ref(binding)
    if ref is None:
        return None
    try:
        resolve_ref(db, ref)
    except RuntimeError:
        return None
    return ref


_CALLS = """
    SELECT c.*,t.task_id,o.operation_id,b.turn_id
    FROM call_audit c LEFT JOIN operation o ON o.id=c.op
    LEFT JOIN task t ON t.id=o.task AND t.provider=o.provider LEFT JOIN turn b ON b.op=o.id
"""


def _record(row):
    ident = load_json(row["identity_json"])
    lineage = ident.get("lineage", {})
    result = {key: row[key] for key in ("invocation_id", "published_seq", "connection_id", "tool", "provider", "class")}
    result.update({key: lineage.get(key, row[key]) for key in ("task_id", "operation_id", "turn_id")})
    output = result["output"] = load_json(row["output_json"])
    output.pop("queue_receipt", None)
    if "write_status" in output:
        output.setdefault("write_status_scope", "mcp_response")
    result.update(identity=ident, jsonrpc_id=load_json(row["rpc"], limit=AUDIT_RPC_LIMIT) if row["rpc"] is not None else None,
                  input_sha256=row["input_sha"].hex() if row["input_sha"] is not None else None,
                  timing=load_json(row["timing_json"]), read_candidate=bool(row["read_candidate"]))
    return result


def _failure(record, output, at):
    scope = {key: record.get(key) for key in ("invocation_id", "connection_id", "tool", "provider", "task_id",
                                              "operation_id", "turn_id")}
    return {**scope, "at_ns": at, "audit_errors": [{**output}]}


class _PublicationEffectError(Exception):
    pass


def _publication_busy(exc):
    return (
        write_busy(exc)
        or isinstance(exc, StateBusy)
        or is_maintenance_pending_error(exc)
        or (isinstance(exc, ModeBError) and exc.code == "busy")
    )


class ModeBAuditLog(AuditLog):
    """Retain the bounded publication queue and discard ordinary reads at stdout."""

    call_type = AuditCall

    def __init__(self, state):
        super().__init__(state)
        self._failures = {}
        self._finishing = {}

    def enqueue(self, call):
        if call.finalizers:
            with self._lock:
                self._finishing[call.invocation_id] = call
        super().enqueue(call)

    def close(self, seconds):
        super().close(seconds)
        if self._worker.is_alive():
            return
        with self._lock:
            pending, self._finishing = self._finishing, {}
        for call in pending.values():
            self._finalize(call)

    @staticmethod
    def _finalize(call):
        for finish in call.finalizers:
            with suppress(OSError, RuntimeError):
                finish()
        call.finalizers.clear()

    def dirty(self, _call):
        # Published stdout evidence is immutable. Late diagnostics use their own invocation.
        return

    def release(self, call):
        with self._lock:
            if (name := self._reserved.pop(call.invocation_id, None)) is not None:
                self._capacity[name]["count"] -= 1
                self._lock.notify_all()

    def _write_publication(self, tx, call, publication):
        kind, output, at = publication
        db = tx._db
        existing = db.execute("SELECT published_seq FROM call_audit WHERE invocation_id=?",
                              (call.invocation_id,)).fetchone()
        if existing is not None and existing[0] is not None:
            return existing[0]
        tx._cache_large_audit_rpc(call.audit_rpc_json)
        if existing is None:
            _, binding, _, _ = call._snapshot()
            # Observational reads use lineage only. Linking the physical operation
            # would advance the task revision just for observing it.
            ref = _bound_ref(db, binding) if call.classification is not None else None
            prepared = call.admission_audit(ref, final=True)
            seq = tx.publish_new_call_audit(prepared, output, classification=kind, failure_ns=at)
        else:
            completion = call.admission_audit(final=True).timing
            seq = tx.publish_call_audit(call.invocation_id, output, classification=kind, failure_ns=at, timing=completion)
        if _full_write(output):
            for ref, key, revision, facts in call.publication_events:
                self.state.notification_store.publish_event(tx, ref, key, revision, facts)
        if call.publish_effect is not None:
            try:
                call.publish_effect(tx, call, output)
            except Exception as exc:
                if _publication_busy(exc) or isinstance(exc, OSError):
                    raise
                raise _PublicationEffectError from exc
        if call.host_wait_registered:
            tx.delete_meta("host", f"wait/{call.invocation_id}")
        return seq

    def _publish_or_defer(self, call):
        while True:
            publication = call.publication()
            try:
                with self.state.write(notify=False) as tx:
                    self._write_publication(tx, call, publication)
                break
            except _PublicationEffectError as exc:
                # The proof transaction rolled back. Preserve the stdout
                # evidence with its diagnostic and abandon the rejected effect.
                call.publish_effect = None
                call.record_error("publish_effect", getattr(exc.__cause__, "code", "delivery_effect_failed"), None)
            except (*SAVE_ERRORS, ToolError) as exc:
                call.record_error("publish", "audit_unavailable", None)
                with self._lock:
                    self._failures[call.invocation_id] = call
                    if _publication_busy(exc) or isinstance(exc, OSError):
                        self._deferred.append(call)
                        return False
                    self._finishing.pop(call.invocation_id, None)
                    if len(self._failures) > sum(item["limit_count"] for item in self._capacity.values()):
                        self._failures.pop(next(iter(self._failures)))
                self._finalize(call)
                self.release(call)
                return False
        self._committed(call, publication)
        if tx._audit_checkpoint:
            self.state.checkpoint_large_audit()
        return True

    def _committed(self, call, publication):
        with call._lock:
            call._published = True
            late = (call._output.get("audit_errors") or [None])[-1]
            changed = (call._output.get("audit_failure_at_ns") or 0) > (publication[2] or 0)
        with self._lock:
            self._failures.pop(call.invocation_id, None)
            self._finishing.pop(call.invocation_id, None)
        self._finalize(call)
        self.release(call)
        if (call.codex_events or call.host_wait_registered or call.publish_effect is not None
                or call.claude_wakeup or call.publication_events):
            self.state.changes.publish(host_only=call.publish_effect is None and not call.publication_events)
        if late and changed:
            self.late_failure(call, late)

    @staticmethod
    def _batchable(call):
        # Effects may invoke callbacks and cannot be run again after another
        # call's rollback. Only group independent, bounded read receipts.
        return (call.classification == "host_proof" and not call.publication_events
                and call.publish_effect is None and not call.finalizers and not call.host_wait_registered
                and not call.codex_events and not call.claude_wakeup
                and not (isinstance(call.rpc_id, str) and len(call.rpc_id) > 1024))

    def _publish_ready(self, first):
        if not self._batchable(first):
            return self._publish_or_defer(first)
        batch = [first]
        following = None
        while len(batch) < PUBLISH_BATCH_SIZE:
            try:
                call = self._queue.get_nowait()
            except Empty:
                break
            if not self._batchable(call):
                following = call
                break
            batch.append(call)
        if len(batch) == 1:
            self._publish_or_defer(first)
        else:
            snapshots = [(call, call.publication()) for call in batch]
            try:
                with self.state.write(notify=False) as tx:
                    for call, publication in snapshots:
                        self._write_publication(tx, call, publication)
            except (*SAVE_ERRORS, ToolError):
                for call in batch:
                    self._publish_or_defer(call)
            else:
                for call, publication in snapshots:
                    self._committed(call, publication)
        if following is not None:
            self._publish_or_defer(following)

    def late_failure(self, call, error):
        _, identity, _, _ = call._snapshot()
        diagnostic = AuditCall(self, None, call.tool, {}, {}, {}, monotonic_ns(), 0, caller=call.caller)
        diagnostic.parent_invocation = call.invocation_id
        diagnostic.workspace = call.workspace
        diagnostic.record_error(error["stage"], error["code"], None, **identity)
        with self._lock:
            # The original record's proof cannot be changed. Bound the follow-on
            # writes separately and leave a visible failure if that lane is full.
            if not self._stop.is_set() and self._reserve(diagnostic, "updates"):
                self._queue.put(diagnostic)
                self._lock.notify_all()
            else:
                self._failures[diagnostic.invocation_id] = diagnostic
                if len(self._failures) > sum(item["limit_count"] for item in self._capacity.values()):
                    self._failures.pop(next(iter(self._failures)))

    def _pending_failures(self, provider=None, operation_id=None):
        with self._lock:
            calls = tuple(self._failures.values())
        for call in calls:
            _, scope, _, saved = call._snapshot()
            if (provider is not None and scope.get("provider") != provider
                    or operation_id is not None and scope.get("operation_id") != operation_id):
                continue
            if errors := saved.get("audit_errors"):
                yield {**_failure({"invocation_id": call.invocation_id, "connection_id": self.connection_id,
                                  "tool": call.tool, **scope}, errors[-1], saved["audit_failure_at_ns"]),
                       "pending": True}

    def errors(self, operation_id):
        if operation_id is None:
            return []
        failures = list(self._pending_failures(operation_id=operation_id))
        try:
            with self.state.read() as db:
                for row in db.execute(_CALLS + " WHERE o.operation_id=? AND c.failure_ns IS NOT NULL",
                                      (operation_id,)):
                    record = _record(row)
                    output = {key: record["output"][key] for key in ("stage", "code") if key in record["output"]}
                    failures.append(_failure(record, output, row["failure_ns"]))
        except STORE_ERRORS:
            pass
        return failures

    def page(self, provider, cursor, limit, *, include_probes=False):
        generation = self.state.generation
        prefix = [FORMAT, generation.root_id, generation.install_epoch, provider]
        if include_probes:
            prefix.append("include_probes")
        cut = _decode_cursor(cursor, prefix) if cursor is not None else None
        failures = [failure for failure in self._pending_failures(provider)
                    if include_probes or failure["tool"] != "agent_program_probe"]
        try:
            with self.state.read() as db:
                if cut is None:
                    through = db.execute("SELECT coalesce(max(published_seq),0) FROM call_audit").fetchone()[0]
                    before = through + 1
                else:
                    through, before = cut
                rows = db.execute(_CALLS + """
                    WHERE c.published_seq<=? AND c.published_seq<? AND (? IS NULL OR c.provider=?)
                    AND (? OR c.tool<>'agent_program_probe')
                    ORDER BY c.published_seq DESC LIMIT ?
                """, (through, before, provider, provider, include_probes, limit + 1)).fetchall()
                pointer = read_meta(db, "host", f"last-failure/{provider or 'all'}")
                if pointer is not None:
                    latest = db.execute(_CALLS + " WHERE c.invocation_id=?", (pointer["invocation_id"],)).fetchone()
                    if latest is not None and not include_probes and latest["tool"] == "agent_program_probe":
                        latest = db.execute(_CALLS + """
                            WHERE c.failure_ns IS NOT NULL AND c.tool<>'agent_program_probe'
                            AND (? IS NULL OR c.provider=?) ORDER BY c.failure_ns DESC LIMIT 1
                        """, (provider, provider)).fetchone()
                    if latest is not None and latest["failure_ns"] is not None:
                        record = _record(latest)
                        output = {key: record["output"][key] for key in ("stage", "code") if key in record["output"]}
                        failures.append(_failure(record, output, latest["failure_ns"]))
        except STORE_ERRORS as exc:
            raise ToolError("source_unavailable", "Call audit storage could not be read.",
                            latest_audit_failure=max(failures, key=lambda row: row["at_ns"], default=None)) from exc
        cursor = encode_cursor([*prefix, through, rows[limit - 1]["published_seq"]]) if len(rows) > limit else None
        return {"coverage": COVERAGE, "records": [_record(row) for row in rows[:limit]], "through_seq": through,
                "next_cursor": cursor, "latest_audit_failure": max(failures, key=lambda row: row["at_ns"], default=None)}


def _decode_cursor(value, prefix):
    try:
        if not isinstance(value, str) or len(value) > 1024 or not value.isascii():
            raise ValueError
        *scope, through, before = decode_cursor(value)
        if scope != prefix or type(through) is not int or type(before) is not int or not 0 < before <= through < 2**63:
            raise ValueError
        if value != encode_cursor([*prefix, through, before]):
            raise ValueError
    except (ValueError, TypeError, RecursionError) as exc:
        raise ToolError("invalid_cursor", "Call cursor is invalid or bound to another selection.") from exc
    return through, before


def _read_audits(db, epoch, *, through=None, limit=READ_BATCH + 1):
    frontier = read_meta(db, "host", "read-frontier")
    after = frontier["published_seq"] if frontier and frontier["install_epoch"] == epoch else 0
    return db.execute("""
        SELECT * FROM call_audit WHERE read_candidate=1 AND published_seq>?
          AND (? IS NULL OR published_seq<=?) ORDER BY published_seq LIMIT ?
    """, (after, through, through, limit)).fetchall()


def _proof_rows(db, state, call):
    from chancery.hosts.modeb import current_event, delivery_rows, group_observes, interaction, valid_subscription

    out, ident = load_json(call["output_json"]), load_json(call["identity_json"])
    if CODEX_CEILING_BYTES is None or not _full_write(out, CODEX_CEILING_BYTES):
        return
    wire_sha = out.get("wire_sha256")
    if not isinstance(wire_sha, str) or not _SHA.fullmatch(wire_sha) or ident.get("host") != "codex":
        return
    client = out.get("client_info", ident.get("client_info", {}))
    meta = out.get("client_meta", ident.get("client_meta", {}))
    if not isinstance(client, dict) or not isinstance(meta, dict):
        return
    thread = uuid(meta.get("threadId"))
    context = ident.get("host_context")
    if (client.get("name") != "codex-mcp-client" or not thread or thread != ident.get("host_session") or not context):
        return
    for ticket, key, revision in out.get("host_observations", ()):
        rows = delivery_rows(db, ticket=ticket, key=key, revision=revision)
        for row in rows:
            if (not valid_subscription(state, row) or row["host"] != "codex"
                    or (row["session"], row["context"]) != (thread, context)
                    or call["op"] not in (None, row["op"]) or row["delivery_state"] in ("consumed", "suppressed")
                    or out.get("notification_id") not in (None, row["notification_id"])
                    or not group_observes(db, state, out, row)
                    or interaction(row) and not current_event(db, row)):
                continue
            yield row, RecipientProof("codex", call["connection_id"], thread, context), out


def _verify_read_batch(tx, state, through, leases):
    from chancery.hosts.modeb import interaction, mark_interaction_read
    from chancery.hosts.modeb_codex import mark_group_read

    db, epoch = tx._db, state.generation.install_epoch
    rows = _read_audits(db, epoch, through=through)
    changed_threads = set()
    last = None
    for call in rows[:READ_BATCH]:
        for row, recipient, output in _proof_rows(db, state, call):
            if interaction(row):
                if not mark_interaction_read(state, tx, row, recipient, output, leases):
                    # Roll back the whole batch if an original claim still holds its lease.
                    raise _ProofBusy
                mark_group_read(tx, row, output)
            else:
                state.notification_store.consume(tx, row["notification_id"], recipient,
                                                 invocation_id=call["invocation_id"])
            changed_threads.add(recipient.session)
        last = call["published_seq"]
    if last is not None:
        tx.put_meta("host", "read-frontier", {"v": 1, "install_epoch": epoch, "published_seq": last})
    return len(rows) <= READ_BATCH, changed_threads


class _ProofBusy(Exception):
    pass


def _verify_reads(state, deadline, *, threads=None):
    """Verify global published order. The batch and its frontier commit together."""
    if CODEX_CEILING_BYTES is None:
        return True
    with state.read() as db:
        if not _read_audits(db, state.generation.install_epoch, limit=1):
            return True
        through = db.execute("SELECT max(published_seq) FROM call_audit").fetchone()[0]
    while (remaining := deadline - monotonic()) > 0:
        try:
            with ExitStack() as leases, state.write(timeout=min(READ_WRITE_TIMEOUT, remaining)) as tx:
                done, changed = _verify_read_batch(tx, state, through, leases)
        except _ProofBusy:
            return False
        except (ModeBError, sqlite3.OperationalError) as exc:
            if not _publication_busy(exc):
                raise
            return False
        if threads is not None:
            threads.update(changed)
        if done:
            return True
    return False


def wait_lease_key(connection):
    return f"mcp-connection:{connection}"


def wait_facts(state, connection, session, context, bindings, lease):
    return {"v": 1, "install_epoch": state.generation.install_epoch, "conn": connection,
            "session": session, "context": context, "bindings": bindings, "lease": asdict(lease.identity)}


def pending_waits(state, db, session, context):
    waiting, stale = set(), []
    for key, value in db.execute("SELECT k,value FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'"):
        facts = load_json(value)
        if (facts.get("session"), facts.get("context")) != (session, context):
            continue
        if (facts.get("install_epoch") == state.generation.install_epoch and
                state.active_lease_matches("host", wait_lease_key(facts["conn"]), LeaseIdentity(**facts["lease"]))):
            waiting.update(facts["bindings"])
        else:
            stale.append(key)
    return waiting, stale

"""Mode B's unified read snapshot and the semantic turn write barriers."""

from dataclasses import asdict
from datetime import UTC, datetime
import sqlite3
from threading import Lock
import time

from chancery.common import ToolError, decode_cursor, encode_cursor, fingerprint
from chancery.permissions.modeb import interaction_heads, read_permission

from . import write_busy
from .modeb_schema import load_json
from .modeb_store import (
    ModeBError, NativeBinding, Ref, prepare_answer, read_answer_page, read_turn_binding, read_turn_config,
    read_turn_transcript, resolve_ref,
)
from .modeb_usage import pending_usage, turn_usage, usage_stream
from .transcript import NativeSources, SourceRef, SourceUnavailable, SummaryTranscript


_HEAD = """
    SELECT t.task_id,t.provider,t.workspace,t.project_key,t.owner_id,t.owner_epoch,t.revision,t.created_us,
        t.startup,t.head,t.id AS task_key,o.operation_id,o.kind,o.accepted_us,o.request_key,o.selection,o.receipt,
        o.business,o.facts,o.is_current,o.active,b.turn_id,b.connection_id,b.owner_epoch AS turn_epoch,
        b.binding,b.config,b.attribution,b.terminal_kind,b.terminal_basis,b.terminal_us,b.progress,b.last_seq,
        c.state AS capacity_state,c.basis AS release_basis,p.phase AS prompt_phase,
        (SELECT phase FROM action a WHERE a.task=t.id AND a.kind='close' ORDER BY a.id DESC LIMIT 1) AS close_phase
    FROM task t JOIN operation o ON o.task=t.id AND o.provider=t.provider
    LEFT JOIN turn b ON b.op=o.id
    LEFT JOIN capacity c ON c.op=o.id
    LEFT JOIN action p ON p.op=o.id AND p.scope_key='prompt:'||o.id
"""
_PAGE_FIELDS = ("text", "offset", "next_offset", "total_characters", "eof", "snapshot_sha256")
_TERMINAL_PROGRESS = {"completed", "failed", "cancelled", "interrupted", "closed", "stopped"}


def ref_for(row):
    return Ref(row["task_id"], row["operation_id"], row["turn_id"], row["provider"])


def native_binding(row):
    binding = read_turn_binding(row)
    return NativeBinding(binding["home"], binding["session_id"], row["connection_id"], row["turn_epoch"],
                         row["prompt_seq"], load_json(row["native_turn"]) if row["native_turn"] else None,
                         binding.get("prompt_rpc_id"), binding.get("client_user_message_id"),
                         binding.get("basis"), row["turn_id"])


def identity(ref):
    return asdict(ref)


def _timestamp(value):
    return datetime.fromtimestamp(value / 1_000_000, UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def tool_error(exc):
    details = {}
    if exc.code == "snapshot_changed":
        details["snapshot_sha256"] = exc.current_sha256
    if exc.capacity is not None:
        details["capacity"] = asdict(exc.capacity)
    return ToolError("binding_mismatch" if exc.code == "invalid_scope" else exc.code, str(exc), **details)


def select_operation(db, task_id, *, operation_id=None, turn_id=None, provider=None):
    condition, params = ["t.task_id=?"], [task_id]
    for name, value in (("o.operation_id", operation_id), ("b.turn_id", turn_id), ("t.provider", provider)):
        if value is not None:
            condition.append(f"{name}=?")
            params.append(value)
    if operation_id is None and turn_id is None:
        condition.append("o.is_current=1")
    row = db.execute(_HEAD + " WHERE " + " AND ".join(condition), params).fetchone()
    if row is None:
        if db.execute("SELECT 1 FROM task WHERE task_id=?", (task_id,)).fetchone() is None:
            raise ToolError("task_not_found", "Task does not exist", task_id=task_id)
        raise ToolError("binding_mismatch", "Operation and turn must belong to the specified task",
                        task_id=task_id, operation_id=operation_id, turn_id=turn_id)
    return row


def turn_record(db, ref):
    resolve_ref(db, ref)
    return db.execute("""
        SELECT b.*,b.owner_epoch AS turn_epoch,o.provider,o.operation_id,o.selection,a.sha AS answer_sha
        FROM operation o JOIN turn b ON b.op=o.id LEFT JOIN answer_blob a ON a.op=b.op WHERE o.operation_id=?
    """, (ref.operation_id,)).fetchone()


def turn_model(config):
    for section in ("effective", "thread_settings"):
        fields = config.get(section)
        evidence = fields.get("model") if isinstance(fields, dict) else None
        if isinstance(evidence, dict) and isinstance(evidence.get("value"), str):
            return evidence
    return {}


def sent_prompt_sha(intent):
    if intent is None:
        return None
    return load_json(intent).get("arguments", {}).get("parameters", {}).get("prompt_text_sha256")


def _action_state(row):
    return {"intent": "not_started", "attempting": "unknown", "sent": "written", "confirmed": "written",
            "not_sent": "not_written", "unknown": "unknown", None: "not_started"}[row["prompt_phase"]]


def wait_complete(head):
    return not head.get("answer_pending") and (head["prompt_terminal"] or not head["in_flight"])


class ModeBProjection:
    def __init__(self, state, *, live=None, native_sources=None, register_source_root=None):
        self.state = state
        self.live = live
        self.sources = native_sources if native_sources is not None else NativeSources()
        self.register_source_root = register_source_root

    def head(self, db, row, *, summary=False):
        ref = ref_for(row)
        progress = load_json(row["progress"]) if row["progress"] is not None else {}
        progress = {**progress, "source": "durable", "last_durable_seq": row["last_seq"] or 0}
        current = self.live(ref) if self.live is not None and row["is_current"] and row["active"] else None
        if current is not None and current["epoch"] != row["owner_epoch"]:
            current = None
        lease_live = current is not None
        if not lease_live and row["active"] and row["owner_id"] is not None:
            from .modeb_locks import LeaseIdentity

            head = load_json(row["head"])
            if head.get("lease") is not None:
                lease_live = self.state.active_lease_matches(
                    "task", ref.task_id, LeaseIdentity(**head["lease"]), owner_id=row["owner_id"],
                    claim_id=head.get("claim_id"),
                )
        if current is not None and (current["through_seq"] > (row["last_seq"] or 0)
                                    or current["progress"].get("phase") == "degraded"):
            progress.update(current["progress"], source="live")
        elif row["active"] and not lease_live:
            if row["owner_id"] is not None:
                progress.update(phase="interrupted", reason=progress.get("reason") or "owner_lease_unavailable")
            else:
                progress.update(phase="queued")
        progress.setdefault("phase", row["terminal_kind"] or "starting")
        progress["through_seq"] = current["through_seq"] if progress["source"] == "live" else row["last_seq"] or 0

        action, terminal = _action_state(row), row["terminal_kind"]
        closed = row["close_phase"] == "confirmed" or load_json(row["head"]).get("closed") is True
        attribution = load_json(row["attribution"]) if row["attribution"] is not None else {}
        requests = [] if terminal or not row["active"] else interaction_heads(
            db, ref, reply_available=lease_live and row["turn_epoch"] == row["owner_epoch"],
        )
        pending = [item for item in requests if item["state"] in ("pending", "not_sent")]
        observation_ended = (row["active"] and (progress["phase"] in ("interrupted", "degraded")
                                               or row["business"] == "unknown"))
        answer_pending = (ref.provider == "codex" and terminal == "completed" and row["active"]
                          and attribution.get("final") is not True and lease_live)
        if closed and row["is_current"] and ref.provider == "dsh":
            status = "closed"
        elif answer_pending:
            status = "running"
            progress["phase"] = "answer_pending"
        elif terminal:
            status = "cancelled" if terminal in ("cancelled", "canceled", "interrupted") else terminal
        elif row["release_basis"] == "not_sent":
            status = "failed"
        elif row["capacity_state"] == "held_unknown" or observation_ended:
            status = "unknown"
        elif pending and lease_live:
            status = "waiting_for_user" if any(x["kind"] == "question" for x in pending) else "waiting_for_approval"
        else:
            status = "running" if action == "written" else "starting"

        facts = {
            **identity(ref), "workspace": row["workspace"], "request_key": row["request_key"], "state": status,
            "in_flight": bool(row["active"]), "progress": progress,
            "prompt_terminal": terminal is not None, "terminal_kind": terminal,
            "final": attribution.get("final") is True, "answer_attribution": attribution,
            "business_outcome": row["business"], "task_closed": closed,
            "acceptance": "accepted", "write_status": action, "write_status_scope": "business_action",
            "native_prompt_send_unknown": action == "unknown", "accepted_at": _timestamp(row["accepted_us"]),
            "pending_requests": pending, "durable_revision": row["revision"],
        }
        if not summary:
            facts["configuration"] = read_turn_config(row["config"], row["selection"], row["operation_id"],
                                                      row["connection_id"])
            facts["attached"] = lease_live
        if terminal is not None:
            facts["terminal_basis"] = load_json(row["terminal_basis"])
        if answer_pending:
            facts["answer_pending"] = True
        if row["close_phase"] is not None:
            facts["native_close"] = {"state": row["close_phase"]}
        elif closed and ref.provider != "dsh":
            facts["native_close"] = "unconfirmed"
            facts["native_session_closed"] = False
        if observation_ended:
            facts["observation_ended"] = True
            facts["observation_end_basis"] = {"reason": progress.get("reason") or "observation_unavailable"}
        if facts["in_flight"]:
            category = ("send_unconfirmed" if action == "unknown" else "observation_unknown" if observation_ended
                        else status if status.startswith("waiting_for") else "in_flight")
            facts["attention"] = {"category": category, "reason": progress.get("reason") or status}
        facts["revision"] = fingerprint(facts)
        return facts

    def status(self, task_id, *, ref=None, audit=None):
        with self.state.read() as db:
            row = select_operation(db, task_id, operation_id=ref.operation_id if ref else None,
                                   turn_id=ref.turn_id if ref else None, provider=ref.provider if ref else None)
            head = self.head(db, row)
        if hasattr(audit, "bind"):
            audit.bind(**identity(ref_for(row)))
        return head

    def page_tasks(self, provider=None, cursor=None, limit=20, *, scope="all", state_filter="all",
                   view="full", owner_key=None):
        if (provider not in (None, "codex", "kimi", "dsh", "agy") or type(limit) is not int or not 1 <= limit <= 100
                or scope not in ("all", "mine") or state_filter not in ("all", "active")
                or view not in ("full", "summary")):
            raise ToolError("invalid_params", "Invalid Mode B task page parameters")
        generation = self.state.generation
        stamp = [generation.format, generation.root_id, generation.install_epoch, provider, scope,
                 owner_key if scope == "mine" else None, state_filter]
        before = None
        if cursor is not None:
            try:
                fields = decode_cursor(cursor)
                if (not isinstance(fields, list) or fields[:-1] != stamp or encode_cursor(fields) != cursor
                        or type(fields[-1]) is not int or not 0 < fields[-1] < 2**63):
                    raise ValueError
                before = fields[-1]
            except (ValueError, TypeError, IndexError) as exc:
                raise ToolError("invalid_cursor", "Task cursor belongs to another filter, owner or generation") from exc
        terms, params = ["o.is_current=1"], []
        if provider is not None:
            terms.append("t.provider=?")
            params.append(provider)
        if scope == "mine":
            terms.append("""EXISTS (SELECT 1 FROM operation f JOIN capacity a ON a.op=f.id
                          WHERE f.task=t.id AND f.kind='dispatch' AND a.caller_key=?)""")
            params.append(owner_key)
        if state_filter == "active":
            terms.append("o.active=1")
        if before is not None:
            terms.append("t.id<?")
            params.append(before)
        with self.state.read() as db:
            rows = db.execute(_HEAD + " WHERE " + " AND ".join(terms) + " ORDER BY t.id DESC LIMIT ?",
                              (*params, limit+1)).fetchall()
            tasks = [self.head(db, row, summary=view == "summary") for row in rows[:limit]]
        cursor = encode_cursor([*stamp, rows[limit-1]["task_key"]]) if len(rows) > limit else None
        return {"tasks": tasks, "next_cursor": cursor, **({"scope": "mine"} if scope == "mine" else {})}

    def wait_snapshot(self, refs, pinned):
        buckets = {name: [] for name in ("completed", "in_flight", "needs_interaction", "unknown")}
        seen = set()
        with self.state.read() as db:
            for index, original in enumerate(refs):
                wanted = pinned.get(index, original)
                try:
                    row = select_operation(db, **wanted)
                except ToolError as exc:
                    if len(refs) == 1 and exc.code == "binding_mismatch":
                        raise
                    buckets["unknown"].append({**wanted, "reason": exc.code})
                    continue
                actual = ref_for(row)
                pinned[index] = identity(actual)
                if actual in seen:
                    continue
                seen.add(actual)
                head = self.head(db, row)
                if wait_complete(head):
                    group = "completed"
                elif head["state"] == "unknown":
                    group = "unknown"
                elif any(request["respondable"] for request in head["pending_requests"]):
                    group = "needs_interaction"
                else:
                    group = "in_flight"
                buckets[group].append(head)
        return buckets

    def _permission_result(self, db, row, ref, request_id, offset, limit, snapshot_sha256, audit):
        from chancery.tasks.reads import _page

        if not row["is_current"]:
            raise ToolError("binding_mismatch", "Permission must belong to the current turn", **identity(ref))
        if hasattr(audit, "bind"):
            audit.bind(**identity(ref), request_id=request_id)
        text, review, source, latest = read_permission(db, self.state.store, ref, request_id, snapshot_sha256)
        body = {**identity(ref), "request_id": request_id, "source": "permission_operation_details",
                "review_sha256": review.review_sha, "source_snapshot_sha256": review.source_sha,
                "snapshot_native_frontier": review.latest_frontier, "latest_native_frontier": latest,
                "updates_after_snapshot": latest > review.latest_frontier}
        if offset is None:
            return {**body, "readable_detail": True, "snapshot_ref": source}
        return {**body, **_page(text[offset:offset+limit], offset, review.source_sha, len(text), snapshot_sha256)}

    def result(self, task_id, section="answer", turn_id=None, request_id=None, offset=None, limit=12000,
               snapshot_sha256=None, *, transcript_view="summary", source_ref=None, audit=None):
        from chancery.tasks.reads import _json_page

        if (type(limit) is not int or not 1 <= limit <= 16_000
                or offset is not None and (type(offset) is not int or offset < 0)):
            raise ToolError("invalid_params", "Invalid result page offset or limit")
        if (transcript_view not in ("summary", "native") or section != "transcript"
                and (transcript_view != "summary" or source_ref is not None)
                or source_ref is not None and transcript_view != "native"):
            raise ToolError("invalid_params", "Native source selection requires a native transcript")
        with self.state.read() as db:
            row = select_operation(db, task_id, turn_id=turn_id)
            ref = ref_for(row)
            if request_id is not None:
                return self._permission_result(db, row, ref, request_id, offset, limit, snapshot_sha256, audit)
            offset = offset or 0
            if (offset or transcript_view == "native") and turn_id is None:
                raise ToolError("invalid_params", "This result requires its original turn_id", field="turn_id")
            if hasattr(audit, "bind"):
                audit.bind(**identity(ref))
            head = self.head(db, row)
            body = {**identity(ref), "source": section, "state": head["state"], "final": head["final"],
                    "answer_attribution": head["answer_attribution"], "business_outcome": head["business_outcome"],
                    "task_closed": head["task_closed"], "prompt_terminal": head["prompt_terminal"]}
            if section == "answer":
                try:
                    page = read_answer_page(db, ref, offset, limit, snapshot_sha256)
                except ModeBError as exc:
                    raise tool_error(exc) from exc
                return {**body, **{key: getattr(page, key) for key in _PAGE_FIELDS},
                        "final": page.final, "reason": page.reason}
            if section == "transcript":
                return {**body, **self._transcript(db, ref, row["workspace"], transcript_view, source_ref,
                                                   offset, limit, snapshot_sha256)}
            if section == "usage":
                value = turn_usage(db, ref)
            elif section == "configuration":
                value = head["configuration"]
            elif section == "actions":
                value = [dict(action) for action in db.execute("""
                    SELECT a.action_id,a.kind,a.phase,a.attempt FROM action a JOIN operation o ON o.id=a.op
                    WHERE o.operation_id=? ORDER BY a.id
                """, (ref.operation_id,))]
            elif section == "turns":
                value = [{"operation_id": entry["operation_id"], "turn_id": entry["turn_id"],
                          "terminal_kind": entry["terminal_kind"], "current": bool(entry["is_current"])}
                         for entry in db.execute("""
                    SELECT o.operation_id,b.turn_id,b.terminal_kind,o.is_current FROM task t
                    JOIN operation o ON o.task=t.id AND o.provider=t.provider LEFT JOIN turn b ON b.op=o.id
                    WHERE t.task_id=? ORDER BY o.id
                """, (ref.task_id,))]
            elif section in ("projection", "observation", "diagnostics"):
                value = head if section == "projection" else {key: head[key] for key in (
                    "progress", "terminal_basis", "observation_end_basis", "native_close",
                ) if key in head}
            else:
                raise ToolError("invalid_params", "Unknown Mode B result section", field="section")
            return {**body, **_json_page(value, offset, limit, snapshot_sha256)}

    def _transcript(self, db, ref, workspace, view, requested, offset, limit, want_sha):
        from chancery.tasks.reads import _json_page

        if ref.turn_id is None:
            raise ToolError("turn_not_found", "Select a bound original turn", task_id=ref.task_id)
        row = turn_record(db, ref)
        summary = SummaryTranscript(ref.turn_id, read_turn_transcript(row)).snapshot()
        refs = summary["source_refs"]
        metadata = {"transcript_view": view, "through_seq": summary["through_seq"]}
        if view == "summary":
            if not refs:
                metadata.update(source_status="unavailable", source_reason="no_native_source")
            else:
                metadata["source_status"] = "partial" if summary["omitted"]["source_refs"] else "unchecked"
            return {**metadata, **_json_page(summary, offset, limit, want_sha)}
        try:
            if not refs:
                raise SourceUnavailable("no_native_source")
            if not isinstance(requested, dict) or requested not in refs:
                raise SourceUnavailable("binding_mismatch")
            source = SourceRef(**requested)
            binding = read_turn_binding(row)
            if self.register_source_root is not None:
                self.register_source_root(ref.provider, workspace, binding["home"])
            prompt_sha = None
            if source.encoding in ("kimi-wire", "dsh-v4"):
                sent = db.execute("""
                    SELECT a.intent FROM operation o JOIN action a ON a.op=o.id AND a.scope_key='prompt:'||o.id
                    WHERE o.operation_id=? AND a.phase IN ('sent','confirmed')
                """, (ref.operation_id,)).fetchone()
                prompt_sha = sent_prompt_sha(sent["intent"]) if sent else None
            native = self.sources.read(source, ref, binding,
                                       load_json(row["native_turn"]) if row["native_turn"] is not None else None,
                                       prompt_sha256=prompt_sha)
        except (SourceUnavailable, TypeError, ValueError) as exc:
            reason = exc.reason if isinstance(exc, SourceUnavailable) else "binding_mismatch"
            raise ToolError("source_unavailable", "The original native range could not be verified",
                            **identity(ref), reason=reason, source_ref=requested,
                            summary={"task_id": ref.task_id, "turn_id": ref.turn_id,
                                     "section": "transcript", "transcript_view": "summary"}) from exc
        return {**metadata, "source_status": "verified", "range_sha256": source.range_sha256,
                **_json_page(native, offset, limit, want_sha)}


class TurnProjection:
    """One serial receive executor owns a turn. Published live heads are immutable."""

    def __init__(self, state, ref, native, *, clock=time.monotonic, changed=None):
        self.state, self.ref, self.native = state, ref, native
        self.clock, self.changed = clock, changed
        self.usage_stream = usage_stream(ref.provider, native.home, native.session_id)
        with state.read() as db:
            row = turn_record(db, ref)
        self.summary = SummaryTranscript(ref.turn_id, read_turn_transcript(row))
        configuration = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        self.model = turn_model(configuration).get("value")
        self.durable = row["last_seq"]
        self.progress = {key: value for key, value in load_json(row["progress"]).items()
                         if key not in ("source", "last_durable_seq", "observed_us")}
        self.progress.setdefault("phase", "running")
        self._progress_lock = Lock()
        self._visible = None
        self._last_preview = float("-inf")
        self._signature = None
        self._seq_by_kind = {}
        self._usage = {}
        self._seen = set()
        self._seen_order = []

    def live(self):
        with self._progress_lock:
            return self._visible

    def publish_live(self):
        now = self.clock()
        if now - self._last_preview < 30:
            return
        signature = fingerprint(self.progress)
        if signature == self._signature or self.summary.through_seq <= self.durable:
            return
        preview = {**self.progress, "observed_us": time.time_ns() // 1000}
        with self._progress_lock:
            self._last_preview, self._signature = now, signature
            self._visible = {"epoch": self.native.owner_epoch, "progress": preview,
                             "through_seq": self.summary.through_seq}
        if self.changed is not None:
            self.changed()

    def receive(self, seq, event=None, *, publish=True):
        self.summary.advance(seq)
        if event is None:
            return False
        key = (seq, event["kind"])
        if key in self._seen or seq <= self.durable and event["kind"] not in ("permission",):
            return False
        self._seen.add(key)
        self._seen_order.append(key)
        if len(self._seen_order) > 512:
            self._seen.remove(self._seen_order.pop(0))
        self.summary.add(seq, event)
        field = {"tool": "last_tool", "plan": "plan", "message": "preview"}.get(event["kind"])
        if field and seq >= self._seq_by_kind.get(field, 0):
            self._seq_by_kind[field] = seq
            if field == "preview":
                candidate = next((entry.get("excerpt") for entry in reversed(self.summary.entries)
                                  if entry["kind"] == "message"), None)
            elif field == "plan":
                candidate = event["steps"]
            else:
                candidate = {key: event[key] for key in ("tool_id", "title", "state")}
            self.progress[field] = candidate
        if publish:
            self.publish_live()
        return True

    def observe_usage(self, unit):
        if unit.ref != self.ref:
            raise ValueError("Usage does not belong to the original turn")
        # Replace a unit's uncommitted snapshot. Contradictory evidence is
        # handed to the ledger in order, even if it arrives before the barrier.
        key = unit.stream, unit.unit_key
        previous = self._usage.get(key)
        if previous is None:
            self._usage[key] = [unit]
        else:
            last = previous[-1]
            if last.counts == unit.counts and last.source_kind == unit.source_kind:
                return
            if len(previous) == 1 and last.source_kind == unit.source_kind and all(
                unit.counts.get(name, -1) >= count for name, count in last.counts.items()
            ):
                previous[0] = unit
            else:
                previous.append(unit)
        if sum(map(len, self._usage.values())) > 128:
            raise ModeBError("backpressure", "Too many unsettled native usage observations")

    def barrier(self, *, phase=None, reason=None, terminal=None, outcome=None, answer=None,
                final=False, answer_reason=None, command=None, config=None, expected_revision=None,
                answer_start_seq=None, defer_completion=False):
        prepared = prepare_answer(answer) if answer is not None else None
        # Clone the bounded in-memory view so a failed transaction cannot
        # expose a review SHA or answer reference that was rolled back.
        saved = self.summary.snapshot()
        summary = SummaryTranscript(self.ref.turn_id, saved)
        progress = dict(self.progress)
        if phase is not None:
            progress["phase"] = phase
        if reason is not None:
            progress["reason"] = reason
        elif phase in _TERMINAL_PROGRESS or phase == "running":
            progress.pop("reason", None)
        if final and answer_start_seq is not None:
            progress.pop("preview", None)
        through = summary.through_seq
        progress["observed_us"] = time.time_ns() // 1000

        deadline = time.monotonic() + 5
        while True:
            try:
                with self.state.write(expected_generation=self.state.generation, task=self.ref,
                                      expected_revision=expected_revision) as tx:
                    if terminal is not None:
                        tx.record_terminal(self.ref, terminal, outcome=outcome, defer_completion=defer_completion)
                        if not self._usage and not tx.has_turn_usage(self.ref):
                            if outcome == "failed":
                                tx.apply_usage(pending_usage(self.ref, self.usage_stream, state="unknown",
                                                             reason="native_usage_unavailable"))
                            else:
                                next_due = time.time_ns() // 1000 if self.ref.provider in ("kimi", "dsh") else None
                                tx.apply_usage(pending_usage(self.ref, self.usage_stream, next_due_us=next_due))
                    elif outcome is not None:
                        tx.record_outcome(self.ref, outcome, {"source": "observation", "reason": reason})
                    if prepared is not None and tx.publish_answer(
                        self.ref, prepared, final=final, reason=answer_reason,
                    ):
                        answer_ref = {"operation_id": self.ref.operation_id, "turn_id": self.ref.turn_id,
                                      "sha256": prepared.sha256}
                        summary.set_answer(max(1, through), answer_ref, {"final": final, "reason": answer_reason},
                                           start_seq=answer_start_seq)
                    for units in self._usage.values():
                        for unit in units:
                            tx.apply_usage(unit)
                    result = command(tx, summary) if command is not None else None
                    through = summary.through_seq
                    tx.record_turn_summary(self.ref, self.native, through_seq=through, transcript=summary.snapshot(),
                                           progress=progress, config=config)
                break
            except (sqlite3.OperationalError, ModeBError) as exc:
                if not (write_busy(exc) or isinstance(exc, ModeBError) and exc.code == "busy"):
                    raise
                if time.monotonic() >= deadline:
                    with self._progress_lock:
                        self._visible = {"epoch": self.native.owner_epoch, "through_seq": through,
                                         "progress": {"phase": "degraded", "reason": "storage_busy"}}
                    if self.changed is not None:
                        self.changed()
                    raise
                time.sleep(0.025)
                summary = SummaryTranscript(self.ref.turn_id, saved)
        self.summary, self.durable = summary, through
        self.progress = {key: value for key, value in progress.items() if key != "observed_us"}
        self._usage.clear()
        with self._progress_lock:
            self._visible = None
        return result

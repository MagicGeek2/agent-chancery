"""Fixed Mode B reviews and byte-preserving replies."""

from dataclasses import dataclass, field
from hashlib import sha256

from chancery.common import ToolError, fingerprint, rpc_id
from chancery.hosts.render import request_read_entry
from chancery.state.modeb_schema import dump_json, load_json
from chancery.state.modeb_store import Review
from .review import ALLOW, make_review
from .source import frontier, native_callback_envelope, no_duplicate_json, reference, source_text, validate_document, verified_source


@dataclass(frozen=True)
class ToolUpdate:
    seq: int
    raw: bytes
    data: dict

    @property
    def native_ref(self):
        return f"receive:{self.seq}:{sha256(self.raw).hexdigest()}"


@dataclass
class CallbackCapture:
    ref: object
    native: object
    seq: int
    raw: bytes
    frame: dict
    workspace: str
    kind: str = "permission"
    updates: list[ToolUpdate] = field(default_factory=list)
    evidence_complete: bool = True
    codex: object = None
    file_changes: list | None = None
    scope_native_record_ref: dict | None = None
    reply_pending: bool = False

    @property
    def request_id(self):
        return fingerprint([self.native.connection_id, self.frame["method"], self.frame["id"]])[:32]

    @property
    def method(self):
        return self.frame["method"]

    @property
    def params(self):
        return self.frame.get("params", {})

    @property
    def tool_id(self):
        if self.method == "session/request_permission":
            return self.params["toolCall"]["toolCallId"]
        if self.codex is not None:
            return self.params.get("itemId") or self.request_id
        return self.params.get("toolCallId") or self.request_id

    def document(self):
        scope = {"task_id": self.ref.task_id, "operation_id": self.ref.operation_id, "turn_id": self.ref.turn_id,
                 "session_id": self.native.session_id, "connection_id": self.native.connection_id}
        request_ref = f"receive:{self.seq}:{sha256(self.raw).hexdigest()}"
        binding = {**scope, "request_id": self.request_id, "native_request_id": self.frame["id"],
                   "tool_call_id": self.tool_id, "request_native_record_ref": request_ref}
        request = {**scope, "request_id": self.request_id, "native_request_id": self.frame["id"],
                   "kind": "permission" if self.method == "session/request_permission" else self.kind,
                   "method": self.method, "origin": "native_callback", "native_record_ref": request_ref,
                   "observed_sequence": self.seq, "params": self.params}
        updates = [{**scope, "observed_sequence": item.seq, "native_record_ref": item.native_ref, "data": item.data}
                   for item in self.updates]
        representation = "raw_updates" if self.method == "session/request_permission" else "native_callback_v1"
        result = {"representation": representation, "binding": binding, "request": request,
                  "updates": updates, "update_count": len(updates),
                  "first_ref": updates[0]["native_record_ref"] if updates else None,
                  "last_ref": updates[-1]["native_record_ref"] if updates else None}
        if self.codex is not None:
            result.update(scope_sha256=self.codex.scope_sha256, file_changes=self.file_changes)
            if self.scope_native_record_ref is not None:
                result["scope_native_record_ref"] = self.scope_native_record_ref
        return validate_document(result)

    def record(self, tx):
        fields = {"kind": self.kind, "tool_call_id": self.tool_id, "evidence_complete": self.evidence_complete}
        if self.codex is not None:
            fields["options"] = [{k: item[k] for k in ("option_id", "respondable") if k in item}
                                 for item in self.codex.options]
        else:
            options = self.params.get("options")
            fields["options"] = [{"option_id": item["optionId"], "kind": item.get("kind")}
                                 for item in options if isinstance(item, dict)
                                 and isinstance(item.get("optionId"), str)] if isinstance(options, list) else []
        request = tx.record_interaction(
            self.ref, part="request", body=self.raw, seq=self.seq, generation=1,
            conn=self.native.connection_id, request_id=self.request_id, method=self.method, rpc=self.frame["id"],
            binding=fields,
        )
        for item in self.updates:
            tx.record_interaction(
                self.ref, part="update", body=item.raw, seq=item.seq, generation=request.generation,
                conn=self.native.connection_id, request_id=self.request_id, part_key=f"receive:{item.seq}",
                binding={"kind": self.kind, "tool_call_id": self.tool_id, "native_record_ref": item.native_ref},
            )
        if not native_callback_envelope(self.frame, self.ref.provider):
            return None
        document = self.document()
        return tx.freeze_review(
            self.ref, self.request_id, (source_text(document) + "\n").encode("utf-8"),
            generation=request.generation, latest_frontier=frontier(document), defer_file_error=True,
        )

    def reply(self, review, *, review_sha256=None, source_snapshot_sha256=None,
              option_id=None, action=None, content=None):
        if review is None or not self.evidence_complete:
            raise ToolError("permission_review_required", "The original callback evidence is incomplete",
                            request_id=self.request_id)
        if self.kind == "permission":
            if (self.codex is None and review_sha256 and source_snapshot_sha256
                    and (review_sha256 != review.review_sha or source_snapshot_sha256 != review.source_sha)):
                raise ToolError("permission_changed", "Approval differs from the current native permission",
                                request_id=self.request_id)
            if review_sha256 != review.review_sha or source_snapshot_sha256 != review.source_sha:
                raise ToolError("permission_review_required", "Reply requires the current review and source SHA-256",
                                request_id=self.request_id)
            if self.codex is not None and not self.codex.options and action is None and option_id is None:
                raise ToolError("invalid_params", "Reply with an action from the original callback",
                                request_id=self.request_id, field="action")
        elif review_sha256 is not None or source_snapshot_sha256 is not None:
            raise ToolError("invalid_params", "Questions do not accept permission review digests",
                            request_id=self.request_id)
        action = "accept" if action is None else action
        if self.codex is not None:
            from chancery.native.codex.callbacks import build_reply

            return build_reply(self.codex, option_id=option_id, action=action, content=content)
        from .respond import _response

        result, choice = _response({"method": self.method}, {"params": self.params, "kind": self.kind},
                                   {"task_id": self.ref.task_id, "request_id": self.request_id},
                                   option_id=option_id, action=action, content=content)
        if choice in ALLOW:
            document = self.document()
            review_status = make_review(document["binding"], self.params, document,
                                        {"sha256": review.source_sha, "through_seq": review.latest_frontier,
                                         "update_count": document["update_count"]},
                                        review.latest_frontier, self.workspace, provider=self.ref.provider)
            if review_status["status"] not in ("ready", "full_read_required"):
                raise ToolError("permission_review_required", "The native approval scope could not be verified",
                                request_id=self.request_id, reason=review_status["reason"])
        return result


def callback_frame(raw):
    frame = no_duplicate_json(raw.decode("utf-8"))
    if (not isinstance(frame, dict) or not rpc_id(frame.get("id"))
            or not isinstance(frame.get("method"), str) or not isinstance(frame.get("params"), dict)):
        raise ValueError("Invalid native callback bytes")
    return frame


def _request_rows(db, operation_ids):
    placeholders = ",".join("?" for _ in operation_ids)
    return db.execute(f"""
        SELECT o.operation_id,i.id,i.op,i.parent,i.conn,i.file_rel,i.request_id,i.part,i.seq,i.sha,
               i.generation,i.binding,i.method,i.state,
               a.phase AS reply_phase,
               (SELECT max(u.seq) FROM interaction u WHERE u.parent=i.id AND u.part='update') AS latest_update,
               (SELECT json_extract(e.facts,'$.state') FROM delivery e
                WHERE e.op=o.id AND e.state='event' AND e.event_key='interaction_status'
                  AND json_extract(e.facts,'$.request_id')=i.request_id ORDER BY e.id DESC LIMIT 1) AS native_state
        FROM operation o JOIN interaction i ON i.op=o.id LEFT JOIN action a ON a.interaction=i.id AND a.kind='reply'
        WHERE o.operation_id IN ({placeholders}) AND i.part IN ('request','snapshot')
        ORDER BY i.id
    """, operation_ids)


def page_interaction_rows(db, operation_ids):
    rows = {operation_id: [] for operation_id in operation_ids}
    if rows:
        for row in _request_rows(db, tuple(rows)):
            rows[row["operation_id"]].append(row)
    return rows


def permission_snapshot_rows(rows):
    requests = {row["id"]: row for row in rows if row["part"] == "request"}
    snapshots = {}
    for row in rows:
        if row["part"] != "snapshot" or (parent := requests.get(row["parent"])) is None:
            continue
        if any(row[name] != parent[name] for name in ("op", "conn", "request_id")):
            continue
        key = row["request_id"]
        previous = snapshots.get(key)
        if previous is None or (row["seq"], row["id"]) > (previous["seq"], previous["id"]):
            snapshots[key] = {**dict(row), "request_seq": parent["seq"], "latest_update": parent["latest_update"]}
    return snapshots


def interaction_heads(db, ref, *, reply_available, rows=None):
    if rows is None:
        rows = _request_rows(db, (ref.operation_id,))
    requests = {}
    for row in rows:
        if row["part"] == "request":
            binding = load_json(row["binding"])
            requests[row["request_id"]] = {
                "request_id": row["request_id"], "kind": binding.get("kind", "permission"),
                "generation": row["generation"], "state": (row["state"]
                    if row["state"] in ("resolved", "unobservable", "confirmed", "ended", "answered", "reply_written")
                    else row["native_state"] or row["reply_phase"] or "pending"),
                "evidence_complete": binding.get("evidence_complete") is True and row["state"] != "unobservable",
                "latest_update": row["latest_update"] or 0,
                "options": binding.get("options", []),
                "method": row["method"], "respondable": False,
            }
        elif (request := requests.get(row["request_id"])) is not None:
            binding = load_json(row["binding"])
            latest_frontier = binding.get("latest_frontier", row["seq"])
            request.update(review_sha256=binding.get("review_sha"), source_snapshot_sha256=row["sha"].hex(),
                           latest_native_frontier=latest_frontier)
            request["respondable"] = (reply_available and request["evidence_complete"]
                                      and request["state"] in ("pending", "not_sent")
                                      and request["latest_update"] <= latest_frontier)
            if request["respondable"]:
                request["request_read"] = request_read_entry(ref.task_id, request["request_id"])
    return list(requests.values())


def read_permission(db, store, ref, request_id, want_sha=None, *, snapshot=None):
    row = snapshot if snapshot is not None else db.execute("""
        SELECT s.*,r.seq AS request_seq,
               (SELECT max(seq) FROM interaction u WHERE u.parent=r.id AND u.part='update') AS latest_update
        FROM operation o JOIN interaction r ON r.op=o.id AND r.part='request'
        JOIN interaction s ON s.parent=r.id AND s.op=r.op AND s.conn=r.conn
        WHERE o.operation_id=? AND r.request_id=? AND s.request_id=r.request_id AND s.part='snapshot'
            AND (? IS NULL OR s.part_key=?)
        ORDER BY s.seq DESC,s.id DESC LIMIT 1
    """, (ref.operation_id, request_id, want_sha, want_sha)).fetchone()
    if row is None:
        if db.execute("""
            SELECT 1 FROM interaction i JOIN operation o ON i.op=o.id
            WHERE i.part='request' AND i.request_id=? AND o.operation_id<>?
        """, (request_id, ref.operation_id)).fetchone():
            raise ToolError("binding_mismatch", "Request does not belong to the original operation",
                            request_id=request_id, task_id=ref.task_id)
        raise ToolError("source_unavailable", "The fixed permission source is unavailable", request_id=request_id)
    source_sha = row["sha"].hex()
    relative = f"permissions/{request_id}/{source_sha}.json"
    try:
        if row["file_rel"] != relative:
            raise ValueError("Invalid permission source location")
        raw, text, doc = verified_source(store / relative, source_sha, task_id=ref.task_id, request_id=request_id)
        if ((doc["binding"]["operation_id"], doc["binding"]["turn_id"], doc["binding"]["connection_id"])
                != (ref.operation_id, ref.turn_id, row["conn"]) or frontier(doc) != row["seq"]):
            raise ValueError("Permission source binding changed")
    except (OSError, ValueError, RecursionError) as exc:
        raise ToolError("source_unavailable", "The fixed permission source failed verification",
                        request_id=request_id) from exc
    binding = load_json(row["binding"])
    review_sha = binding.get("review_sha") or sha256(dump_json((
        ref.task_id, ref.operation_id, ref.turn_id, request_id, source_sha, row["generation"], row["seq"],
    )).encode()).hexdigest()
    review = Review(ref, request_id, review_sha, source_sha, row["generation"],
                    row["seq"], relative)
    source = reference(store, {"request_id": request_id, "sha256": source_sha, "file_rel": relative,
                               "binding_json": source_text(doc["binding"]), "bytes": len(raw),
                               "characters": len(text), "update_count": doc["update_count"]})
    return text, review, source, max(row["request_seq"], row["latest_update"] or 0)



def pending_capture(db, ref, request_id, workspace):
    from chancery.state.modeb_projection import native_binding, turn_record

    row = db.execute("""
        SELECT i.* FROM interaction i JOIN operation o ON o.id=i.op
        WHERE o.operation_id=? AND i.request_id=? AND i.part='request'
    """, (ref.operation_id, request_id)).fetchone()
    if row is None or sha256(row["body"]).digest() != row["sha"]:
        raise ToolError("source_unavailable", "Original permission request failed verification")
    frame = callback_frame(row["body"])
    native = native_binding(turn_record(db, ref))
    capture = CallbackCapture(ref, native, row["seq"], row["body"], frame, workspace,
                              kind=load_json(row["binding"])["kind"])
    if request_id != capture.request_id or row["conn"] != native.connection_id:
        raise ToolError("binding_mismatch", "Original callback binding changed")
    for update in db.execute("SELECT * FROM interaction WHERE parent=? AND part='update' ORDER BY seq", (row["id"],)):
        if sha256(update["body"]).digest() != update["sha"] or update["conn"] != native.connection_id:
            raise ToolError("source_unavailable", "Original permission update failed verification")
        data = no_duplicate_json(update["body"].decode())["params"]["update"]
        capture.updates.append(ToolUpdate(update["seq"], update["body"], data))
    return capture


def pending_detail(db, store, ref, item, workspace, *, snapshot=None):
    """Render only a verified original ACP callback. Keep large scopes in their fixed file."""
    if ref.provider == "codex":
        return
    if not item.get("review_sha256"):
        if item["evidence_complete"] and item["kind"] == "permission":
            capture = pending_capture(db, ref, item["request_id"], workspace)
            item["permission_review"] = make_review(capture.document()["binding"], capture.params, None, None,
                                                     capture.seq, workspace, provider=ref.provider)
        return
    try:
        text, review, source, latest = read_permission(db, store, ref, item["request_id"], snapshot=snapshot)
    except ToolError:
        item.update(respondable=False, evidence_complete=False)
        return
    doc = no_duplicate_json(text)
    binding, request = doc["binding"], doc["request"]
    item["native_record_ref"] = binding["request_native_record_ref"]
    if item["kind"] == "question":
        if len(text) <= 16000:
            item["params"] = request["params"]
        return
    view = make_review(binding, request["params"], doc, {
        "sha256": review.source_sha, "through_seq": review.latest_frontier, "update_count": source["update_count"],
    }, latest, workspace, provider=ref.provider)
    view["review_sha256"] = review.review_sha
    view["respond_args"]["review_sha256"] = review.review_sha
    # For a paged operation the caller must supply the digest of the source it read.
    if view["status"] != "full_read_required":
        view["respond_args"]["source_snapshot_sha256"] = review.source_sha
    if not item["respondable"]:
        view.pop("respond_args", None)
    item["permission_review"] = view


def prior_reply(db, ref, request_id, args):
    """A byte-identical replay reads the committed receipt without touching the native pipe."""
    if ref.provider == "codex":
        return None
    row = db.execute("""
        SELECT a.action_id,a.phase,a.intent,r.body AS original,i.body AS reply,r.method,r.binding
        FROM task t JOIN operation o ON o.task=t.id JOIN interaction r ON r.op=o.id
        JOIN action a ON a.interaction=r.id AND a.kind='reply'
        JOIN interaction i ON i.parent=r.id AND i.part='reply' AND i.part_key=a.action_id||':1'
        WHERE t.task_id=? AND o.operation_id=? AND r.request_id=? AND r.part='request'
        ORDER BY i.id DESC LIMIT 1
    """, (ref.task_id, ref.operation_id, request_id)).fetchone()
    if row is None or row["phase"] == "not_sent":
        return None
    from dataclasses import asdict
    from .respond import _response

    original = callback_frame(row["original"])
    kind = load_json(row["binding"])["kind"]
    result, _ = _response(row, {"params": original["params"], "kind": kind},
                          {"request_id": request_id, "task_id": ref.task_id}, **args)
    intent = load_json(row["intent"])["arguments"]
    bound = intent["review"]
    if kind == "permission" and (args.get("review_sha256"), args.get("source_snapshot_sha256")) != (
            bound["review_sha"], bound["source_sha"]):
        raise ToolError("permission_changed", "Receipt requires the original review and source SHA-256",
                        request_id=request_id)
    if sha256(row["reply"]).hexdigest() != intent["reply_sha256"]:
        raise ToolError("source_unavailable", "The saved reply failed verification", request_id=request_id)
    saved = no_duplicate_json(row["reply"].decode())
    if (source_text(saved.get("id")) != source_text(original["id"])
            or source_text(saved.get("result")) != source_text(result)):
        raise ToolError("action_already_recorded", "The original callback already has a different reply",
                        request_id=request_id)
    status = "written" if row["phase"] in ("confirmed", "sent") else "unknown"
    return {**asdict(ref), "request_id": request_id, "action_id": row["action_id"], "replayed": True,
            "write_status": status, "write_status_scope": "business_action", "delivery": {"state": row["phase"]}}

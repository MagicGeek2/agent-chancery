"""Project Codex app-server events from durable, bound evidence."""

from hashlib import sha256
import time

from chancery.common import ToolError, dumps, fingerprint
from chancery.state.modeb_projection import ModeBProjection, identity, ref_for, select_operation
from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import ModeBError, TerminalEvidence
CODEX_OBSERVATION_STAGE = "codex_observation"


class ItemEvidence:
    """Correlate native item updates within one turn without retaining stream payloads."""

    METHODS = {"item/agentMessage/delta": "agentMessage", "item/fileChange/patchUpdated": "fileChange"}
    LIMIT = 64

    def __init__(self, projection):
        stage = projection.progress.setdefault("stage", {})
        proof = stage.setdefault(CODEX_OBSERVATION_STAGE, {}).setdefault("items", {"claims": {}, "updates": []})
        self.claims, self.updates = proof["claims"], proof["updates"]

    @staticmethod
    def key(item_id):
        return sha256(item_id.encode("utf-8")).hexdigest()

    def observe(self, items):
        for item in items:
            if not isinstance(item, dict):
                continue
            name, kind = item.get("id"), item.get("type")
            if not isinstance(name, str) or not name or not isinstance(kind, str) or not kind:
                continue
            key = self.key(name)
            if key not in self.claims and len(self.claims) >= self.LIMIT:
                continue
            # Do not expose unrecognised native strings in diagnostics.
            kind = kind if kind in self.METHODS.values() else "other"
            kinds = self.claims.setdefault(key, [])
            if kind not in kinds:
                kinds.append(kind)
                kinds.sort()

    def update(self, seq, method, item_id):
        if isinstance(item_id, str) and item_id and len(self.updates) < self.LIMIT:
            self.updates.append([seq, self.key(item_id), self.METHODS[method]])

    @staticmethod
    def receipts(proof):
        for seq, key, required in proof["updates"]:
            kinds = proof["claims"].get(key, [])
            verdict = "multiple" if len(kinds) > 1 else "unique" if kinds == [required] else "none"
            yield {"sequence": seq, "item_sha256": key, "verdict": verdict, "candidates": kinds}


def _codex_observation(progress):
    stage = progress.get("stage")
    return (stage.get(CODEX_OBSERVATION_STAGE) or {}) if isinstance(stage, dict) else {}


class CodexModeBProjection(ModeBProjection):
    """Read stop evidence and optional wire diagnostics from the original turn."""

    def head(self, db, row, *, summary=False, snapshots=None):
        head = super().head(db, row, summary=summary, snapshots=snapshots)
        if summary:
            return head
        if head.get("delegation", {}).get("state") == "taken_over":
            if "attached" in head:
                head["attached"] = False
            for request in head["pending_requests"]:
                request["respondable"] = False
            head.pop("revision")
            head["revision"] = fingerprint(head)
        if row["provider"] != "codex":
            return head
        progress = head["progress"]
        observation = _codex_observation(progress)
        if isinstance(progress.get("stage"), dict) and CODEX_OBSERVATION_STAGE in progress["stage"]:
            stage = {key: value for key, value in progress["stage"].items() if key != CODEX_OBSERVATION_STAGE}
            if stage:
                progress["stage"] = stage
            else:
                del progress["stage"]
            if overflow := observation.get("overflow"):
                progress["native_frame_overflow"] = overflow
            del head["revision"]
            head["revision"] = fingerprint(head)
        return head

    def result(self, task_id, section="answer", turn_id=None, request_id=None, offset=None, limit=12000,
               snapshot_sha256=None, *, view="full", transcript_view="summary", source_ref=None, audit=None):
        if section != "diagnostics" or request_id is not None:
            return super().result(task_id, section, turn_id, request_id, offset, limit, snapshot_sha256,
                                  view=view, transcript_view=transcript_view, source_ref=source_ref, audit=audit)
        from .reads import _json_page

        if (type(limit) is not int or not 1 <= limit <= 16_000
                or offset is not None and (type(offset) is not int or offset < 0)):
            raise ToolError("invalid_params", "Invalid result page offset or limit")
        if transcript_view != "summary" or source_ref is not None:
            raise ToolError("invalid_params", "Native source selection requires a native transcript")
        if offset and turn_id is None:
            raise ToolError("invalid_params", "This result requires its original turn_id", field="turn_id")
        with self.state.read() as db:
            row = select_operation(db, task_id, turn_id=turn_id)
            ref = ref_for(row)
            if hasattr(audit, "bind"):
                audit.bind(**identity(ref))
            head = self.head(db, row)
            value = {key: head[key] for key in ("progress", "terminal_basis", "observation_end_basis", "native_close",
                                               "diagnostic")
                     if key in head}
            if ref.provider == "codex":
                facts = load_json(row["facts"])
                for key in ("codex_archive", "codex_unarchive"):
                    if record := facts.get(key):
                        value[key] = {field: record[field] for field in (
                            "status", "reason", "attempted_at_us", "response_sha256") if field in record}
            if ref.provider == "codex" and row["progress"] is not None:
                observation = _codex_observation(load_json(row["progress"]))
                if proof := observation.get("items"):
                    value["item_evidence"] = list(ItemEvidence.receipts(proof))
                if wire := observation.get("wire"):
                    value["wire_diagnostics"] = wire
            return {**identity(ref), "source": section, "stop_reason": head.get("stop_reason"),
                    **({"delegation": head["delegation"]} if "delegation" in head else {}),
                    **{key: head[key] for key in ("state", "final", "answer_attribution", "business_outcome",
                                                 "task_closed", "prompt_terminal", "terminal_kind", "acceptance",
                                                 "write_status", "native_prompt_send_unknown")},
                    **_json_page(value, offset or 0, limit, snapshot_sha256)}


def record_codex_writer_exit(tx, ref, binding, basis):
    """Settle the bound prompt after its owning writer group has exited."""
    if binding.native_turn_id is not None:
        return tx.record_terminal(ref, TerminalEvidence("cancelled", binding, basis), outcome="failed")
    # A lost turn/start reply leaves a durable prompt binding without a
    # native turn ID. Process exit is scoped to that writer and prompt RPC.
    row = tx._resolve(ref, turn=True)
    tx._validate_binding(row, binding)
    if (ref.provider != "codex" or not row["is_current"] or not row["active"]
            or binding.prompt_rpc_id is None or row["terminal_kind"] is not None):
        raise ModeBError("binding_mismatch", "The exited writer does not own this unresolved Codex prompt")
    now = time.time_ns() // 1000
    changed = tx._db.execute("""
        UPDATE turn SET terminal_kind='cancelled',terminal_us=?,terminal_basis=?
        WHERE op=? AND native_turn IS NULL AND terminal_kind IS NULL
    """, (now, dumps({"v": 1, **basis}), row["op_pk"]))
    if changed.rowcount != 1:
        raise ModeBError("binding_mismatch", "The original Codex prompt changed during stop settlement")
    tx.release_capacity(ref, basis="native_terminal", recorded_us=now)
    tx.record_outcome(ref, "failed", basis)
    tx._state.notification_store.publish_event(tx, ref, "failed", "terminal", {"kind": "cancelled"}, recorded_us=now)
    return True

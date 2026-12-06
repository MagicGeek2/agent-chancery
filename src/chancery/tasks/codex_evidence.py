"""Derive item attribution from verified Codex receipts and consumption facts."""

from dataclasses import dataclass
from hashlib import sha256
from itertools import islice
import json

from chancery.common import digest, dumps, fingerprint, rpc_id
from chancery.native.codex.history import TERMINAL_STATES, text_id
from chancery.native.codex.wire_shape import file_changes_shape
from chancery.state import StateError
from chancery.state.codex_extension import evidence_ref
from chancery.state.codex_payload import decode_payload
from chancery.state.codex_records import insert_record
from chancery.state.write_batches import MAX_BYTES, MAX_ROWS, WriteBudget, encoded_size


PROOF_VERSION = 1
HISTORY_LISTS = {"thread/turns/list", "thread/items/list"}
_UPDATE_TYPES = {"item/agentMessage/delta": "agentMessage", "item/fileChange/patchUpdated": "fileChange"}
_ITEM_EVENTS = {"item/started", "item/completed"}
_SMALL_REFRESH_ROWS = 128
# Local task, operation, turn and connection UUIDs, UTC timestamp, kind and
# the two hexadecimal SHA-256 values excluded from the JSON payload.
_LINK_BIND_BYTES = 4 * 36 + 32 + 32 + 2 * 64


@dataclass(frozen=True)
class ItemBindingPlan:
    revision: int
    # A scan or thread attachment can prepare all its link rows in a reader.
    # For a turn-changing event the reducer still needs its newly written turn.
    links: list | None = None
    history: tuple = ()
    arrivals: list | None = None
    defer: bool = False


def _object(value):
    return value if isinstance(value, dict) else {}


def _payload(db, row):
    raw = decode_payload(db, row)
    if raw is None:
        return {}
    try:
        return _object(json.loads(raw))
    except ValueError:
        return {}


def received_frame_key(raw, connection, epoch):
    sequence = raw.get("receive_seq")
    if type(sequence) is int and sequence > 0:
        return fingerprint(["codex_received_frame", connection, epoch, sequence])
    return None


def _received_payload(db, row):
    raw = _payload(db, row)
    if (not raw or any(raw.get(key) != row[key] for key in (
        "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch",
    )) or "receive_seq" in raw and row["event_sha256"] != received_frame_key(
        raw, row["connection_id"], row["owner_epoch"],
    )):
        return {}
    return raw


def _reference(db, task_id, ref):
    if not isinstance(ref, dict) or type(ref.get("event_id")) is not int or not 0 < ref["event_id"] < 2**63:
        return None, {}
    row = db.execute("SELECT * FROM codex_evidence WHERE task_id=? AND event_id=? AND kind='native_record'",
                     (task_id, ref["event_id"])).fetchone()
    if row is None or evidence_ref(row) != ref:
        return None, {}
    raw = _received_payload(db, row)
    return (row, raw) if raw else (None, {})


def _items(value):
    if isinstance(value, list):
        for item in value:
            if isinstance(item, dict) and text_id(item.get("id")) and text_id(item.get("type")):
                yield item["id"], item["type"]


def _history_pair(db, fact, method, thread_id, native_id):
    task_id = fact["task_id"]
    request, sent = _reference(db, task_id, fact.get("request_ref"))
    reply, received = _reference(db, task_id, fact.get("native_record_ref"))
    if request is None or reply is None or request["event_id"] >= reply["event_id"]:
        return None
    for row, raw, direction in ((request, sent, "out"), (reply, received, "in")):
        if (any(row[key] != fact[key] for key in ("connection_id", "owner_epoch", "operation_id", "turn_id"))
                or (raw.get("direction"), raw.get("method"), raw.get("thread_id"), raw.get("native_turn_id")) != (
                    direction, method, thread_id, native_id,
                )):
            return None
    outbound, inbound = _object(sent.get("frame")), _object(received.get("frame"))
    ident = outbound.get("id")
    params = _object(outbound.get("params"))
    if (not rpc_id(ident) or type(ident) is not type(inbound.get("id")) or inbound["id"] != ident
            or outbound.get("method") != method or "method" in inbound or "error" in inbound
            or params.get("threadId") != thread_id):
        return None
    if method == "thread/items/list" and params.get("turnId") != native_id:
        return None
    if method == "thread/turns/list" and params.get("itemsView") != "notLoaded":
        return None
    return request["event_id"], reply["event_id"], params, _object(inbound.get("result"))


def _scan_claims(db, row, fact):
    """Return the item declarations of a complete, ordered and actually consumed scan."""
    method, thread_id, native_id = (fact.get(key) for key in ("method", "thread_id", "native_turn_id"))
    start, count = fact.get("scan_ref"), fact.get("page_count")
    if (fact.get("proof_version") != PROOF_VERSION or method not in HISTORY_LISTS or not text_id(thread_id)
            or (method == "thread/items/list" and not text_id(native_id)) or fact.get("scan_error") is not None
            or not isinstance(start, dict) or type(start.get("event_id")) is not int
            or type(count) is not int or count < 1):
        return {}
    pages = db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND connection_id=? AND owner_epoch=?
          AND kind='history_page_consumed' AND event_id>? AND event_id<?
          AND (scan_start=? OR CASE WHEN json_valid(payload) THEN json_extract(payload,'$.scan_ref.event_id')=? ELSE 0 END)
        ORDER BY event_id
    """, (row["task_id"], row["connection_id"], row["owner_epoch"], start["event_id"], row["event_id"],
          start["event_id"], start["event_id"])).fetchall()
    if len(pages) != count:
        return {}
    claims, types, turn_facts = {}, {}, {}
    cursor, cursors = None, set()
    previous = start["event_id"] - 1
    for index, page in enumerate(pages):
        data = _payload(db, page)
        if (not data or any(data.get(key) != fact.get(key) for key in (
            "task_id", "connection_id", "owner_epoch", "operation_id", "turn_id", "method", "thread_id",
            "native_turn_id", "scan_ref", "proof_version",
        )) or data.get("page_index") != index or (index == 0 and data.get("request_ref") != start)):
            return {}
        pair = _history_pair(db, data, method, thread_id, native_id)
        if pair is None:
            return {}
        request_id, reply_id, params, result = pair
        if not previous < request_id < reply_id < page["event_id"] or params.get("cursor") != cursor:
            return {}
        previous = page["event_id"]
        entries, cursor = result.get("data"), result.get("nextCursor")
        if (not isinstance(entries, list) or (cursor is None) != (index == count - 1)
                or cursor is not None and (not isinstance(cursor, str) or cursor in cursors)):
            return {}
        cursors.add(cursor)
        for entry in entries:
            entry = _object(entry)
            if method == "thread/items/list":
                ident = entry.get("turnId")
                if ident != native_id:
                    return {}
                items = [entry.get("item")]
            else:
                ident = entry.get("id")
                if not text_id(ident):
                    return {}
                state = tuple(entry.get(key) for key in ("status", "startedAt", "completedAt"))
                if turn_facts.setdefault(ident, state) != state:
                    return {}
                items = entry.get("items")
            for item_id, kind in _items(items):
                if types.setdefault((ident, item_id), kind) != kind:
                    return {}
                claims.setdefault(ident, []).append((item_id, kind, data["native_record_ref"]))
    return claims


def _bound_turn(db, task_id, thread_id, native_id):
    if text_id(thread_id) and text_id(native_id):
        return db.execute("SELECT * FROM codex_task_turn WHERE thread_id=? AND native_turn_id=? AND task_id=?",
                          (thread_id, native_id, task_id)).fetchone()
    return None


def _binding_proof(db, turn):
    task_id, op, turn_id = (turn[key] for key in ("task_id", "operation_id", "turn_id"))
    stored = json.loads(turn["native_binding_json"]).get("native_record_ref")
    source, raw = _reference(db, task_id, stored)
    if source is None:
        return None, {}, None
    candidates = db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND operation_id=? AND turn_id=? AND kind='turn_bound'
          AND (pack_kind=5 OR CASE WHEN json_valid(payload) THEN json_extract(payload,'$.native_record_ref.event_id')=?
               ELSE 0 END)
        ORDER BY event_id
    """, (task_id, op, turn_id, source["event_id"]))
    first, fact = None, {}
    for row in candidates:
        current = _payload(db, row)
        if _object(current.get("native_record_ref")).get("event_id") == source["event_id"]:
            first, fact = row, current
            break
    if (first is None or source["event_id"] >= first["event_id"]
            or (source["connection_id"], source["owner_epoch"]) != (first["connection_id"], first["owner_epoch"])
            or fact.get("native_record_ref") != stored or fact.get("client_user_message_id") != turn["client_user_message_id"]
            or (fact.get("thread_id"), fact.get("native_turn_id")) != (turn["thread_id"], turn["native_turn_id"])):
        return None, {}, None
    return first, raw, source


def _writer_opening(db, turn, first, raw, source):
    if first is None or (raw.get("direction"), raw.get("method"), raw.get("thread_id")) != (
        "in", "turn/start", turn["thread_id"],
    ) or source["connection_id"] != turn["connection_id"] or source["turn_id"] != turn["turn_id"]:
        return None, {}
    frame = _object(raw.get("frame"))
    result = _object(frame.get("result"))
    native = _object(result.get("turn"))
    ident = frame.get("id")
    if ("method" in frame or "error" in frame or not rpc_id(ident) or dumps(ident) != turn["prompt_rpc_json"]
            or native.get("id") != turn["native_turn_id"]):
        return None, {}
    request = db.execute("""
        SELECT * FROM codex_evidence WHERE turn_id=? AND connection_id=? AND owner_epoch=? AND kind='native_record'
          AND event_id<? AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.direction')='out'
            AND json_extract(payload,'$.method')='turn/start' AND json_type(payload,'$.frame.id')=?
            AND json_extract(payload,'$.frame.id')=? ELSE 0 END
        ORDER BY event_id DESC LIMIT 1
    """, (turn["turn_id"], source["connection_id"], source["owner_epoch"], source["event_id"],
          "integer" if type(ident) is int else "text", ident)).fetchone()
    params = _object(_object(_received_payload(db, request).get("frame")).get("params"))
    if (params.get("threadId"), params.get("clientUserMessageId")) != (turn["thread_id"], turn["client_user_message_id"]):
        return None, {}
    return request["event_id"], native


def _notifications(db, turn, methods, *, unbound_only=False):
    # The evidence view returns verified input bytes for inline rows and
    # renders live templates for these SQL candidates. _received_payload
    # verifies each selected row before it can prove a binding.
    names = dumps(sorted(methods))
    return db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND kind='native_record' AND turn_id=? AND NOT ?
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.method') IN (SELECT value FROM json_each(?))
          ELSE 0 END
        UNION ALL
        SELECT * FROM codex_evidence WHERE task_id=? AND kind='native_record' AND turn_id IS NULL
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.method') IN (SELECT value FROM json_each(?))
            AND json_extract(payload,'$.frame.params.threadId')=?
            AND (json_extract(payload,'$.frame.params.turnId')=? OR json_extract(payload,'$.frame.params.turn.id')=?)
          ELSE 0 END
        ORDER BY event_id
    """, (turn["task_id"], None if unbound_only else turn["turn_id"], unbound_only, names,
          turn["task_id"], names,
          turn["thread_id"], turn["native_turn_id"], turn["native_turn_id"]))


def _notification(raw, turn):
    frame = _object(raw.get("frame"))
    params = _object(frame.get("params"))
    if (raw.get("direction") != "in" or raw.get("method") != frame.get("method") or "id" in frame
            or "capture_native_record_ref" in raw or params.get("threadId") != turn["thread_id"]
            or params.get("turnId", _object(params.get("turn")).get("id")) != turn["native_turn_id"]):
        return {}
    return params


def _writer_context(row, turn, first, opening, stop):
    return (opening is not None and row["connection_id"] == turn["connection_id"]
            and row["owner_epoch"] == first["owner_epoch"] and row["event_id"] > opening
            and (stop is None or row["event_id"] < stop))


def _writer_stop(db, turn, first, opening):
    if turn["terminal_seq"] is not None or opening is None:
        return turn["terminal_seq"]
    # A completion can precede the start reply. Its receipt already sets the
    # end of the live window when the binding commits and before delivery.
    for row in _notifications(db, turn, ("turn/completed",)):
        if _writer_context(row, turn, first, opening, None):
            native = _object(_notification(_received_payload(db, row), turn).get("turn"))
            status = native.get("status")
            if text_id(status) and status in TERMINAL_STATES:
                return row["event_id"]
    return None


def _answer_page_items(db, turn, outcome):
    if outcome.get("final") is not True:
        return (), None
    ref = outcome.get("answer_ref")
    row, raw = _reference(db, turn["task_id"], ref)
    if (row is None or row["turn_id"] != turn["turn_id"] or raw.get("direction") != "in"
            or raw.get("method") not in {"thread/items/list", "thread/items/read"}
            or (raw.get("thread_id"), raw.get("native_turn_id")) != (turn["thread_id"], turn["native_turn_id"])):
        return (), None
    frame = _object(raw.get("frame"))
    entries = _object(frame.get("result")).get("data")
    if "method" in frame or "error" in frame or not rpc_id(frame.get("id")) or not isinstance(entries, list):
        return (), None
    items = [_object(entry.get("item")) for entry in entries
             if isinstance(entry, dict) and entry.get("turnId") == turn["native_turn_id"]]
    if any(item.get("type") == "agentMessage" and item.get("phase") == "final_answer"
           and isinstance(item.get("text"), str) and digest(item["text"]) == turn["answer_sha256"] for item in items):
        return _items(items), ref
    return (), None


def _history_claims(db, task_id, thread_id, native_ids, *, exclude=0):
    claims = {}
    for scan in db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND kind='history_scan' AND event_id<>?
          AND (pack_kind IN (3,4,5) OR CASE WHEN json_valid(payload) THEN json_extract(payload,'$.scan_error') IS NULL
            AND json_extract(payload,'$.thread_id')=? AND (json_extract(payload,'$.native_turn_id') IS NULL
              OR json_extract(payload,'$.native_turn_id') IN (SELECT value FROM json_each(?))) ELSE 0 END)
        ORDER BY event_id
    """, (task_id, exclude, thread_id, dumps(sorted(native_ids)))):
        fact = _payload(db, scan)
        if fact.get("thread_id") != thread_id or fact.get("native_turn_id") not in {None, *native_ids}:
            continue
        for native_id, items in _scan_claims(db, scan, fact).items():
            if native_id in native_ids:
                claims.setdefault(native_id, []).extend(items)
    return claims


def _claim_sources(db, turn, first, opening, stop, native, source, history):
    sources = {}

    def add(items, ref):
        for item_id, kind in items:
            sources.setdefault(item_id, {}).setdefault(kind, {})[ref["event_id"]] = ref

    if opening is not None:
        add(_items(native.get("items")), evidence_ref(source))
    for row in _notifications(db, turn, ("item/started", "item/completed")):
        if _writer_context(row, turn, first, opening, stop):
            add(_items([_notification(_received_payload(db, row), turn).get("item")]), evidence_ref(row))
    outcome = json.loads(turn["outcome_json"])
    status = outcome.get("stop_reason")
    if turn["terminal_kind"] == "native_stop" and status in TERMINAL_STATES:
        for row in _notifications(db, turn, ("turn/completed",)):
            native = _object(_notification(_received_payload(db, row), turn).get("turn"))
            completed = native.get("completedAt")
            if native.get("status") == status and (
                row["event_id"] == turn["terminal_seq"] or type(completed) is int and completed >= 0
            ):
                add(_items(native.get("items")), evidence_ref(row))
    if history is None:
        history = _history_claims(db, turn["task_id"], turn["thread_id"], {turn["native_turn_id"]}).get(
            turn["native_turn_id"], (),
        )
    for item_id, kind, ref in history:
        add(((item_id, kind),), ref)
    # A published answer also proves the specific page or point read used by
    # the original item reader. Old roots may only have this source pointer.
    items, ref = _answer_page_items(db, turn, outcome)
    if ref is not None:
        add(items, ref)
    return sources


def _update_identity(method, params):
    if method == "item/agentMessage/delta" and isinstance(params.get("delta"), str):
        return params.get("itemId"), _UPDATE_TYPES[method]
    if method == "item/fileChange/patchUpdated" and file_changes_shape(params.get("changes")):
        return params.get("itemId"), _UPDATE_TYPES[method]
    if method in _ITEM_EVENTS:
        item = _object(params.get("item"))
        return item.get("id"), item.get("type")
    return None, None


def _relations(db, task_id, turn_id=None, *, before=None):
    scopes, params = [], [task_id]
    if turn_id is not None:
        scopes.append(" AND turn_id=?")
        params.append(turn_id)
    if before is not None:
        scopes.append(" AND event_id<?")
        params.append(before)
    latest = {}
    for row in db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND kind IN ('native_record_bound','native_record_unbound')
    """ + "".join(scopes) + " ORDER BY event_id", params):
        fact = _payload(db, row)
        ref = _object(fact.get("native_record_ref"))
        if type(ref.get("event_id")) is int:
            latest[ref["event_id"]] = (row, fact)
    return latest


def current_codex_record_bindings(db, task_id, turn_id=None):
    """Read current derived links, leaving superseded assertions available by reference."""
    cutoff = db.execute("SELECT json_extract(head_json,'$.pending_item_bindings.event_id') FROM codex_task WHERE task_id=?",
                        (task_id,)).fetchone()
    for row, fact in _relations(db, task_id, turn_id, before=cutoff[0] if cutoff is not None else None).values():
        if row["kind"] == "native_record_bound" and fact.get("proof_version") == PROOF_VERSION:
            source, _ = _reference(db, task_id, fact["native_record_ref"])
            if source is not None:
                if "declarations_sha256" in fact:
                    turn = db.execute("""
                        SELECT thread_id,native_turn_id FROM codex_task_turn
                        WHERE task_id=? AND turn_id=?
                    """, (task_id, row["turn_id"])).fetchone()
                    if turn is not None:
                        fact.update(dict(turn))
                yield {**fact, "event_id": row["event_id"]}


def _encode_link(fact):
    payload = dumps(fact, sort_keys=True).encode("utf-8")
    if len(payload) + _LINK_BIND_BYTES <= MAX_BYTES:
        return payload

    # One original per type proves an attribution, and two prove a
    # conflict. The original frames remain in the native evidence ledger.
    declarations = fact["declarations"]
    witnesses = {}
    for entry in declarations:
        item_type = entry["item_type"]
        if item_type in witnesses:
            continue
        if len(witnesses) == 2:
            break
        kind = ({"item_type": item_type} if encoded_size(item_type) <= 128
                else {"item_type_sha256": digest(item_type)})
        witnesses[item_type] = {**kind, "native_record_ref": entry["native_record_ref"]}
    compact = {key: value for key, value in fact.items() if key not in {"thread_id", "native_turn_id"}}
    compact.update(declarations=list(witnesses.values()), declarations_sha256=fingerprint(declarations),
                   declaration_count=len(declarations))
    return dumps(compact, sort_keys=True).encode("utf-8")


def codex_transcript(db, turn):
    """Return the displayable process of the exact turn for public pagination."""
    entries = []
    for row in db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND operation_id=? AND turn_id=? AND kind='progress'
        ORDER BY event_id
    """, (turn["task_id"], turn["operation_id"], turn["turn_id"])):
        fact = _payload(db, row)
        if (fact.get("thread_id"), fact.get("native_turn_id")) != (turn["thread_id"], turn["native_turn_id"]):
            continue
        ref = fact.get("native_record_ref")
        source, raw = _reference(db, turn["task_id"], ref)
        if source is None or not _notification(raw, turn):
            continue
        progress = _object(fact.get("progress"))
        safe = {key: progress[key] for key in ("plan", "changed_file_count", "latest_commentary", "recent_tools")
                if key in progress and progress[key] is not None}
        if safe:
            entries.append({"kind": fact["method"], "observed_at": row["recorded_at"], "native_record_ref": ref, **safe})
    return entries


def _turn_links(db, turn, trigger, arrivals=None, *, history=None):
    if arrivals is None:
        arrivals = list(_notifications(db, turn, _UPDATE_TYPES.keys() | _ITEM_EVENTS, unbound_only=True))
    if not arrivals:
        return []
    first, raw, source = _binding_proof(db, turn)
    if first is None:
        return []
    opening, native = _writer_opening(db, turn, first, raw, source)
    stop = _writer_stop(db, turn, first, opening)
    saved = _relations(db, turn["task_id"], turn["turn_id"])
    sources = None
    links = []
    for arrival in sorted(arrivals, key=lambda row: row["event_id"]):
        raw = _received_payload(db, arrival)
        params = _notification(raw, turn)
        method = raw.get("method")
        item_id, required = _update_identity(method, params)
        if not text_id(item_id) or not text_id(required):
            continue
        if _writer_context(arrival, turn, first, opening, stop) and arrival["event_id"] < first["event_id"]:
            kind, reason, declarations = "native_record_bound", "original_writer", []
        else:
            if sources is None:
                sources = _claim_sources(db, turn, first, opening, stop, native, source, history)
            types = sources.get(item_id, {})
            declarations = [{"item_type": item_type, "native_record_ref": ref}
                            for item_type, refs in sorted(types.items()) for _, ref in sorted(refs.items())]
            if set(types) == {required}:
                kind, reason = "native_record_bound", "verified_item_type"
            else:
                kind = "native_record_unbound"
                reason = "conflicting_item_types" if len(types) > 1 else "unverified_item_type"
        prior = saved.get(arrival["event_id"])
        if prior is None and kind == "native_record_unbound" and reason == "unverified_item_type":
            continue
        if prior is not None and prior[0]["kind"] == kind and prior[1].get("proof_version") == PROOF_VERSION:
            previous = prior[1]
            if kind == "native_record_bound" or previous.get("reason") == reason and (
                previous.get("declarations") == declarations
                or "declarations_sha256" in previous and previous["declarations_sha256"] == fingerprint(declarations)
            ):
                continue
        fact = {key: turn[key] for key in ("task_id", "operation_id", "turn_id", "thread_id", "native_turn_id")}
        fact.update(provider="codex", kind=kind, method=method, evidence_kind="native_event",
                    proof_version=PROOF_VERSION, native_record_ref=evidence_ref(arrival), binding_ref=evidence_ref(first),
                    connection_id=trigger["connection_id"], owner_epoch=trigger["owner_epoch"],
                    reason=reason, declarations=declarations)
        payload = _encode_link(fact)
        links.append((turn["operation_id"], turn["turn_id"], kind, payload, sha256(payload).hexdigest(),
                      arrival["event_id"], prior[0]["event_id"] if prior is not None else None))
    return links


def _insert_links(db, trigger, links, *, budget=None):
    inserted = []
    for operation_id, turn_id, kind, payload, sha, arrival_id, previous in links:
        if budget is not None and not budget.add(1, len(payload) + _LINK_BIND_BYTES):
            if not inserted:
                raise StateError("Codex item binding exceeds the write slice budget")
            break
        key = ["codex_item_binding", arrival_id, trigger["event_id"], kind]
        if budget is not None:
            key.append(previous)
        event_key = fingerprint(key)
        scope = (trigger["task_id"], operation_id, turn_id, trigger["connection_id"], trigger["owner_epoch"], None, None)
        inserted.append(insert_record(db, scope, "native_event", kind, trigger["recorded_at"],
                                      payload, len(payload), sha, event_key))
    return inserted


def _link_batch_size(links, start=0):
    total = end = 0
    for _, _, _, payload, *_ in links[start:start + MAX_ROWS]:
        total += len(payload) + _LINK_BIND_BYTES
        if total > MAX_BYTES:
            break
        end += 1
    return end


def binding_batch(db, trigger, links, start, budget):
    return _insert_links(db, trigger, islice(links, start, start + MAX_ROWS), budget=budget)


def item_binding_scope(event):
    kind = event["kind"]
    if kind in {"history_scan", "thread_bound", "thread_observed", "turn_bound", "terminal"} or (
        kind == "answer" and event.get("final") is True
    ):
        return event.get("thread_id"), event.get("native_turn_id")
    if kind == "native_record" and (raw := event.get("raw") or {}).get("direction") == "in":
        method = raw.get("method")
        if method not in _UPDATE_TYPES and method not in _ITEM_EVENTS and method != "turn/completed":
            return None
        if method in _UPDATE_TYPES and event["turn_id"] is not None:
            return None
        params = _object(_object(raw.get("frame")).get("params"))
        return params.get("threadId"), params.get("turnId", _object(params.get("turn")).get("id"))
    return None


def _thread_turns(db, task_id, thread_id):
    return db.execute("""
        SELECT * FROM codex_task_turn WHERE task_id=? AND thread_id=? AND native_turn_id IS NOT NULL
        ORDER BY session_prompt_seq
    """, (task_id, thread_id)).fetchall()


def prepare_item_bindings(db, task, event, scope, *, trigger=None):
    """Verify immutable pages and plan history-wide linking in a WAL reader."""
    thread_id, native_id = scope
    task_id, revision = task["task_id"], task["revision"]
    kind = event["kind"]
    if not text_id(thread_id):
        return ItemBindingPlan(revision, links=[])
    if kind == "history_scan":
        # The trigger will be appended after this task's current frontier, even
        # when another task appends evidence before our write acquires the lock.
        if trigger is None:
            trigger = {**event, "event_id": (task["durable_seq"] or 0) + 1}
        added = _scan_claims(db, trigger, event)
        turns = [turn for ident in added if (turn := _bound_turn(db, task_id, thread_id, ident)) is not None]
    elif kind in {"thread_bound", "thread_observed"}:
        added = {}
        turns = _thread_turns(db, task_id, thread_id)
    else:
        if not text_id(native_id):
            return ItemBindingPlan(revision, links=[])
        single = kind == "native_record" and _single_arrival(event, event["raw"]["method"])
        scoped_turn = {"task_id": task_id, "thread_id": thread_id, "native_turn_id": native_id}
        arrivals = None if single else list(
            _notifications(db, scoped_turn, _UPDATE_TYPES.keys() | _ITEM_EVENTS, unbound_only=True)
        )
        if not (single or arrivals):
            return ItemBindingPlan(revision, arrivals=[])
        rows, size = db.execute("""
            SELECT count(*),coalesce(sum(bytes),0) FROM (
                SELECT bytes FROM codex_evidence WHERE task_id=? LIMIT ?
            )
        """, (task_id, _SMALL_REFRESH_ROWS + 1)).fetchone()
        if rows > _SMALL_REFRESH_ROWS or size > MAX_BYTES or (arrivals and len(arrivals) > MAX_ROWS):
            # This event may change the turn binding, terminal or answer.
            # Prepare against that committed state instead of scanning all
            # of its proof inside the short transaction that makes the change.
            return ItemBindingPlan(revision, defer=True)
        history = _history_claims(db, task_id, thread_id, {native_id}).get(native_id, ())
        return ItemBindingPlan(revision, history=tuple(history), arrivals=arrivals)

    arrivals = [(turn, list(_notifications(db, turn, _UPDATE_TYPES.keys() | _ITEM_EVENTS, unbound_only=True)))
                for turn in turns]
    ids = {turn["native_turn_id"] for turn, rows in arrivals if rows}
    history = _history_claims(db, task_id, thread_id, ids, exclude=trigger["event_id"] if trigger else 0) if ids else {}
    links = [
        link for turn, rows in arrivals if rows
        for link in _turn_links(db, turn, event, rows, history=(
            *history.get(turn["native_turn_id"], ()), *added.get(turn["native_turn_id"], ()),
        ))
    ]
    return ItemBindingPlan(revision, links=links, defer=_link_batch_size(links) < len(links))


def _single_arrival(row, method):
    return method in _UPDATE_TYPES or method in _ITEM_EVENTS and row["turn_id"] is None


def pending_item_bindings(task):
    return json.loads(task["head_json"]).get("pending_item_bindings")


def prepare_pending_item_bindings(db, task, pending):
    trigger = db.execute("SELECT * FROM codex_evidence WHERE task_id=? AND event_id=?",
                         (task["task_id"], pending["event_id"])).fetchone()
    raw = _received_payload(db, trigger) if trigger is not None and trigger["kind"] == "native_record" else None
    event = ({**raw, "raw": raw, "kind": "native_record"} if raw is not None else _payload(db, trigger))
    if (not event or event.get("task_id") != task["task_id"] or event.get("kind") != trigger["kind"]
            or (scope := item_binding_scope(event)) is None):
        raise StateError("Pending Codex item bindings have no verified original event")
    if trigger["kind"] in {"history_scan", "thread_bound", "thread_observed"}:
        links = prepare_item_bindings(db, task, event, scope, trigger=trigger).links
    else:
        links = _event_links(db, trigger, event, raw)
    return trigger, links


def project_item_bindings(db, row, event, raw, plan=None):
    """Apply the affected item relationships in the transaction that commits their input."""
    links = plan.links if plan is not None and plan.links is not None else _event_links(db, row, event, raw, plan)
    return _insert_links(db, row, links)


def _event_links(db, row, event, raw, plan=None):
    kind, task_id = row["kind"], row["task_id"]
    history = plan.history if plan is not None else None
    arrivals = plan.arrivals if plan is not None else None
    if kind == "history_scan":
        claims = _scan_claims(db, row, event)
        return [link for native_id in claims
                if (turn := _bound_turn(db, task_id, event.get("thread_id"), native_id)) is not None
                for link in _turn_links(db, turn, row)]
    if kind in {"thread_bound", "thread_observed"}:
        return [link for turn in _thread_turns(db, task_id, event.get("thread_id"))
                for link in _turn_links(db, turn, row)]
    if kind in {"turn_bound", "terminal", "answer"} and (kind != "answer" or event.get("final") is True):
        turn = _bound_turn(db, task_id, event.get("thread_id"), event.get("native_turn_id"))
        return _turn_links(db, turn, row, arrivals, history=history) if turn is not None else []
    if kind == "native_record" and raw.get("direction") == "in":
        method = raw.get("method")
        if method not in _UPDATE_TYPES and method not in _ITEM_EVENTS and method != "turn/completed":
            return []
        if method in _UPDATE_TYPES and row["turn_id"] is not None:
            return []
        params = _object(_object(raw.get("frame")).get("params"))
        turn = _bound_turn(db, task_id, params.get("threadId"),
                           params.get("turnId", _object(params.get("turn")).get("id")))
        if turn is not None:
            if _single_arrival(row, method):
                arrivals = [row]
            return _turn_links(db, turn, row, arrivals, history=history)
    return []

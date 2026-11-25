"""Derive item attribution from verified Codex receipts and consumption facts."""

import json

from chancery.common import digest, dumps, fingerprint, rpc_id
from chancery.native.codex.history import TERMINAL_STATES, text_id
from chancery.native.codex.wire_shape import file_changes_shape
from chancery.state.codex_extension import evidence_ref, verified_payload


PROOF_VERSION = 1
HISTORY_LISTS = {"thread/turns/list", "thread/items/list"}
_UPDATE_TYPES = {"item/agentMessage/delta": "agentMessage", "item/fileChange/patchUpdated": "fileChange"}
_ITEM_EVENTS = {"item/started", "item/completed"}


def _object(value):
    return value if isinstance(value, dict) else {}


def _payload(row):
    if row is None or not verified_payload(row):
        return {}
    try:
        return _object(json.loads(row["payload"]))
    except ValueError:
        return {}


def received_frame_key(raw, connection, epoch):
    sequence = raw.get("receive_seq")
    if type(sequence) is int and sequence > 0:
        return fingerprint(["codex_received_frame", connection, epoch, sequence])
    return None


def _received_payload(row):
    raw = _payload(row)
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
    raw = _received_payload(row)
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
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.scan_ref.event_id')=? ELSE 0 END
        ORDER BY event_id
    """, (row["task_id"], row["connection_id"], row["owner_epoch"], start["event_id"], row["event_id"],
          start["event_id"])).fetchall()
    if len(pages) != count:
        return {}
    claims, types, turn_facts = {}, {}, {}
    cursor, cursors = None, set()
    previous = start["event_id"] - 1
    for index, page in enumerate(pages):
        data = _payload(page)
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
    first = db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND operation_id=? AND turn_id=? AND kind='turn_bound'
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.native_record_ref.event_id')=? ELSE 0 END
        ORDER BY event_id LIMIT 1
    """, (task_id, op, turn_id, source["event_id"])).fetchone()
    fact = _payload(first)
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
    params = _object(_object(_received_payload(request).get("frame")).get("params"))
    if (params.get("threadId"), params.get("clientUserMessageId")) != (turn["thread_id"], turn["client_user_message_id"]):
        return None, {}
    return request["event_id"], native


def _notifications(db, turn, methods):
    names = dumps(sorted(methods))
    return db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND kind='native_record' AND turn_id=?
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.method') IN (SELECT value FROM json_each(?))
          ELSE 0 END
        UNION ALL
        SELECT * FROM codex_evidence WHERE task_id=? AND kind='native_record' AND turn_id IS NULL
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.method') IN (SELECT value FROM json_each(?))
            AND json_extract(payload,'$.frame.params.threadId')=?
            AND (json_extract(payload,'$.frame.params.turnId')=? OR json_extract(payload,'$.frame.params.turn.id')=?)
          ELSE 0 END
        ORDER BY event_id
    """, (turn["task_id"], turn["turn_id"], names, turn["task_id"], names,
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
            native = _object(_notification(_received_payload(row), turn).get("turn"))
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


def _claim_sources(db, turn, first, opening, stop, native, source):
    sources = {}

    def add(items, ref):
        for item_id, kind in items:
            sources.setdefault(item_id, {}).setdefault(kind, {})[ref["event_id"]] = ref

    if opening is not None:
        add(_items(native.get("items")), evidence_ref(source))
    for row in _notifications(db, turn, ("item/started", "item/completed")):
        if _writer_context(row, turn, first, opening, stop):
            add(_items([_notification(_received_payload(row), turn).get("item")]), evidence_ref(row))
    outcome = json.loads(turn["outcome_json"])
    status = outcome.get("stop_reason")
    if turn["terminal_kind"] == "native_stop" and status in TERMINAL_STATES:
        for row in _notifications(db, turn, ("turn/completed",)):
            native = _object(_notification(_received_payload(row), turn).get("turn"))
            completed = native.get("completedAt")
            if native.get("status") == status and (
                row["event_id"] == turn["terminal_seq"] or type(completed) is int and completed >= 0
            ):
                add(_items(native.get("items")), evidence_ref(row))
    for scan in db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND kind='history_scan'
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.scan_error') IS NULL
            AND json_extract(payload,'$.thread_id')=? AND (json_extract(payload,'$.native_turn_id') IS NULL
              OR json_extract(payload,'$.native_turn_id')=?) ELSE 0 END
        ORDER BY event_id
    """, (turn["task_id"], turn["thread_id"], turn["native_turn_id"])):
        for item_id, kind, ref in _scan_claims(db, scan, _payload(scan)).get(turn["native_turn_id"], ()):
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


def _relations(db, task_id, turn_id=None):
    scope = " AND turn_id=?" if turn_id is not None else ""
    params = (task_id,) if turn_id is None else (task_id, turn_id)
    latest = {}
    for row in db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND kind IN ('native_record_bound','native_record_unbound')
    """ + scope + " ORDER BY event_id", params):
        fact = _payload(row)
        ref = _object(fact.get("native_record_ref"))
        if type(ref.get("event_id")) is int:
            latest[ref["event_id"]] = (row, fact)
    return latest


def current_codex_record_bindings(db, task_id, turn_id=None):
    """Read current derived links, leaving superseded assertions available by reference."""
    for row, fact in _relations(db, task_id, turn_id).values():
        if row["kind"] == "native_record_bound" and fact.get("proof_version") == PROOF_VERSION:
            source, _ = _reference(db, task_id, fact["native_record_ref"])
            if source is not None:
                yield {**fact, "event_id": row["event_id"]}


def _refresh_turn(db, turn, trigger, arrivals=None):
    first, raw, source = _binding_proof(db, turn)
    if first is None:
        return []
    if arrivals is None:
        arrivals = [row for row in _notifications(db, turn, _UPDATE_TYPES.keys() | _ITEM_EVENTS) if row["turn_id"] is None]
    if not arrivals:
        return []
    opening, native = _writer_opening(db, turn, first, raw, source)
    stop = _writer_stop(db, turn, first, opening)
    saved = _relations(db, turn["task_id"], turn["turn_id"])
    sources = None
    inserted = []
    for arrival in sorted(arrivals, key=lambda row: row["event_id"]):
        raw = _received_payload(arrival)
        params = _notification(raw, turn)
        method = raw.get("method")
        item_id, required = _update_identity(method, params)
        if not text_id(item_id) or not text_id(required):
            continue
        if _writer_context(arrival, turn, first, opening, stop) and arrival["event_id"] < first["event_id"]:
            kind, reason, declarations = "native_record_bound", "original_writer", []
        else:
            if sources is None:
                sources = _claim_sources(db, turn, first, opening, stop, native, source)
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
        if prior is not None and prior[0]["kind"] == kind and prior[1].get("proof_version") == PROOF_VERSION and (
            kind == "native_record_bound" or prior[1].get("reason") == reason and prior[1].get("declarations") == declarations
        ):
            continue
        fact = {key: turn[key] for key in ("task_id", "operation_id", "turn_id", "thread_id", "native_turn_id")}
        fact.update(provider="codex", kind=kind, method=method, evidence_kind="native_event",
                    proof_version=PROOF_VERSION, native_record_ref=evidence_ref(arrival), binding_ref=evidence_ref(first),
                    connection_id=trigger["connection_id"], owner_epoch=trigger["owner_epoch"],
                    reason=reason, declarations=declarations)
        payload = dumps(fact, sort_keys=True).encode("utf-8")
        event_key = fingerprint(["codex_item_binding", arrival["event_id"], trigger["event_id"], kind])
        sha = fingerprint(fact)
        inserted.append(db.execute("""
            INSERT INTO codex_evidence(task_id,operation_id,turn_id,connection_id,owner_epoch,category,kind,
              recorded_at,payload,bytes,sha256,event_sha256)
            VALUES (?,?,?,?,?,'native_event',?,?,?,?,?,?) RETURNING event_id
        """, (turn["task_id"], turn["operation_id"], turn["turn_id"], trigger["connection_id"], trigger["owner_epoch"],
              kind, trigger["recorded_at"], payload, len(payload), sha, event_key)).fetchone()["event_id"])
    return inserted


def project_item_bindings(db, row, event, raw):
    """Apply the affected item relationships in the transaction that commits their input."""
    kind, task_id = row["kind"], row["task_id"]
    if kind == "history_scan":
        claims = _scan_claims(db, row, event)
        return [event_id for native_id in claims
                if (turn := _bound_turn(db, task_id, event.get("thread_id"), native_id)) is not None
                for event_id in _refresh_turn(db, turn, row)]
    if kind in {"thread_bound", "thread_observed"}:
        return [event_id for turn in db.execute("""
            SELECT * FROM codex_task_turn WHERE task_id=? AND thread_id=? AND native_turn_id IS NOT NULL
            ORDER BY session_prompt_seq
        """, (task_id, event.get("thread_id"))) for event_id in _refresh_turn(db, turn, row)]
    if kind in {"turn_bound", "terminal", "answer"} and (kind != "answer" or event.get("final") is True):
        turn = _bound_turn(db, task_id, event.get("thread_id"), event.get("native_turn_id"))
        return _refresh_turn(db, turn, row) if turn is not None else []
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
            arrivals = [row] if method in _UPDATE_TYPES or method in _ITEM_EVENTS and row["turn_id"] is None else None
            return _refresh_turn(db, turn, row, arrivals)
    return []

"""Offline schema 4 to Mode B migration. The legacy root is only opened read-only."""

from contextlib import closing, contextmanager
from datetime import datetime, timezone
from functools import lru_cache
from hashlib import sha256
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from chancery.usage.schema import _QUEUE_OBJECTS, _QUEUE_TRIGGERS

from . import DATABASE, StateError, _ensure_dir, _open_private, _sync_dir, _validate_tree, _validated_root
from .archive import _hex, file_facts, json_bytes, parse_json, validate_path
from .classify import LEGACY_FORMAT, MODEB_FORMAT, classify_snapshot
from .generation import (_connect, checkpoint, inspect_generation, modeb_checkpoint, modeb_cut, private_files,
                         verify_task_locks, open_state)
from .maintenance import (_exclusive, _external, _modeb_copy_file, _modeb_empty_target, _modeb_inspect, _modeb_install,
                          _modeb_layout, _modeb_rebind, _modeb_staging, _present, _save_backup)
from .modeb_schema import dump_json, write_meta
from .modeb_store import AdmissionKey, Ref, index_audit_failure, prepare_answer, read_answer_page
from .policy_file import POLICY, parse_policy, read_policy, write_policy
from .readonly import copy_database
from .v025_extension import _OPTIONAL_SCHEMA, ensure_program_file_identity
from .v026_schema import ACTIVE_DDL, ensure_operation_scheduling


_MAPPED = frozenset("""
task codex_task operation codex_operation turn codex_task_turn action codex_action interaction codex_interaction
permission_snapshot native_session attachment codex_connection codex_callee_thread
v025_steer v026_operation v026_capacity v026_operation_scheduling v026_business_outcome
v026_turn_configuration v026_confirmed_baseline v026_native_terminal v026_settlement v026_retirement v026_task_close
v026_event v026_subscription v026_delivery host_subscription codex_host_subscription host_event codex_host_event
call_audit codex_read_frontier usage_record usage_stream usage_turn_binding usage_scan usage_scope usage_scope_record
usage_evidence usage_due usage_pending v026_policy_publication
""".split())
_DERIVED = frozenset("""
sqlite_sequence state_meta codex_extension v025_settings codex_answer_chunk answer_chunk native_member native_event
permission_tool_event codex_evidence_record codex_evidence_scope codex_evidence codex_history_body codex_history_chunk
codex_usage_snapshot codex_usage_frontier v026_cutover
""".split())
_ARCHIVE_ONLY = frozenset("""
v025_agent_entry v025_program_observation v025_program_launch_observation v025_cc_switch_versions
v025_caller_session v025_wake_plan codex_answer_observation codex_turn host_delivery host_wait retirement_replay
""".split())
_PREFIXES = (("", "turn"), ("codex_", "codex_task_turn"))
_PROVIDERS = {"codex", "kimi", "dsh", "agy"}
_OPEN_INTERACTION = {"pending", "conflict", "auto_pending", "reply_unknown", "reply_written", "open", "needs_interaction"}
_OPEN_STEER = {"intent", "attempting", "send_unknown", "accepted", "pending", "sent"}
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _json(text, fallback=None):
    return parse_json(text) if text is not None else fallback


def _us(text):
    stamp = datetime.fromisoformat(text)
    if stamp.tzinfo is None:
        raise StateError("Legacy timestamp has no timezone")
    delta = stamp - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


@lru_cache(maxsize=1)
def _known_objects():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(ACTIVE_DDL)
        for ddl in (*_OPTIONAL_SCHEMA.values(), *_QUEUE_OBJECTS, *_QUEUE_TRIGGERS):
            db.execute(ddl)
        ensure_operation_scheduling(db)
        ensure_program_file_identity(db)
        db.execute("""CREATE TABLE retirement_replay (
            receipt_id TEXT PRIMARY KEY, phase TEXT NOT NULL CHECK(phase IN ('prepared','released')),
            sha256 TEXT NOT NULL
        ) WITHOUT ROWID""")
        return {(kind, name, table): (
            frozenset(row[1] for row in db.execute(f'PRAGMA table_xinfo("{name}")')) if kind == "table" else None
        ) for kind, name, table in db.execute("SELECT type,name,tbl_name FROM sqlite_schema")}


def _inventory(db):
    findings = []
    known = _known_objects()
    for kind, name, table in db.execute("SELECT type,name,tbl_name FROM sqlite_schema ORDER BY type,name"):
        item = {"type": kind, "name": name, "table": table}
        key = kind, name, table
        if key not in known or kind == "table" and (
            {row[1] for row in db.execute(f'PRAGMA table_xinfo("{name}")')} - known[key]
        ):
            disposition = "blocked"
        elif kind not in ("table", "view") or name in _DERIVED or name == "usage_input":
            disposition = "derived"
        elif name in _MAPPED:
            disposition = "mapped"
        elif name in _ARCHIVE_ONLY:
            disposition = "legacy_archive_only"
        else:
            disposition = "blocked"
        item["disposition"] = disposition
        if kind == "table" and key in known:
            item["rows"] = db.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
        findings.append(item)
    return findings


def _blockers(db, objects):
    from .cutover import _operations, _status

    blocked = [{"reason": "unknown_schema_object", **row} for row in objects if row["disposition"] == "blocked"]
    for table, key in (("task", "task_id"), ("operation", "operation_id"), ("action", "action_id"),
                       ("interaction", "request_id")):
        for value, in db.execute(f"SELECT {key} FROM {table} INTERSECT SELECT {key} FROM codex_{table}"):
            blocked.append({"reason": "cross_provider_id_conflict", "table": table, "id": value})
    for value, in db.execute("SELECT turn_id FROM turn INTERSECT SELECT turn_id FROM codex_task_turn"):
        blocked.append({"reason": "cross_provider_id_conflict", "table": "turn", "id": value})
    for row in _operations(db):
        status = _status(row)
        if row["phase"] in {"attempting", "unknown"} or status == "send_unknown":
            reason = "send_unknown"
        elif row["pending"]:
            reason = "unresolved_interaction"
        elif status != "other" or row["active_operation_id"] == row["operation_id"]:
            reason = "live_or_unproven_task"
        else:
            continue
        blocked.append({"reason": reason, **{k: row[k] for k in ("task_id", "operation_id", "request_key")}})
    for row in db.execute("SELECT task_id,operation_id,state FROM v026_capacity WHERE state<>'released'"):
        blocked.append({"reason": "capacity_still_held", **dict(row)})
    for table in ("action", "codex_action"):
        for row in db.execute(f"""SELECT task_id,operation_id,action_id,scope_key FROM {table}
                                  WHERE kind<>'prompt' AND phase IN ('attempting','unknown')"""):
            blocked.append({"reason": "send_unknown", **dict(row)})
    for table in ("interaction", "codex_interaction"):
        for row in db.execute(f"SELECT request_id,operation_id,state FROM {table}"):
            if row["state"] in _OPEN_INTERACTION:
                blocked.append({"reason": "unresolved_interaction", **dict(row)})
    for row in db.execute("SELECT steer_id,request_key,state FROM v025_steer"):
        if row["state"] in _OPEN_STEER:
            blocked.append({"reason": "unresolved_steer", **dict(row)})
    for row in db.execute("SELECT task_id,operation_id,state FROM v026_retirement WHERE state IN ('waiting','retryable')"):
        blocked.append({"reason": "unresolved_retirement", **dict(row)})
    return blocked


def _copy_tree_member(source, destination):
    missing = []
    for parent in destination.parents:
        if parent.exists():
            break
        missing.append(parent)
    for parent in reversed(missing):
        _ensure_dir(parent)
    _modeb_copy_file(source, destination)


@contextmanager
def _legacy_snapshot(source, scratch):
    from .cutover import _task_lock_findings
    from .retirement import migration_blockers

    _validate_tree(source)
    store = scratch / "store"
    _ensure_dir(store)
    copy_database(source, store)
    checkpoint(store)
    with _connect(store, immutable=True) as db:
        classification = classify_snapshot(db)
        if classification["generation_format"] != LEGACY_FORMAT:
            raise StateError("Mode B migration requires a schema 4 legacy root")
        objects = _inventory(db)
        blocked = _blockers(db, objects)
        findings, _, _ = _task_lock_findings(db, source)
        blocked.extend({"reason": "live_task_lock" if held else "task_lock_identity",
                        "provider": provider, "task_id": task_id, "detail": detail}
                       for (provider, task_id), (held, detail) in findings.items())
        blocked.extend(migration_blockers(source / "store", db))
        if not blocked:
            for path, _ in private_files(source / "store"):
                relative = path.relative_to(source / "store").as_posix()
                if relative in (DATABASE, DATABASE + "-wal", DATABASE + "-shm"):
                    continue
                validate_path(relative)
                destination = store / relative
                _copy_tree_member(path, destination)
            _modeb_copy_file(source / POLICY, scratch / POLICY)
            generation = inspect_generation(store, exact=False)
            verify_task_locks(source, generation.locks)
        else:
            generation = None
        yield db, classification, objects, blocked, generation


def _rows(db, table, op):
    return [dict(row) for row in db.execute(f"SELECT * FROM {table} WHERE operation_id=?", (op,))]


def _task_rows(db):
    tasks = [(row["seq"], 0, row) for row in db.execute("SELECT * FROM task")]
    tasks.extend((row["legacy_seq"], row["seq"], row) for row in db.execute("SELECT * FROM codex_task"))
    return sorted(tasks, key=lambda item: (item[0], item[1], item[2]["task_id"]))


def _import_tasks(old, new):
    for rank, (page_seq, _, row) in enumerate(_task_rows(old), 1):
        head = _json(row["head_json"])
        bounded_head = {"v": 1, "closed": head.get("native_session_closed") is True,
                        "legacy_page_seq": page_seq, "legacy_provider_seq": row["seq"]}
        for key in ("received_seq", "durable_seq", "consumed_seq"):
            if row[key] is not None:
                bounded_head[key] = row[key]
        new.execute("""INSERT INTO task(id,task_id,provider,workspace,project_key,created_us,owner_epoch,
                       revision,startup,head) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (rank, row["task_id"], row["provider"], row["workspace"], row["project_key"], _us(row["created_at"]),
                     row["owner_epoch"], row["revision"], row["startup_json"], dump_json(bounded_head)))


def _import_operation(old, new, row, prefix):
    task_id, op, provider = row["task_id"], row["operation_id"], row["provider"]
    op_meta = old.execute("SELECT * FROM v026_operation WHERE operation_id=? AND provider=?", (op, provider)).fetchone()
    task = old.execute(f"SELECT * FROM {prefix}task WHERE task_id=?", (task_id,)).fetchone()
    business = _rows(old, "v026_business_outcome", op)
    evidence = {
        "v": 1,
        "legacy_outcome": _json(row["outcome_json"]),
        "legacy_settlement": _rows(old, "v026_settlement", op),
        "legacy_terminal": _rows(old, "v026_native_terminal", op),
        "legacy_retirement": _rows(old, "v026_retirement", op),
        "legacy_close": _rows(old, "v026_task_close", op),
        "legacy_business": business,
    }
    if op_meta:
        evidence.update(confirmed=_json(op_meta["confirmed_json"]), side_effects=_json(op_meta["side_effects_json"]))
    dispatch = old.execute("""SELECT output_json FROM call_audit WHERE operation_id=? AND tool=?
                              AND published_seq IS NOT NULL ORDER BY published_seq LIMIT 1""",
                           (op, row["kind"])).fetchone()
    source_receipt = _json(dispatch[0], {}) if dispatch else {}
    receipt = {"v": 1, "status": "accepted", "accepted_at": row["accepted_at"]}
    for key in ("label", "message", "route_id", "policy_revision", "ticket", "notification_id", "settings"):
        if key in source_receipt:
            receipt[key] = source_receipt[key]
    fingerprint = row["fingerprint"]
    if not _hex(fingerprint):
        raise StateError(f"Operation {op} has no replayable admission fingerprint")
    if sha256(row["prompt_text"].encode()).hexdigest() != row["prompt_sha256"]:
        raise StateError(f"Original prompt digest differs at operation {op}")
    pk = new.execute("""INSERT INTO operation(operation_id,task,provider,kind,request_key,fingerprint,
          fingerprint_version,accepted_us,prompt,context,is_current,active,selection,receipt,business,facts)
          VALUES(?,(SELECT id FROM task WHERE task_id=?),?,?,?,?,?,?,?,?,?,0,?,?,?,?) RETURNING id""",
                     (op, task_id, provider, row["kind"], row["request_key"], bytes.fromhex(fingerprint),
                      op_meta["fingerprint_version"] if op_meta else 1, _us(row["accepted_at"]), row["prompt_text"],
                      row["prompt_context"] if "prompt_context" in row.keys() else "",
                      int(task["current_operation_id"] == op),
                      op_meta["selection_json"] if op_meta and op_meta["selection_json"] else "{}",
                      dump_json(receipt), business[0]["state"] if business else "unknown", dump_json(evidence))).fetchone()[0]
    return pk


def _legacy_summary(db, turn, *, codex):
    """Summarize verified legacy indexes without copying raw native traffic."""
    if codex:
        events = db.execute("SELECT event_id,kind FROM codex_evidence WHERE turn_id=? ORDER BY event_id",
                            (turn["turn_id"],))
        kinds = {"progress": "phase", "callback": "permission", "answer": "message", "terminal": "terminal"}
    else:
        events = db.execute("SELECT seq,disposition FROM native_event WHERE turn_id=? ORDER BY seq",
                            (turn["turn_id"],))
        kinds = {"answer_update": "message", "tool_call_update": "tool", "interaction_request": "permission",
                 "untagged_answer_after_cancelled_prompt": "message"}
    entries, head, omitted = [], [], []
    through = turn["terminal_seq"] or 0
    for seq, original in events:
        through = max(through, seq)
        kind = kinds.get(original)
        if kind is None:
            continue
        if entries and entries[-1]["kind"] == kind:
            entries[-1]["last_seq"] = seq
        else:
            entries.append({"kind": kind, "first_seq": seq, "last_seq": seq})
        if len(entries) > 56:
            entry = entries.pop(0)
            if len(head) < 8:
                head.append(entry)
            elif omitted:
                omitted[1], omitted[2] = entry["last_seq"], omitted[2] + 1
            else:
                omitted = [entry["first_seq"], entry["last_seq"], 1]
    result = {"format": "summary-v1", "turn_id": turn["turn_id"], "through_seq": through,
              "entries": [*head, *entries], "coverage": "legacy_import", "source_refs": [],
              "source_status": "legacy_archive_only"}
    if omitted:
        result["omitted"] = dict(zip(("first_seq", "last_seq", "count"), omitted, strict=True))
    if turn["answer_sha256"]:
        result["answer_ref"] = {"turn_id": turn["turn_id"], "sha256": turn["answer_sha256"]}
    return result


def _import_turn(old, new, row, pk, provider):
    from chancery.tasks.records import answer_facts

    op = row["operation_id"]
    is_codex = provider == "codex"
    binding = _json(row["native_binding_json"])
    if is_codex:
        session = str(UUID(row["thread_id"])) if row["thread_id"] is not None else None
        attachment = old.execute("SELECT * FROM codex_connection WHERE connection_id=?", (row["connection_id"],)).fetchone()
        task = old.execute("SELECT startup_json FROM codex_task WHERE task_id=?", (row["task_id"],)).fetchone()
        startup = _json(task[0])
        home = binding.get("home") or startup.get("codex_home") or "legacy"
        turn_id = row["native_turn_id"]
    else:
        attachment = old.execute("SELECT * FROM attachment WHERE connection_id=?", (row["connection_id"],)).fetchone()
        native = old.execute("SELECT * FROM native_session WHERE session_key=?", (row["session_key"],)).fetchone()
        home, session = native["home_ref"], native["native_session_id"]
        measured = old.execute("SELECT native_turn_json FROM usage_turn_binding WHERE turn_id=?", (row["turn_id"],)).fetchone()
        turn_id = _json(measured[0]) if measured else binding.get("native_turn_id")
    scope = dump_json((provider, home, session)) if session is not None else None
    if scope is not None:
        new.execute("UPDATE task SET session_scope=? WHERE task_id=?", (scope, row["task_id"]))
    config = dict(old.execute("""SELECT requested_json,thread_settings_json,effective_json
        FROM v026_turn_configuration WHERE turn_id=? AND provider=?""", (row["turn_id"], provider)).fetchone() or ())
    config = {key.removesuffix("_json"): _json(value) for key, value in config.items()}
    terminals = _rows(old, "v026_native_terminal", op)
    terminal_kind = row["terminal_kind"]
    terminal = ({"v": 1, "coverage": "legacy_import", "legacy": terminals[0] if terminals else {
        "kind": terminal_kind, "seq": row["terminal_seq"], "observed_at": row["terminal_at"],
    }} if terminal_kind else None)
    answer_info = answer_facts(old, provider, row)
    attribution = {"v": 1, "final": answer_info["final"], "reason": answer_info.get("final_reason"),
                   "legacy": answer_info.get("answer_attribution")}
    transcript = _legacy_summary(old, row, codex=is_codex)
    through = transcript["through_seq"]
    new.execute("""INSERT INTO turn(op,turn_id,connection_id,owner_epoch,native_scope,native_turn,prompt_seq,
        binding,config,terminal_kind,terminal_us,terminal_basis,attribution,progress,transcript,last_seq)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'{}',?,?)""",
                (pk, row["turn_id"], row["connection_id"], max(1, attachment["owner_epoch"]), scope,
                 dump_json(turn_id) if turn_id is not None else None, row["session_prompt_seq"],
                 dump_json({"v": 1, "provider": provider, "home": home, "session_id": session,
                            "connection_id": row["connection_id"], "owner_epoch": max(1, attachment["owner_epoch"]),
                            "prompt_seq": row["session_prompt_seq"], "prompt_rpc_id": _json(row["prompt_rpc_json"]),
                            "legacy": binding}),
                 dump_json(config), terminal_kind, _us(row["terminal_at"]) if terminal_kind else None,
                 dump_json(terminal) if terminal else None, dump_json(attribution), dump_json(transcript), through))
    if not row["answer_sha256"] and not row["answer_characters"]:
        return
    table = "codex_answer_chunk" if is_codex else "answer_chunk"
    parts, length = [], 0
    for start, end, body in old.execute(f"""SELECT from_char,to_char,body FROM {table}
                               WHERE turn_id=? ORDER BY from_char""", (row["turn_id"],)):
        if start != length or end - start != len(body):
            raise StateError(f"Original answer chunk has a gap at turn {row['turn_id']}")
        parts.append(body)
        length = end
    answer = prepare_answer("".join(parts))
    if (answer.chars, answer.sha256) != (row["answer_characters"], row["answer_sha256"]):
        raise StateError(f"Original answer digest or EOF differs at turn {row['turn_id']}")
    new.execute("INSERT INTO answer_blob VALUES(?,?,?,?,?,?,?)",
                (pk, bytes.fromhex(answer.sha256), answer.chars, answer.bytes, answer.codec, answer.offsets, answer.body))


def _import_turns(old, new):
    for prefix, turns in _PREFIXES:
        for row in old.execute(f"SELECT * FROM {prefix}operation ORDER BY rowid"):
            pk = _import_operation(old, new, row, prefix)
            turn = old.execute(f"SELECT * FROM {turns} WHERE operation_id=?", (row["operation_id"],)).fetchone()
            if turn:
                _import_turn(old, new, turn, pk, row["provider"])


def _op(db, key):
    row = db.execute("SELECT id FROM operation WHERE operation_id=?", (key,)).fetchone()
    return row[0] if row else None


def _legacy_frame(old, store, request, *, seq):
    from .journal import Member

    row = old.execute("""SELECT m.*,e.member_ordinal,e.turn_id,e.connection_id FROM native_event e
        JOIN native_member m ON (m.task_id,m.first_seq)=(e.task_id,e.member_first_seq)
        WHERE e.task_id=? AND e.seq=? AND e.operation_id=? AND e.turn_id=?""",
                      (request["task_id"], seq, request["operation_id"], request["turn_id"])).fetchone()
    if not row:
        raise StateError(f"Original ACP interaction range is absent for {request['request_id']}")
    member = Member(*(row[key] for key in Member.__dataclass_fields__))
    validate_path(member.file_rel)
    fd = _open_private(store / member.file_rel, os.O_RDONLY)
    try:
        frame = member.read_records(fd)[row["member_ordinal"]]
    finally:
        os.close(fd)
    if (frame["seq"], frame["turn_id"], frame["connection_id"]) != (seq, row["turn_id"], row["connection_id"]):
        raise StateError("Legacy interaction frame is outside its original scope")
    return frame


def _codex_frames(old, row):
    from .codex_payload import decode_payload

    for event in old.execute("""SELECT * FROM codex_evidence WHERE task_id=? AND connection_id=?
        AND turn_id=? AND kind='native_record' ORDER BY event_id""",
                             (row["task_id"], row["connection_id"], row["turn_id"])):
        value = _json(decode_payload(old, event))
        if isinstance(value.get("frame"), dict):
            yield event["event_id"], value


def _add_interaction(db, *, op, request, part, key, seq, conn, binding, parent=None, body=None, snap=None):
    digest = bytes.fromhex(snap["sha256"]) if snap is not None else sha256(body).digest()
    rpc = dump_json(_json(request["native_rpc_json"])) if part == "request" else None
    return db.execute("""INSERT INTO interaction(op,request_id,part,part_key,seq,generation,parent,state,method,
            rpc,conn,body,file_rel,sha,binding) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING id""",
                      (op, request["request_id"], part, key, seq, request["generation"], parent,
                       request["state"] if rpc is not None else None, request["method"] if rpc is not None else None,
                       rpc, conn, body, snap["file_rel"] if snap else None, digest, dump_json(binding))).fetchone()[0]


def _import_interactions(old, new, source, target):
    from chancery.permissions.source import read_snapshot as permission_snapshot

    for prefix, table in _PREFIXES:
        for row in old.execute(f"""SELECT i.*,t.connection_id AS turn_conn FROM {prefix}interaction i
                                JOIN {table} t USING(turn_id) ORDER BY i.rowid"""):
            conn, request_id = row["turn_conn"], row["request_id"]
            rpc = _json(row["native_rpc_json"])
            review = _json(row["review_json"])
            op = _op(new, row["operation_id"])
            updates, replies = {}, {}
            snapshots = []
            if prefix:
                request = None
                for seq, record in _codex_frames(old, row):
                    frame = record["frame"]
                    if dump_json(frame.get("id")) != dump_json(rpc):
                        continue
                    if record["direction"] == "in" and frame.get("method") == row["method"]:
                        request = (seq, dump_json(frame).encode())
                    elif record["direction"] == "out" and ("result" in frame or "error" in frame):
                        replies[seq] = dump_json(frame).encode()
                if request is None:
                    raise StateError(f"Original Codex callback is unavailable for {request_id}")
                request_seq, request_body = request
                representation = "legacy_structured_frame"
            else:
                request_seq = review.get("native_record_ref", {}).get("seq")
                frame = _legacy_frame(old, source, row, seq=request_seq)
                body = frame["raw"]
                original = _json(body)
                if (frame["direction"] != "in" or frame["connection_id"] != conn
                        or original.get("method") != row["method"] or dump_json(original.get("id")) != dump_json(rpc)):
                    raise StateError(f"Original ACP callback differs from its index for {request_id}")
                request_body = body
                representation = "legacy_wire"
                for item in old.execute("SELECT * FROM permission_snapshot WHERE request_id=? ORDER BY through_seq", (request_id,)):
                    _, document = permission_snapshot(source, item, row["task_id"])
                    bound = document["binding"]
                    if (bound["operation_id"], bound["turn_id"], bound["connection_id"], bound["native_request_id"]) != (
                            row["operation_id"], row["turn_id"], conn, rpc):
                        raise StateError(f"Fixed permission snapshot is outside the original scope for {request_id}")
                    if dump_json(document["request"]["params"]) != dump_json(original.get("params")):
                        raise StateError(f"Fixed permission snapshot differs from the original callback for {request_id}")
                    snapshots.append((item, document))
                tool = review.get("tool_call_id")
                known_updates = {seq for seq, in old.execute("""SELECT seq FROM permission_tool_event
                    WHERE task_id=? AND turn_id=? AND tool_call_id=?""", (row["task_id"], row["turn_id"], tool))}
                for seq in sorted(known_updates):
                    frame = _legacy_frame(old, source, row, seq=seq)
                    if frame["direction"] != "in":
                        raise StateError("Original permission update has wrong direction")
                    updates[seq] = frame["raw"]
                for _, document in snapshots:
                    for update in document["updates"]:
                        body = updates.get(update["observed_sequence"])
                        if body is None or dump_json(_json(body)["params"]["update"]) != dump_json(update["data"]):
                            raise StateError(f"Fixed permission update differs from the journal for {request_id}")
                for seq, in old.execute("""SELECT seq FROM native_event WHERE task_id=? AND turn_id=?
                                            AND direction='out' AND rpc_id_json=?""",
                                         (row["task_id"], row["turn_id"], row["native_rpc_json"])):
                    frame = _legacy_frame(old, source, row, seq=seq)
                    message = _json(frame["raw"])
                    if "result" in message or "error" in message:
                        replies[seq] = frame["raw"]
            parent = _add_interaction(new, op=op, request=row, part="request", key="0", seq=request_seq,
                                      conn=conn, body=request_body, binding={"v": 1, "coverage": representation,
                                                                            "legacy_review": review})
            for part, entries in (("update", updates), ("reply", replies)):
                for seq, body in entries.items():
                    _add_interaction(new, op=op, request=row, part=part, key=str(seq), seq=seq, conn=conn,
                                     body=body, parent=parent, binding={"v": 1, "coverage": representation})
            for item, _ in snapshots:
                path = target / item["file_rel"]
                _ensure_dir(path.parent)
                _modeb_copy_file(source / item["file_rel"], path)
                _add_interaction(new, op=op, request=row, part="snapshot", key=item["sha256"], seq=item["through_seq"],
                                 conn=conn, snap=item, parent=parent, binding={"v": 1, "coverage": "legacy_import",
                                                                            "legacy": dict(item)})


def _import_actions(old, new):
    for prefix, _ in _PREFIXES:
        for row in old.execute(f"SELECT * FROM {prefix}action ORDER BY rowid"):
            op = _op(new, row["operation_id"])
            parent = new.execute("SELECT id FROM interaction WHERE part='request' AND request_id=?",
                                 (row["request_id"],)).fetchone()
            action_scope = f"prompt:{op}" if row["kind"] == "prompt" else row["scope_key"]
            intent = {"v": 1, "legacy_scope": row["scope_key"], "legacy": _json(row["target_json"])}
            receipt = _json(row["receipt_json"])
            if not _hex(row["fingerprint"]):
                raise StateError(f"Unrecognized legacy action fingerprint for {row['action_id']}")
            new.execute("""INSERT INTO action(action_id,task,op,interaction,kind,scope_key,fingerprint,phase,
                  attempt,epoch,intent,receipt)
                  VALUES(?,(SELECT id FROM task WHERE task_id=?),?,?,?,?,?,?,?,
                  (SELECT max(1,owner_epoch) FROM task WHERE task_id=?),?,?)""",
                        (row["action_id"], row["task_id"], op, parent[0] if parent else None, row["kind"], action_scope,
                         bytes.fromhex(row["fingerprint"]), row["phase"], row["attempt_no"], row["task_id"],
                         dump_json(intent), dump_json(receipt) if receipt is not None else None))
    for row in old.execute("SELECT * FROM v025_steer"):
        phase = {"not_written": "not_sent", "in_turn": "confirmed", "rejected": "confirmed"}.get(row["state"], "unknown")
        new.execute("""INSERT INTO action(action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent,receipt)
            VALUES(?,(SELECT id FROM task WHERE task_id=?),?,'steer',?,?,?,1,?,?,?)""",
                    (row["steer_id"], row["task_id"], _op(new, row["operation_id"]), "legacy-steer:" + row["request_key"],
                     bytes.fromhex(row["fingerprint"]), phase, row["owner_epoch"], dump_json(dict(row)),
                     row["evidence_json"]))


def _import_capacity(old, new):
    scheduling = old.execute("SELECT 1 FROM sqlite_schema WHERE name='v026_operation_scheduling'").fetchone()
    for row in old.execute("SELECT * FROM v026_capacity"):
        op = _op(new, row["operation_id"])
        info = {}
        if scheduling:
            info = dict(old.execute("SELECT * FROM v026_operation_scheduling WHERE operation_id=? AND provider=?",
                                    (row["operation_id"], row["provider"])).fetchone() or ())
        new.execute("""INSERT INTO capacity(op,started_us,state,released_us,basis,proof,caller_key,conn_key,granularity,
                        resume_reason) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (op, _us(row["started_at"]), row["state"], _us(row["released_at"]) if row["released_at"] else None,
                     row["release_basis"], row["release_evidence_json"], info.get("caller_key"),
                     info.get("caller_connection_key"), info.get("caller_granularity", "legacy_unknown"),
                     "legacy_import" if info.get("pause_turn_id") else info.get("resume_reason")))


def _import_audit(old, new):
    for row in old.execute("SELECT * FROM call_audit ORDER BY published_seq"):
        output = _json(row["output_json"])
        failure_ns = output.get("audit_failure_at_ns")
        candidate = (isinstance(output.get("host_observations"), list)
                     and (output.get("client_info") or {}).get("name") == "codex-mcp-client")
        category = ("failure" if failure_ns or output.get("audit_errors") or output.get("is_error") is True
                    else "host_proof" if candidate
                    else "mutation" if row["tool"] in {"dispatch", "followup", "respond", "steer", "cancel", "close",
                                                      "report_issue"} else "host_proof")
        provider = row["provider"] if row["provider"] in _PROVIDERS else None
        if category == "failure":
            if type(failure_ns) is not int or failure_ns <= 0:
                # Some original records only timestamped the start of the call.
                received = output.get("received_at")
                failure_ns = _us(received) * 1000 if isinstance(received, str) else 0
            error = (output.get("audit_errors") or [output.get("error") or {}])[-1]
            output.setdefault("stage", error.get("stage", "tool"))
            output.setdefault("code", error.get("code", "internal_error"))
        new.execute("""INSERT INTO call_audit VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (row["invocation_id"], row["published_seq"], row["connection_id"], row["rpc_id_json"], row["tool"],
                     category, provider, _op(new, row["operation_id"]),
                     dump_json({"coverage": "legacy_import", "task_id": row["task_id"], "turn_id": row["turn_id"],
                                "input_ref": row["input_ref"], "provider": row["provider"]}),
                     bytes.fromhex(row["input_sha256"]) if _hex(row["input_sha256"]) else None, row["timing_json"],
                     dump_json(output) if category == "failure" else row["output_json"], int(candidate), failure_ns))
        if category == "failure" and row["published_seq"] is not None:
            index_audit_failure(new, row["invocation_id"], provider, failure_ns)
    frontier = old.execute("SELECT published_seq FROM codex_read_frontier WHERE singleton=1").fetchone()
    if frontier:
        write_meta(new, "host", "read-frontier", {"v": 1, "install_epoch": 1, "published_seq": frontier[0]})


def _add_event(new, op, key, revision, timestamp, facts):
    new.execute("""INSERT INTO delivery(op,event_key,revision,state,recorded_us,facts)
                 VALUES(?,?,?,'event',?,?) ON CONFLICT DO NOTHING""", (op, key, revision, timestamp, dump_json(facts)))
    return new.execute("SELECT id FROM delivery WHERE op=? AND event_key=? AND revision=? AND state='event'",
                       (op, key, revision)).fetchone()[0]


def _add_delivery(new, sub, event, notification, state, claim, receipt, consumption):
    new.execute("""INSERT INTO delivery(op,sub,event,event_key,revision,notification_id,state,
        recorded_us,facts,claim,receipt,consumption)
        SELECT op,?,id,event_key,revision,?,?,recorded_us,'{}',?,?,? FROM delivery WHERE id=?""",
                (sub, notification, state, claim, receipt, consumption, event))


def _import_delivery(old, new):
    subscriptions, events = {}, {}
    for row in old.execute("SELECT * FROM v026_subscription"):
        subscriptions[row["ticket"]] = new.execute("""INSERT INTO subscription(ticket,op,origin,conn,host,recipient_key,
           session,context,channel,state,level,binding,schedule) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING id""",
               (row["ticket"], _op(new, row["operation_id"]), row["origin_invocation_id"], row["connection_id"],
                row["host"], row["recipient_key"], row["host_session"], row["host_context"], row["channel"],
                row["state"], row["binding_level"], dump_json({"v": 1, "install_epoch": 1, "bound_at": row["bound_at"]}),
                row["schedule_json"] or "{}")).fetchone()[0]
    for row in old.execute("SELECT * FROM v026_event ORDER BY event_id"):
        events[row["event_id"]] = _add_event(new, _op(new, row["operation_id"]), row["kind"], row["revision"],
                                              _us(row["recorded_at"]), _json(row["facts_json"]))
    for row in old.execute("SELECT * FROM v026_delivery"):
        state = "delivery_unknown" if row["state"] == "claimed" else row["state"]
        _add_delivery(new, subscriptions[row["ticket"]], events[row["event_id"]], row["notification_id"], state,
                      row["claim_json"], row["delivery_json"], row["consumption_json"])
    for prefix in ("", "codex_"):
        for row in old.execute(f"SELECT * FROM {prefix}host_subscription"):
            ticket = row["ticket"]
            op = _op(new, row["operation_id"])
            binding = _json(row["binding_json"])
            linked = binding.get("notification_ticket")
            target = linked if linked in subscriptions else ticket
            if target in subscriptions:
                saved = new.execute("SELECT op,origin,host,session FROM subscription WHERE id=?",
                                    (subscriptions[target],)).fetchone()
                if tuple(saved) != (op, row["origin_invocation_id"], row["host"], row["host_session"]):
                    raise StateError(f"Conflicting legacy notification ticket: {ticket}")
            else:
                origin = new.execute("SELECT connection_id FROM call_audit WHERE invocation_id=? AND op=?",
                                     (row["origin_invocation_id"], op)).fetchone()
                if origin is None:
                    raise StateError(f"Legacy notification origin is not bound to its operation: {ticket}")
                session = row["host_session"]
                state, level = ("paused", "session") if session else ("closed", "pending")
                channel = "event_wake"
                if not session and row["host"] in {"claude", "codex", "dsh"}:
                    if row["host"] == "dsh":
                        channel, level = "scheduled_check", "origin_connection"
                    else:
                        raise StateError(f"Legacy notification has no verifiable session: {ticket}")
                subscriptions[ticket] = new.execute("""INSERT INTO subscription(ticket,op,origin,conn,host,recipient_key,
                    session,channel,state,level,binding,schedule) VALUES(?,?,?,?,?,?,?,?,?,?,?,'{}') RETURNING id""",
                    (ticket, op, row["origin_invocation_id"], origin[0], row["host"], "legacy:" + ticket, session,
                     channel, state, level, row["binding_json"])).fetchone()[0]
            for event in old.execute(f"SELECT * FROM {prefix}host_event WHERE ticket=?", (ticket,)):
                sub = subscriptions[target]
                key, revision = event["event_key"], event["event_revision"]
                if target == linked:
                    from chancery.hosts.events import _observation_revision

                    item = _json(event["observed_json"])
                    kind = item.get("event", key)
                    shared_revision = revision
                    if key.startswith("interaction:"):
                        kind, shared_revision = "needs_interaction", f"{key.partition(':')[2]}:{revision}"
                    elif kind in ("start_unconfirmed", "observation_ended"):
                        shared_revision = _observation_revision(item)
                    elif kind == "start_failed":
                        shared_revision = item.get("start_action_id", revision)
                    if new.execute("""SELECT 1 FROM delivery WHERE sub=? AND
                                     (event_key,revision) IN ((?,?),(?,?),(?,?))""",
                                   (sub, key, revision, kind, revision, kind, shared_revision)).fetchone():
                        continue
                identifier = _add_event(new, op, key, revision, 0,
                                        {"legacy": _json(event["orig_ref_json"])})
                if new.execute("SELECT 1 FROM delivery WHERE sub=? AND event=?", (sub, identifier)).fetchone():
                    continue
                consumed = event["consumption_json"]
                state = "consumed" if consumed else "delivery_unknown" if event["delivery_claim_json"] else "pending"
                notice = "legacy-" + sha256(json_bytes((ticket, event["event_key"], event["event_revision"]))).hexdigest()
                _add_delivery(new, sub, identifier, notice, state, event["delivery_claim_json"],
                              event["observed_json"], consumed)


def _add_usage(new, stream, key, kind, op, source, state, *, parts=None, basis=None, revision=0,
               model=None, timestamp=None, due=None):
    allowed = {"observed", "pending", "settled", "partial", "conflict", "unknown", "not_applicable"}
    new.execute("""INSERT INTO usage_ledger(stream,unit_key,kind,op,source_kind,state,revision,next_due_us,
           model,native_us,parts,basis) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                (stream, f"{kind}:{key}", kind, op, source, state if state in allowed else "unknown",
                 revision, _us(due) if due else None, model, _us(timestamp) if timestamp else None,
                 dump_json(parts or {}), dump_json({"v": 1, "coverage": "legacy_import", "native_state": state,
                                                   **(basis or {})})))


def _import_usage(old, new):
    streams = {}
    units = {}
    for row in old.execute("SELECT * FROM usage_stream"):
        stream = dump_json([row["source_kind"], row["native_scope"]])
        streams[row["source_id"]] = (stream, row["source_kind"])
        bindings = [dict(item) for item in old.execute("SELECT * FROM usage_turn_binding WHERE source_id=?",
                                                       (row["source_id"],))]
        _add_usage(new, stream, "legacy_stream", "frontier", None, row["source_kind"], "observed",
                   basis={"source_id": row["source_id"], "provider": row["provider"], "session_key": row["session_key"],
                          "native_frontier": _json(row["frontier_json"])})
        for binding in bindings:
            _add_usage(new, stream, "binding:" + binding["turn_id"], "frontier", _op(new, binding["operation_id"]),
                       row["source_kind"], "observed", basis={"turn_id": binding["turn_id"], "legacy": binding})
    for row in old.execute("SELECT * FROM usage_record ORDER BY usage_id"):
        stream, source = streams[row["source_id"]]
        key = row["native_unit_key"]
        units[row["usage_id"]] = (stream, "unit:" + key)
        parts = _json(row["token_parts_json"])
        refs = [dict(item) for item in old.execute("SELECT * FROM usage_evidence WHERE usage_id=?", (row["usage_id"],))]
        _add_usage(new, stream, key, "unit", _op(new, row["operation_id"]), source, row["state"], parts=parts,
                   basis={"turn_id": row["turn_id"], "counts": parts,
                          "legacy": {k: row[k] for k in ("native_turn_json", "native_prompt_json", "time_basis",
                                                       "billing_dimensions_json", "raw_counts_json", "reason_json")},
                          "archive_evidence": refs, "source_status": "legacy_archive_only"},
                   model=row["model"], timestamp=row["native_at"])
    for row in old.execute("SELECT d.*,s.scanned_revision,s.state,s.detail_json,s.next_due_at FROM usage_due d "
                           "LEFT JOIN usage_scan s USING(operation_id)"):
        _add_usage(new, "legacy:scan", row["operation_id"], "scan", _op(new, row["operation_id"]),
                   "legacy", row["state"] or "pending", revision=row["scanned_revision"] or 0, due=row["next_due_at"],
                   basis={"legacy": dict(row)})
    for row in old.execute("SELECT * FROM usage_scope"):
        entries = {role: [] for role in ("baseline", "selected")}
        for unit, role in old.execute("SELECT usage_id,role FROM usage_scope_record WHERE scope_key=?", (row["scope_key"],)):
            entries[role].append(units[unit])
        _add_usage(new, "legacy:scope", row["scope_key"], "scope", None, "legacy", row["state"],
                   basis={"legacy": dict(row), **entries})
    for row in old.execute("""SELECT s.*,e.operation_id,e.recorded_at FROM codex_usage_snapshot s
                               JOIN codex_evidence e USING(event_id) ORDER BY s.event_id"""):
        parts = _json(row["parts_json"])
        _add_usage(new, "legacy:codex_cumulative", str(row["event_id"]), "frontier",
                   _op(new, row["operation_id"]), "legacy_cumulative", "observed", parts=parts,
                   basis={"turn_id": row["turn_id"], "total_sha256": row["total_sha256"],
                          "issues": _json(row["issues_json"])}, timestamp=row["recorded_at"])
    for thread, event in old.execute("SELECT thread_id,event_id FROM codex_usage_frontier"):
        _add_usage(new, "legacy:codex_cumulative", "thread:" + thread, "frontier", None, "legacy_cumulative",
                   "observed", basis={"event_id": event, "thread_id": thread})


def _verify_mapping(old, state):
    deliveries = []
    with state.read() as db:
        for prefix, turns in _PREFIXES:
            for row in old.execute(f"SELECT * FROM {prefix}operation"):
                saved = db.execute("SELECT * FROM operation WHERE operation_id=?", (row["operation_id"],)).fetchone()
                if saved is None or saved["fingerprint"].hex() != row["fingerprint"]:
                    raise StateError("Migrated admission fingerprint did not round trip")
                result = state.admission_store.replay(
                    AdmissionKey(row["provider"], row["kind"], row["request_key"], row["fingerprint"],
                                 saved["fingerprint_version"]), task_id=row["task_id"], db=db)
                if not result or result.ref.operation_id != row["operation_id"]:
                    raise StateError("Migrated admission key did not replay its original operation")
            for row in old.execute(f"SELECT t.*,o.provider FROM {turns} t JOIN {prefix}operation o USING(operation_id)"):
                if not row["answer_sha256"]:
                    continue
                ref = Ref(row["task_id"], row["operation_id"], row["turn_id"], row["provider"])
                offset, digest = 0, sha256()
                while True:
                    page = read_answer_page(db, ref, offset, 12000, row["answer_sha256"])
                    digest.update(page.text.encode())
                    offset = page.next_offset
                    if page.eof:
                        break
                if offset != row["answer_characters"] or digest.hexdigest() != row["answer_sha256"]:
                    raise StateError("Migrated answer differs from original EOF or SHA")
        old_audit = [tuple(row) for row in old.execute("SELECT invocation_id,published_seq FROM call_audit ORDER BY invocation_id")]
        if old_audit != [tuple(row) for row in db.execute("SELECT invocation_id,published_seq FROM call_audit ORDER BY invocation_id")]:
            raise StateError("Migrated audit publication sequence differs from the source")
        for source, expected in (
            ("v026_delivery", "notification_id"),
            ("permission_snapshot", "sha256"),
        ):
            if source == "permission_snapshot":
                old_refs = {tuple(row) for row in old.execute(f"SELECT request_id,{expected} FROM {source}")}
                new_refs = {(row[0], row[1].hex()) for row in db.execute("SELECT request_id,sha FROM interaction WHERE part='snapshot'")}
            else:
                old_refs = {tuple(row) for row in old.execute(f"""SELECT {expected},
                    CASE state WHEN 'claimed' THEN 'delivery_unknown' ELSE state END FROM {source}""")}
                new_refs = {tuple(row) for row in db.execute("SELECT notification_id,state FROM delivery WHERE sub IS NOT NULL")}
            if not old_refs <= new_refs or source == "permission_snapshot" and old_refs != new_refs:
                raise StateError(f"Migrated {source} did not round trip")
        for row in old.execute("""SELECT r.*,s.source_kind,s.native_scope FROM usage_record r JOIN usage_stream s
                                  USING(source_id)"""):
            migrated = db.execute("SELECT parts FROM usage_ledger WHERE stream=? AND unit_key=?",
                                  (dump_json([row["source_kind"], row["native_scope"]]),
                                   "unit:" + row["native_unit_key"])).fetchone()
            if migrated is None or _json(migrated[0]) != _json(row["token_parts_json"]):
                raise StateError("Migrated usage contributions do not match the original unit")
        deliveries = [dict(row) for row in db.execute("""SELECT d.notification_id,d.state,s.ticket FROM delivery d
                     JOIN subscription s ON s.id=d.sub WHERE d.state NOT IN ('consumed','suppressed')
                     ORDER BY d.notification_id""")]
    locks = len(list((state.root / "locks").iterdir()))
    fragments = list((state.store / "usage" / "evidence").glob("*.bin"))
    if locks > 2 or fragments:
        raise StateError("Mode B candidate retained per-task locks or usage fragments")
    return {"lock_files": locks, "usage_bin_files": len(fragments), "unconsumed_deliveries": deliveries}


def _candidate(old, legacy, target, policy, lineage):
    with open_state(target, requested=MODEB_FORMAT) as state:
        revision = write_policy(state.root, policy)
        with state.write(notify=False) as tx:
            db = tx._db  # This destination-only import must install cross-table facts in one transaction.
            write_meta(db, "policy", "current", {"v": 1, "revision": revision, "sha256": revision})
            _import_tasks(old, db)
            _import_turns(old, db)
            _import_interactions(old, db, legacy, state.store)
            _import_actions(old, db)
            _import_capacity(old, db)
            _import_audit(old, db)
            _import_delivery(old, db)
            _import_usage(old, db)
            for row in old.execute("SELECT task_id,operation_id FROM v026_confirmed_baseline"):
                db.execute("UPDATE task SET head=json_set(head,'$.confirmed_baseline',?) WHERE task_id=?",
                           (row["operation_id"], row["task_id"]))
            write_meta(db, "generation", "cut", {"v": 1, **modeb_cut(db), "lineage": lineage})
        verified = _verify_mapping(old, state)
    modeb_checkpoint(target / "store" / DATABASE)
    return _modeb_inspect(target, exact=True), verified


def _install_candidate(target, scratch):
    with _exclusive(target, create=True) as lock:
        locks = target / "locks"
        if {path.name for path in target.iterdir()} != {"locks"} or {path.name for path in locks.iterdir()} != {"maintenance.lock"}:
            raise StateError("Mode B migration destination must be an independent empty state root")
        token = uuid4().hex
        with _modeb_staging(target, token, None, lock) as stage:
            _modeb_layout(stage)
            for path, _ in private_files(scratch / "store"):
                destination = stage / "store" / path.relative_to(scratch / "store")
                _copy_tree_member(path, destination)
            _modeb_copy_file(scratch / POLICY, stage / POLICY)
            installed = _modeb_rebind(stage, lock, 1, invalidate=False)
            os.close(_open_private(locks / "registry.lock", os.O_WRONLY | os.O_CREAT | os.O_EXCL))
            _sync_dir(locks)
            _modeb_install(target, token, None, installed, lock)
    return installed


def migrate(args, report):
    """Plan or prepare Mode B without changing source config, files or native processes."""
    from .cutover import _release_plan, _window_plan

    source, target = map(_validated_root, (args.state_dir, args.target_state_dir))
    # Check aliases and nesting both ways, including case-insensitive aliases of existing ancestors.
    _external(source, target, writing_backup=True)
    _external(target, source, writing_backup=True)
    if source.is_relative_to(target) or target.is_relative_to(source):
        raise StateError("Use independent source and target roots")
    if not _modeb_empty_target(target):
        raise StateError("Choose an empty target state root")
    backup = _external(source, args.backup_dir or target.with_name(target.name + "-backups"), writing_backup=True)
    _external(target, backup, writing_backup=True)
    if source.is_relative_to(backup) or target.is_relative_to(backup):
        raise StateError("Choose an independent backup directory")
    if bool(args.install_dir) != bool(args.release) or args.project and not args.install_dir:
        raise StateError("Managed cutover planning requires both --install-dir and --release")
    report.update(target={"path": str(target), "generation_format": MODEB_FORMAT}, source={"path": str(source)},
                  blocked=[], status="planned", stage="offline_preflight")
    fixed = source / "locks" / "maintenance.lock"
    with os.fdopen(_open_private(fixed, os.O_RDONLY), "rb") as lock:
        from . import _flock_try

        if not _flock_try(lock.fileno()):
            raise StateError("Take the legacy root offline before migrating")
        if not os.path.samestat(os.fstat(lock.fileno()), fixed.lstat()) or _present(source / "maintenance.json"):
            raise StateError("Source maintenance identity changed or maintenance is pending")
        with TemporaryDirectory(prefix="ch-modeb-migrate.", dir=source.parent) as work:
            work = Path(work)
            legacy = work / "legacy"
            _ensure_dir(legacy)
            with _legacy_snapshot(source, legacy) as (db, info, objects, blocked, generation):
                report.update(source={"path": str(source), **{key: info[key] for key in
                              ("generation_format", "root_id", "state_root_id", "install_epoch")}},
                              objects=objects, blocked=blocked)
                if blocked:
                    report["status"] = "blocked"
                    raise StateError("Legacy root has migration blockers. Review the listed IDs and original keys.")
                policy, policy_sha = read_policy(legacy / POLICY)
                if args.policy_file:
                    policy = Path(args.policy_file).expanduser().read_bytes()
                    policy_sha = sha256(policy).hexdigest()
                parse_policy(policy)
                report.update(policy_revision=policy_sha, pre_cut_sha256=generation.descriptor["sha256"],
                              source_cut=generation.cut)
                approval = {"source": report["source"], "target": report["target"], "cut": report["pre_cut_sha256"],
                            "policy_revision": policy_sha, "backup_directory": str(backup)}
                approval_sha = sha256(json_bytes(approval)).hexdigest()
                plan = release = None
                if args.install_dir:
                    from chancery.policy.config import parse_policy as parse_selection_policy

                    release, plan = _release_plan(args, None)
                    _window_plan(args, report, plan, source, target, backup, lock_drifts=[], lock_mismatch=False,
                                 finalizations_sha256=approval_sha, policy=parse_selection_policy(policy))
                    approval_sha = report["approval_sha256"]
                elif not args.dry_run and args.approve is not None and args.approve != approval_sha:
                    raise StateError("Source cut or migration options changed. Review a fresh dry-run.")
                report["approval_sha256"] = approval_sha
                report["cut_id"] = approval_sha[:32]
                scratch = work / "candidate"
                lineage = {key: value for key, value in report["source"].items() if key != "path"}
                lineage.update(cut=generation.cut, sha256=report["pre_cut_sha256"], approval_sha256=approval_sha,
                               activation="offline_prepared", cut_id=report["cut_id"])
                if plan:
                    lineage["managed_cutover"] = {
                        "pointer": report["pointer"], "registrations": report["registrations"],
                        "routes": report["routes"], "projects": plan["projects"],
                        "release_sha256": plan["release_sha256"], "snapshot_sha256": plan["snapshot_sha256"],
                    }
                try:
                    candidate, verified = _candidate(db, legacy / "store", scratch, policy, lineage)
                except (StateError, OSError, ValueError, sqlite3.Error) as exc:
                    report["blocked"].append({"reason": "unmappable_required_fact", "detail": str(exc)})
                    report["status"] = "blocked"
                    raise
                report["verified"] = verified
                report["activation"] = {"status": "blocked" if verified["unconsumed_deliveries"] else "offline_prepared",
                                        "pending_deliveries": len(verified["unconsumed_deliveries"])}
                report["target_cut"] = candidate["cut"]
                if args.dry_run:
                    return
                if _present(source / "maintenance.json") or not os.path.samestat(os.fstat(lock.fileno()), fixed.lstat()):
                    raise StateError("Source maintenance identity changed before installation")
                archive, _ = _save_backup(legacy / "store", backup, generation)
                report["backup"] = str(archive)
                if release:
                    with release.confirm_plan(plan):
                        installed = _install_candidate(target, scratch)
                else:
                    installed = _install_candidate(target, scratch)
                with open_state(target, requested=MODEB_FORMAT) as state:
                    final = _verify_mapping(db, state)
                if final != verified:
                    raise StateError("Installed migration readback differs from previewed candidate")
                report.update(status="migrated", stage="offline_verified")
                report["target"].update({key: installed[key] for key in ("root_id", "state_root_id", "install_epoch")})

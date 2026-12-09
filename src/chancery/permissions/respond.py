"""Route callback replies to their original owner and turn."""

import json

from chancery.common import ToolError, fingerprint
from chancery.native import encode
from chancery.state.v026_scheduling import clear_pause
from chancery.tasks import reads, records
from chancery.tasks.controller import PersistenceFailed
from .projection import SOURCE_ERRORS, latest_frontier, request_binding
from .review import ALLOW, PENDING_REVIEW, awaiting_review, make_review, original_options
from .source import read_snapshot, source_text

UNRESOLVED = {"intent", "attempting", "sent", "unknown"}


def _form(content, params):
    schema = params.get("requestedSchema")
    if (params.get("mode", "form") != "form" or not isinstance(schema, dict) or schema.get("type") != "object"
            or set(schema) - {"type", "properties", "required", "title", "description", "additionalProperties"}):
        raise ValueError("The native elicitation form is unsupported")
    fields, required = schema.get("properties"), schema.get("required", [])
    if (not isinstance(fields, dict) or not isinstance(required, list)
            or not all(isinstance(key, str) and key in fields for key in required)
            or len(set(required)) != len(required) or schema.get("additionalProperties", False) is not False
            or not isinstance(content, dict) or content.keys() - fields.keys() or not all(key in content for key in required)):
        raise ValueError("The answer must match all required native form fields")
    for name, value in content.items():
        _field(value, fields[name])


def _choices(definition, keyword):
    choices = definition[keyword]
    if keyword != "enum":
        if not isinstance(choices, list) or any(
            not isinstance(choice, dict) or set(choice) - {"const", "title", "description"} for choice in choices
        ):
            raise ValueError("The native question choices are unsupported")
        choices = [choice.get("const") for choice in choices]
    if (not isinstance(choices, list) or not choices or any(not isinstance(choice, str) for choice in choices)
            or len(set(choices)) != len(choices)):
        raise ValueError("Native question choices must be distinct strings")
    return choices


def _length(value, definition, lower, upper):
    for key in (lower, upper):
        if key not in definition:
            continue
        limit = definition[key]
        if type(limit) is not int or limit < 0 or (len(value) < limit if key == lower else len(value) > limit):
            raise ValueError("The answer violates the native field length constraints")


def _field(value, definition):
    common = {"type", "title", "description"}
    if not isinstance(definition, dict):
        raise ValueError("An original form field is missing its schema")
    if definition.get("type") == "string":
        if set(definition) - common - {"enum", "oneOf", "minLength", "maxLength"} or not isinstance(value, str):
            raise ValueError("The question requires a supported text field")
        for key in definition.keys() & {"enum", "oneOf"}:
            if value not in _choices(definition, key):
                raise ValueError("The answer does not match a native choice")
        _length(value, definition, "minLength", "maxLength")
        return
    if definition.get("type") == "array":
        if set(definition) - common - {"items", "minItems", "maxItems", "uniqueItems"} or not isinstance(value, list):
            raise ValueError("The question requires a supported multi-select field")
        items = definition.get("items")
        unique = definition.get("uniqueItems", True)
        if (not isinstance(items, dict) or set(items) - {"anyOf", "enum", "type"}
                or items.get("type", "string") != "string" or len(items.keys() & {"anyOf", "enum"}) != 1
                or type(unique) is not bool):
            raise ValueError("The native multi-select choices are unsupported")
        choices = _choices(items, "anyOf" if "anyOf" in items else "enum")
        if (any(not isinstance(choice, str) or choice not in choices for choice in value)
                or len(set(value)) != len(value)):
            raise ValueError("The answer must contain distinct native choices")
        _length(value, definition, "minItems", "maxItems")
        return
    raise ValueError("The native form field type is unsupported")


def _response(request, facts, fields, *, option_id=None, review_sha256=None,
              source_snapshot_sha256=None, action="accept", content=None):
    params = facts["params"]
    permission = facts["kind"] == "permission"
    if not permission and (review_sha256 is not None or source_snapshot_sha256 is not None):
        raise ToolError("invalid_params", "Questions do not accept permission review digests", **fields)
    if request["method"] == "elicitation/create":
        if option_id is not None or action not in ("accept", "decline", "cancel") or (action == "accept") != (content is not None):
            raise ToolError("invalid_params", "Invalid native elicitation action or content", **fields)
        if action == "accept":
            try:
                _form(content, params)
            except ValueError as exc:
                raise ToolError("invalid_params", str(exc), **fields) from exc
            return {"action": action, "content": content}, None
        return {"action": action}, None
    if option_id is None or content is not None or action != "accept":
        raise ToolError("invalid_params", "An option reply requires one original option ID", **fields)
    options = original_options(params)
    choice = next((option for option in options or () if option["optionId"] == option_id), None)
    if choice is None:
        raise ToolError("permission_review_required" if permission else "invalid_params",
                        "The native option is missing or the original list is invalid", **fields)
    return {"outcome": {"outcome": "selected", "optionId": option_id}}, choice["kind"] if permission else None


def lookup_request(db, task_id, request_id):
    task = records.task_row(db, task_id)
    return task, *_acp_request(db, task, request_id)


def _acp_request(db, task, request_id):
    task_id = task["task_id"]
    if task["provider"] not in ("kimi", "agy"):
        raise ToolError("unsupported_provider", "DSH has no interactive response queue", task_id=task_id)
    request = db.execute("SELECT * FROM interaction WHERE task_id=? AND request_id=?", (task_id, request_id)).fetchone()
    if request is None:
        raise ToolError("binding_mismatch", "The request does not belong to this task", task_id=task_id,
                        request_id=request_id)
    fields = {name: request[name] for name in ("task_id", "operation_id", "turn_id", "request_id")}
    return request, json.loads(request["review_json"]), fields


def _scope(fields):
    return f"reply:{fields['operation_id']}:{fields['request_id']}"


def _replay(action, response_hash, fields, known_write):
    if action is None:
        return False
    phase = action["phase"]
    if phase == "not_sent" or (phase not in {"sent", "confirmed"} and known_write(action) == "not_written"):
        return False
    if json.loads(action["target_json"]).get("response_sha256") != response_hash:
        raise ToolError("binding_mismatch", "The request is occupied by another reply", **fields)
    return True


def _reply(service, action, fields, audit, replayed, *, recovery=None):
    audit.bind(**fields, action_id=action["action_id"])
    body = {**fields, "action_id": action["action_id"],
            "delivery": reads.observed_delivery(service, action, recovering=recovery is not None),
            "replayed": replayed}
    if recovery is not None:
        body["recovery"] = recovery
    errors = audit.errors(fields["operation_id"])
    if errors:
        body["audit_errors"] = errors
    return body


def _reject_terminal_request(db, fields, provider):
    turn = records.turn_row(db, fields["operation_id"], provider)
    if turn is not None and turn["turn_id"] == fields["turn_id"] and turn["terminal_kind"] is not None:
        raise ToolError("binding_mismatch", "The request is no longer pending on its original live turn", **fields)


def _check_codex_request(db, task_id, request_id):
    fields = db.execute("""
        SELECT task_id,operation_id,turn_id,request_id FROM codex_interaction WHERE task_id=? AND request_id=?
    """, (task_id, request_id)).fetchone()
    if fields is not None:
        _reject_terminal_request(db, dict(fields), "codex")
    return fields


def _saved_acp_reply(service, db, audit, fields, response_hash, provider):
    action = records.by_scope(db, _scope(fields))
    if _replay(action, response_hash, fields, service.known_write):
        recovery = service.recovery_status(records.task_row(db, fields["task_id"]))
        return _reply(service, action, fields, audit, True, recovery=recovery)
    _reject_terminal_request(db, fields, provider)


def _verify_target(db, ctrl, task, fields, request):
    op, turn_id = fields["operation_id"], fields["turn_id"]
    turn = records.turn_row(db, op)
    cancel = records.by_scope(db, f"cancel:{op}")
    if (ctrl.current_prompt is None or ctrl.current_prompt[:2] != (op, turn_id)
            or ctrl.session is None or ctrl.transport is None or ctrl.eof or ctrl.unusable
            or task["current_operation_id"] != op or task["active_operation_id"] != op
            or turn is None or turn["terminal_kind"] is not None or turn["turn_id"] != turn_id
            or turn["connection_id"] != ctrl.connection or turn["session_key"] != ctrl.session_key
            or request["state"] != "pending"
            or cancel is not None and cancel["phase"] in UNRESOLVED):
        raise ToolError("binding_mismatch", "The request is no longer pending on its original live turn", **fields)
    return turn


def _verify_review(ctrl, task, fields, facts, request, turn, snapshot, latest, args):
    received = facts.get("permission_review")
    want = args.get("review_sha256")
    want_source = args.get("source_snapshot_sha256")
    if (received is None or facts["review_generation"] != request["generation"]
            or latest != received["latest_native_frontier"] or not ctrl._caught_up()):
        raise ToolError("permission_changed", "The native permission frontier advanced. Read the current review.", **fields)
    # A pending status carries a refusal-only review. Keep that meaning if
    # its final snapshot arrives while the caller is still reading evidence.
    pending_only = (received["status"] == "review_required" and want is not None and want_source is None
                    and any(want == awaiting_review(received["binding"], facts["params"], reason)["review_sha256"]
                            for reason in PENDING_REVIEW))
    if (want is not None and want != received["review_sha256"] and not pending_only
            or want_source is not None and want_source != received["source_snapshot_sha256"]):
        raise ToolError("permission_changed", "The permission review or source digest changed", **fields)
    if (received["status"] == "review_required" or want is None
            or received["status"] == "full_read_required" and want_source is None):
        raise ToolError("permission_review_required", "Allow requires a current review and any required source digest",
                        **fields)
    if snapshot is None:
        raise ToolError("source_unavailable", "The original permission snapshot is unavailable", **fields)
    try:
        _, doc = read_snapshot(ctrl.state.store, snapshot, task["task_id"])
        binding = request_binding(request, facts, turn, ctrl.session)
        review = make_review(binding, facts["params"], doc, snapshot, latest, task["workspace"], provider=task["provider"])
    except SOURCE_ERRORS as exc:
        raise ToolError("source_unavailable", "The original permission source failed verification", **fields) from exc
    if (doc["binding"] != binding or source_text(doc["request"]["params"]) != source_text(facts["params"])
            or snapshot["through_seq"] != latest or review["review_sha256"] != want):
        raise ToolError("permission_changed", "The original source no longer supports this permission review", **fields)


def respond(service, audit, task_id, request_id, **args):
    if getattr(service, "modeb_projection", None) is not None:
        return service.respond(audit, task_id, request_id, **args)
    with service.state.read() as db:
        task = records.task_row(db, task_id)
        provider = task["provider"]
        if provider == "codex":
            if _check_codex_request(db, task_id, request_id) is not None:
                service._check_native_access(db, task)
                service._check_recovery(task)
        else:
            request, facts, fields = _acp_request(db, task, request_id)
            audit.bind(provider=provider, **fields)
            reply, choice = _response(request, facts, fields, **args)
            response_hash = fingerprint(reply)
            if saved := _saved_acp_reply(service, db, audit, fields, response_hash, provider):
                return saved
            service._check_native_access(db, task)
    if provider == "codex":
        ctrl = service.controller(task_id)
        if ctrl is None:
            raise ToolError("binding_mismatch", "The original Codex request connection is unavailable",
                            task_id=task_id, request_id=request_id)
        arguments = {**args, "task_id": task_id, "request_id": request_id}

        def check_request():
            with service.state.read() as db:
                _check_codex_request(db, task_id, request_id)

        return service._with_controller(ctrl, lambda owner: owner.respond(arguments, audit), read_reply=check_request)

    def read_reply():
        with service.state.read() as db:
            return _saved_acp_reply(service, db, audit, fields, response_hash, provider)

    try:
        with audit.measure("lock"):
            ctrl = service._claim(task_id)
        return service._with_controller(
            ctrl, lambda owner: _send(owner, audit, fields, reply, response_hash, choice, args), read_reply=read_reply,
        )
    except ToolError as exc:
        if not exc.may_have_sent and exc.code in {"owner_conflict", "recovery_unavailable"}:
            if saved := read_reply():
                return saved
        raise
    except PersistenceFailed as exc:
        with service.state.read() as db:
            action = records.by_scope(db, _scope(fields))
            if action is not None and service.known_write(action) is not None:
                return _reply(service, action, fields, audit, False)
        raise ToolError("audit_unavailable", "Could not persist the reply before native delivery", **fields) from exc


def _send(ctrl, audit, fields, reply, response_hash, choice, args):
    ctrl._service_received_prefix()
    service = ctrl.service
    with ctrl.state.read() as db:
        task, request, facts, _ = lookup_request(db, fields["task_id"], fields["request_id"])
        action = records.by_scope(db, _scope(fields))
        if _replay(action, response_hash, fields, service.known_write):
            return _reply(service, action, fields, audit, True)
        turn = _verify_target(db, ctrl, task, fields, request)
        if choice in ALLOW:
            review = facts.get("permission_review", {})
            snapshot = db.execute("SELECT * FROM permission_snapshot WHERE request_id=? AND sha256=?",
                                  (fields["request_id"], review.get("source_snapshot_sha256"))).fetchone()
            latest = latest_frontier(db, request, facts)
    if choice in ALLOW:
        with audit.measure("artifact_read"):
            _verify_review(ctrl, task, fields, facts, request, turn, snapshot, latest, args)
    ident = json.loads(request["native_rpc_json"])
    message = {"jsonrpc": "2.0", "id": ident, "result": reply}
    raw = encode(message)
    with service._admission(audit) as db:
        task = ctrl._owned(db)
        current = db.execute("SELECT state,generation FROM interaction WHERE request_id=?",
                             (fields["request_id"],)).fetchone()
        if current is None or current["generation"] != request["generation"]:
            raise ToolError("permission_changed", "The native request changed before the reply", **fields)
        _verify_target(db, ctrl, task, fields, current)
        if not ctrl._caught_up():
            raise ToolError("permission_changed", "The native receive frontier advanced before the reply", **fields)
        target = {"response_sha256": response_hash}
        if action is None:
            action = records.add_action(db, task, fields["operation_id"], fields["turn_id"], "reply",
                                        _scope(fields), target, audit,
                                        request_id=fields["request_id"])
        elif json.loads(action["target_json"]).get("response_sha256") != response_hash:
            db.execute("UPDATE action SET fingerprint=? WHERE action_id=?", (fingerprint(target), action["action_id"]))
        audit.admit(db, **fields, provider=task["provider"], action_id=action["action_id"])
        action = ctrl._attempt_action(db, action, fields["turn_id"], ident, generation=request["generation"],
                                      attempt_invocation_id=audit.invocation_id,
                                      response_sha256=response_hash,
                                      review_sha256=args.get("review_sha256"),
                                      source_snapshot_sha256=args.get("source_snapshot_sha256"))
        clear_pause(db, task["provider"], fields["task_id"], "respond",
                    operation_id=fields["operation_id"], record=True)
    ctrl.pause.reset()
    ctrl._send_action(action, message, raw, audit, require_caught_up=True, recheck_permission=choice in ALLOW)
    with ctrl.state.read() as db:
        action = records.by_action(db, action["action_id"])
        error = json.loads(action["receipt_json"] or "{}").get("write_error")
        if error and error.get("origin") == "native_received_prefix_pending":
            raise ToolError("permission_changed", "The native receive frontier advanced before the reply",
                            action_id=action["action_id"], **fields)
        return _reply(service, action, fields, audit, False)

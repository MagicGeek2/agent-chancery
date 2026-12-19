"""Read task heads and selected evidence through short WAL snapshots."""


from chancery.common import ToolError, digest, dumps
from chancery.native.agy import reset_duration
from chancery.state.artifact import read_artifact


def workspace_in_flight(db, workspace, operation_id):
    from chancery.policy.presentation import quote_excerpt

    rows = db.execute("""
        SELECT t.task_id,o.operation_id,o.provider,o.business AS state,json_extract(o.selection,'$.label') AS label
        FROM capacity c JOIN operation o ON o.id=c.op JOIN task t ON t.id=o.task
        WHERE c.state<>'released' AND t.workspace=? AND o.operation_id<>?
        ORDER BY c.started_us DESC,o.id DESC LIMIT 3
    """, (workspace, operation_id))
    return [dict(row) | {"label": quote_excerpt(row["label"], 40)} for row in rows]


def read_status(service, task_id, audit=None, *, wait_heads=None, final=False):
    projection = service.modeb_projection
    return limit_details(projection.status(task_id, audit=audit))


def limit_details(body):
    basis = body.get("terminal_basis") or {}
    if basis.get("reason") == "agy_usage_limit_reached":
        if duration := reset_duration(basis.get("source_ref", {}).get("resets_in")):
            body["terminal_basis"] = {**basis, "resets_in": duration}
            body["resets_in"] = duration
    return body


def _task_limits(service, tasks):
    # Summary pages omit terminal_basis. Read only the matching immutable turns,
    # in one batch, even if a followup became current after the page snapshot.
    missing = {}
    for task in tasks:
        if task.get("provider") == "agy" and task.get("state") == "failed":
            if "terminal_basis" in task:
                limit_details(task)
            else:
                missing[task["operation_id"]] = task
    if not missing:
        return
    with service.state.read() as db:
        for operation, duration in db.execute(f"""
            SELECT o.operation_id,json_extract(b.terminal_basis,'$.source_ref.resets_in')
            FROM operation o JOIN turn b ON b.op=o.id
            WHERE o.operation_id IN ({','.join('?' for _ in missing)})
              AND json_extract(b.terminal_basis,'$.reason')='agy_usage_limit_reached'
        """, tuple(missing)):
            if value := reset_duration(duration):
                missing[operation].update(resets_in=value, terminal_basis={
                    "reason": "agy_usage_limit_reached", "resets_in": value,
                })


def tasks_page(service, provider=None, cursor=None, limit=20, *, scope="all", state_filter="all", view="full", audit=None):
    projection = service.modeb_projection
    caller = service.caller_for(audit) if scope == "mine" else None
    page = projection.page_tasks(provider, cursor, limit, scope=scope, state_filter=state_filter, view=view,
                                 owner_key=caller.key if caller is not None else None)
    _task_limits(service, page["tasks"])
    if caller is not None:
        page["scope_basis"] = caller.granularity
    return page


def _page(text, offset, sha, total, want_sha):
    if want_sha is not None and want_sha != sha:
        raise ToolError("snapshot_changed", "The selected snapshot has changed", snapshot_sha256=sha)
    if offset > total:
        raise ToolError("invalid_params", "Offset exceeds the selected text", field="offset", total_characters=total)
    end = offset + len(text)
    return {"text": text, "offset": offset, "next_offset": end, "eof": end == total,
            "total_characters": total, "snapshot_sha256": sha}


def _json_page(value, offset, limit, want_sha):
    whole = dumps(value, sort_keys=True)
    return _page(whole[offset:offset+limit], offset, digest(whole), len(whole), want_sha)


def _configuration_summary(configuration, provider, *, requested_defaults=None):
    """Keep field evidence without repeating its binding or native records."""
    settings = {"model", "reasoning_effort", "service_tier", "mode", "permission_policy", "permission_mode",
                "permissions.mode", "permissions.sandbox", "permissions.approval_policy"}
    requested = configuration.get("requested", {})
    requested = requested.get("resolved", requested)
    defaults = requested_defaults or {}
    requested_summary = {key: defaults[key] for key in defaults.keys() & settings}
    if isinstance(permissions := defaults.get("permissions"), dict):
        requested_summary.update({f"permissions.{key}": value for key, value in permissions.items()
                                  if f"permissions.{key}" in settings})
    for key in requested.keys() & settings:
        value = requested[key]
        if isinstance(value, dict):
            value = value.get("value")
        if value is not None:
            requested_summary[key] = value

    effective = configuration.get("effective", {})
    effective = effective.get("fields", effective)
    names = {"model", "reasoning_effort"} | (effective.keys() & settings)
    if provider == "codex":
        names.add("service_tier")
    fields = {}
    for name in names:
        fact = effective.get(name, {})
        field = {"value": fact.get("value"), "source": fact.get("source"), "level": fact.get("level", "unknown")}
        if reason := fact.get("reason"):
            field["reason"] = reason
        elif field["level"] == "unknown":
            field["reason"] = "evidence_not_observed"
        fields[name] = field
    return {"requested": requested_summary, "effective": {"fields": fields}}


def _configuration_summary_page(summary, subject, offset, limit, snapshot_sha256):
    # The four axes are always present. Avoid echoing the same native model
    # on every summary page. Keep reroutes explicit to distinguish them from
    # the thread model, and never substitute an unconfirmed or conflicting fact.
    model = subject["model"]
    effective = summary["effective"]["fields"]["model"]
    if (model["level"] == "native_confirmed" and effective["level"] == "server_reported"
            and effective["value"] == model["value"] and effective["source"] != "model/rerouted"):
        subject = {key: fact for key, fact in subject.items() if key != "model"}
    return {"subject": subject, **_json_page(summary, offset, limit, snapshot_sha256)}


def result(service, audit, task_id, section="answer", turn_id=None, request_id=None, offset=None, limit=12000,
           snapshot_sha256=None, *, view="full", transcript_view="summary", source_ref=None, operation_id=None):
    from chancery.state.modeb_projection import select_operation
    from chancery.state.modeb_schema import load_json
    from .delegation_state import session_link

    projection = service.modeb_projection
    if operation_id is not None:
        with service.state.read() as db:
            selected = select_operation(db, task_id, operation_id=operation_id, turn_id=turn_id)
            turn_id = selected["turn_id"]
            if turn_id is None and (not selected["is_current"] or section == "transcript"):
                raise ToolError("binding_mismatch", "The operation has no selectable turn.", operation_id=operation_id)
    body = projection.result(task_id, section, turn_id, request_id, offset, limit, snapshot_sha256,
                             view=view, transcript_view=transcript_view, source_ref=source_ref, audit=audit)
    if operation_id is not None and body.get("operation_id") != operation_id:
        raise ToolError("binding_mismatch", "The current operation changed during the read.", operation_id=operation_id)
    if body.get("prompt_terminal") or section == "configuration" and view == "summary":
        with service.state.read() as db:
            row = select_operation(db, task_id, operation_id=body["operation_id"])
        if (row["terminal_kind"] and row["is_current"] and not row["active"] and not load_json(row["head"]).get("closed")
                and session_link(row).origin == "chancery_created"):
            body["close_hint"] = {"task_id": task_id, "closed": False,
                                  "note": "Task has finished; call close(task_id=...) once accepted."}
        if section == "answer" and row["provider"] == "codex" and body.get("final"):
            stage = load_json(row["progress"] or "{}").get("stage") or {}
            if isinstance(stage, dict) and (earlier := stage.get("native_answer", {}).get("earlier_final_answers")):
                body["earlier_final_answers"] = earlier
        if row["provider"] == "agy":
            basis = load_json(row["terminal_basis"] or "{}")
            if basis.get("reason") == "agy_usage_limit_reached":
                body["terminal_basis"] = basis
    return limit_details(body)


def artifact(service, audit, task_id, relative_path, offset=0, limit=12000, snapshot_sha256=None):
    projection = service.modeb_projection
    head = projection.status(task_id, audit=audit)
    page = read_artifact(head["workspace"], relative_path, offset, limit, head["provider"],
                         snapshot_sha256=snapshot_sha256)
    return {**{key: head[key] for key in ("provider", "task_id", "operation_id", "turn_id")}, **page}


def _summary_configuration(row):
    def setting(field):
        if value := row[f"effective_{field}"]:
            return value, "effective"
        if value := row[f"requested_{field}"]:
            return value, "requested"
        return None, "unknown"

    model, model_source = setting("model")
    effort, effort_source = setting("reasoning_effort")
    fields = {"model": model, "reasoning_effort": effort, "config_source": model_source}
    if model_source != effort_source:
        fields.update(config_source="mixed", model_source=model_source, reasoning_effort_source=effort_source)
    return fields

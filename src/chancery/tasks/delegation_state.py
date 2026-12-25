"""Mode B delegation snapshots. Native session identity stays in task.session_scope.

startup.settings.delegation is the launch snapshot. Each operation owns a copy
in facts.delegation. Only the current operation advances, including on hooks.
"""
from dataclasses import replace
from uuid import uuid4

from chancery.common import ToolError, fingerprint
from chancery.state.modeb_schema import dump_json, load_json
from .delegation_contract import (
    SESSION_ORIGINS, DelegationGrant, DelegationGrantError, SessionDelegationLink, attenuate_grant,
    render_followup_delta, render_initial_delegation_header,
)


def dispatch_key(key, options, context):
    # Preserve legacy replay keys for calls without explicit forwarding.
    if not options and not context.grant:
        return key
    parent = context.grant.delegation_id if context.grant else None
    return replace(key, fingerprint=fingerprint([key.fingerprint, parent, options]), legacy_fingerprint=None)


def new_delegation(context, same, limit, requested, workspace, resolved, options=None, *, provider=None):
    options = options or {}
    parent = context.grant
    if context.depth and parent is None:
        raise ToolError("nested_delegation_denied", "The parent grant cannot be verified.",
                        escalate_to=context.parent_task_id, read_only_tools_allowed=True)
    if parent:
        limit = min(limit, parent.max_depth)
    plan = context.child(same_family=same, max_depth=limit, requested=requested)
    # ACP approval modes and Codex 'native' do not specify a sandbox tier.
    # Use the delegation contract's workspace ceiling, never infer user caps.
    tier = resolved.get("permissions.sandbox", "native")
    if provider == "grok":
        tier = {"full-access": "danger-full-access", "read-only": "read-only"}.get(
            resolved.get("permissions.mode"), "workspace-write")
    if tier == "native":
        tier = "workspace-write"
    if parent is None:
        parent = DelegationGrant("lead", None, 0, limit, "user", workspace,
                                 permission_tier=tier, re_delegate="allow")
    try:
        grant = attenuate_grant(
            parent, child_delegation_id=uuid4().hex, deliver_to=parent.delegation_id,
            workspace=workspace, permission_tier=tier, same_family=same,
            re_delegate=plan["nested_delegation"], native_subagent=options.get("native_subagent"),
            forwarded_user_caps=frozenset(options.get("forwarded_user_caps", ())),
            forwarded_inheritable_caps=frozenset(options.get("forwarded_inheritable_caps", ())),
            lead_decisions=tuple(options.get("lead_decisions", ())),
        )
    except DelegationGrantError as exc:
        raise ToolError(exc.code, str(exc), delegation_id=parent.delegation_id, depth=parent.depth,
                        max_depth=limit, escalate_to=parent.escalate_to) from exc
    if context.grant is None:
        grant = replace(grant, parent_delegation_id=None)
    grant = replace(grant, max_depth=limit)
    return {**plan, "grant": grant.to_dict(), "origin": "chancery_created", "state": "active",
            "deliver_to": grant.deliver_to, "nested_delegation": grant.re_delegate,
            "inject_header": bool(context.depth or same or requested is not None or options)}


def saved_plan(row):
    plan = load_json(row["facts"] or "{}").get("delegation")
    if plan is None and "startup" in row.keys():
        # Migrated root-v0.2.6 tasks retain the original flat startup JSON.
        plan = load_json(row["startup"]).get("delegation")
    return plan or {}


def continued_delegation(row, context, same, limit):
    previous = saved_plan(row) or {"nested_delegation": "deny"}
    grant = previous.get("grant")
    if grant:
        limit = min(limit, grant["max_depth"])
    plan = context.child(same_family=same, max_depth=limit, previous=previous)
    if not grant:
        return {**previous, **plan}
    if context.depth and (not context.grant or context.grant.delegation_id != grant["parent_delegation_id"]):
        raise ToolError("delegation_context_changed", "Only the original caller can continue this delegation.")
    # A followup is a new operation, not another delegation hop.
    narrowed = replace(DelegationGrant.from_dict(grant), re_delegate=plan["nested_delegation"],
                       max_depth=max(grant["depth"], limit))
    return {**previous, **plan, "grant": narrowed.to_dict(), "parent_task_id": previous.get("parent_task_id")}


class _HistoricalLink(SessionDelegationLink):
    """Read-only legacy classification, outside the writable V2 state machine."""

    def __post_init__(self):
        if self.state != "historical" or self.origin not in SESSION_ORIGINS:
            super().__post_init__()


def _persisted_close_link(base_type, saved_effect):
    class _PersistedCloseLink(base_type):
        def close_effect(self) -> dict:
            effect = dict(saved_effect)
            if self.origin != "chancery_created" or self.state == "taken_over":
                effect["archive_native_session"] = False
            return effect

    return _PersistedCloseLink


def session_link(row, *, plan=None):
    if plan is None:
        plan = saved_plan(row)
    grant = plan.get("grant", {})
    startup = load_json(row["startup"])
    settings = startup.get("settings", startup)
    session = load_json(row["session_scope"])[2] if row["session_scope"] else None
    state = plan.get("state", "active")
    link_type = SessionDelegationLink
    if load_json(row["head"]).get("closed") and state != "taken_over":
        state = "closed"
    elif not grant and "state" not in plan and not row["active"]:
        state = "historical"
        link_type = _HistoricalLink
    # Grok never had pre-upgrade sessions. Require positive creation evidence
    # and do not let a later plan override a user-owned startup record.
    default_origin = "chancery_created"
    if "provider" in row.keys() and row["provider"] == "grok":
        default_origin = plan.get("origin", "user_attached")
    origin = settings.get("origin", settings.get("delegation", {}).get("origin", default_origin))
    if origin == "chancery_created" or plan.get("origin") == "user_owned":
        origin = plan.get("origin", origin)
    if isinstance(saved_effect := plan.get("close_effect"), dict):
        link_type = _persisted_close_link(link_type, saved_effect)
    return link_type(session, origin, grant.get("delegation_id", row["task_id"]),
                     plan.get("deliver_to", grant.get("deliver_to", plan.get("parent_task_id") or "lead")), state)


def _task_state(row):
    terminal = row["terminal_kind"]
    if row["active"]:
        if terminal == "completed":
            return "answer_pending"
        if row["needs_interaction"]:
            return "needs_interaction"
        return row["phase"] or "starting"
    if terminal in ("canceled", "interrupted"):
        return "cancelled"
    return terminal or {"succeeded": "completed", "failed": "failed"}.get(row["business"], "unknown")


_CURRENT_OP_JOIN = (
    "JOIN operation o ON o.task=t.id AND (CASE WHEN o.is_current=1 THEN 0 ELSE o.id END)=0 AND o.is_current=1"
)


def _materialize_delegation_rows(rows, timestamp_fn):
    sessions, delegations = [], []
    for row in rows:
        plan = saved_plan(row)
        link = session_link(row, plan=plan)
        session = dict(session_id=link.session_id, provider=row["provider"], origin=link.origin)
        if link.session_id:
            sessions.append(session)
        grant = plan.get("grant", {})
        settings = load_json(row["selection"]).get("settings", {}).get("resolved", {})
        delegations.append({
            **session, "delegation_id": link.delegation_id,
            "task_id": row["task_id"], "in_flight": bool(row["active"]),
            "task_state": _task_state(row), "business_outcome": row["business"],
            "workspace": row["workspace"], "accepted_at": timestamp_fn(row["accepted_us"]),
            "parent_delegation_id": grant.get("parent_delegation_id", plan.get("parent_task_id")),
            "depth": grant.get("depth", plan.get("delegation_depth", 1)),
            "deliver_to": link.deliver_to, "state": link.state, "grant_summary": grant,
            "model": settings.get("model"), "effort": settings.get("reasoning_effort"),
        })
    return sessions, delegations


def _classify_lightweight_row(row):
    """Exact lightweight equivalent of `session_link` + lifecycle buckets without decoding 5 JSON blobs."""
    active = bool(row[2])
    has_facts_del = bool(row[5])
    if has_facts_del:
        plan_state = row[6]
        plan_origin = row[7]
        has_grant = bool(row[8])
    else:
        plan_state = row[9]
        plan_origin = row[10]
        has_grant = bool(row[11])
    state = plan_state if plan_state is not None else "active"
    if row[4] and state != "taken_over":
        state = "closed"
    elif not has_grant and plan_state is None and not active:
        state = "historical"
    provider = row[1]
    default_origin = (plan_origin if plan_origin is not None else "user_attached") if provider == "grok" else "chancery_created"
    has_settings = bool(row[12])
    if has_settings:
        startup_origin = row[13] if row[13] is not None else (row[14] if row[14] is not None else default_origin)
    else:
        startup_origin = row[15] if row[15] is not None else (row[10] if row[10] is not None else default_origin)
    if startup_origin == "chancery_created" or plan_origin == "user_owned":
        origin = plan_origin if plan_origin is not None else startup_origin
    else:
        origin = startup_origin
    if active:
        lifecycle = "running"
    elif state == "active":
        if origin == "chancery_created" and isinstance(row[16], str) and row[16].strip():
            lifecycle = "awaiting_close"
        elif origin in ("user_owned", "user_attached"):
            lifecycle = "host_managed"
        else:
            lifecycle = "unknown"
    elif state == "historical":
        lifecycle = "historical"
    elif state == "taken_over":
        lifecycle = "taken_over"
    elif state == "closed":
        lifecycle = "closed"
    elif state == "user_intervened":
        lifecycle = "intervened"
    elif state == "halted":
        lifecycle = "halted"
    else:
        lifecycle = "unknown"
    return state, lifecycle, bool(row[3])


def project_sessions_and_delegations(db, *, limit: int | None = None, include_summary: bool = False):
    """Project a single caller-owned read snapshot, including pre-upgrade rows."""
    from chancery.state.modeb_projection import _timestamp

    full_select = f"""
        SELECT t.task_id,t.provider,t.session_scope,t.startup,t.head,t.workspace,o.facts,o.selection,
               o.active,o.business,o.accepted_us,b.terminal_kind,json_extract(b.progress,'$.phase') AS phase,
               o.active AND EXISTS(SELECT 1 FROM interaction i WHERE i.op=o.id AND i.part='request'
                                   AND i.state IN ('pending','open','needs_interaction')) AS needs_interaction
        FROM task t {_CURRENT_OP_JOIN}
        LEFT JOIN turn b ON b.op=o.id
    """
    if limit is None and not include_summary:
        rows = db.execute(full_select + " ORDER BY t.id")
        sessions, delegations = _materialize_delegation_rows(rows, _timestamp)
        return {"sessions": sessions, "delegations": delegations}

    counts = {
        "running": 0, "awaiting_close": 0, "host_managed": 0, "historical": 0,
        "taken_over": 0, "closed": 0, "intervened": 0, "halted": 0, "unknown": 0,
        "attention": 0, "open": 0, "total": 0,
    }
    sessions_count = 0
    all_ids: list[int] = []
    priority_ids: set[int] = set()
    awaiting_ids: list[int] = []
    taken_over_ids: list[int] = []
    for row in db.execute(f"""
        SELECT t.id, t.provider, o.active,
               coalesce(json_extract(t.session_scope,'$[2]'), '') != '',
               coalesce(json_extract(t.head,'$.closed'), 0),
               json_type(o.facts,'$.delegation') = 'object',
               json_extract(o.facts,'$.delegation.state'),
               json_extract(o.facts,'$.delegation.origin'),
               json_type(o.facts,'$.delegation.grant') = 'object'
                   AND (SELECT count(*) FROM json_each(o.facts,'$.delegation.grant')) > 0,
               json_extract(t.startup,'$.delegation.state'),
               json_extract(t.startup,'$.delegation.origin'),
               json_type(t.startup,'$.delegation.grant') = 'object'
                   AND (SELECT count(*) FROM json_each(t.startup,'$.delegation.grant')) > 0,
               json_type(t.startup,'$.settings') = 'object',
               json_extract(t.startup,'$.settings.origin'),
               json_extract(t.startup,'$.settings.delegation.origin'),
               json_extract(t.startup,'$.origin'),
               t.task_id
        FROM task t {_CURRENT_OP_JOIN}
        ORDER BY t.id
    """):
        tid = row[0]
        state, lifecycle, has_session = _classify_lightweight_row(row)
        counts[lifecycle] += 1
        counts["total"] += 1
        if state == "active":
            counts["open"] += 1
        if state in ("user_intervened", "taken_over", "halted"):
            counts["attention"] += 1
        if has_session:
            sessions_count += 1
        all_ids.append(tid)
        if limit is not None:
            if lifecycle in ("running", "intervened", "halted"):
                priority_ids.add(tid)
            elif lifecycle == "awaiting_close":
                awaiting_ids.append(tid)
            elif lifecycle == "taken_over":
                taken_over_ids.append(tid)

    total = counts["total"]
    if limit is None or total <= limit:
        rows = db.execute(full_select + " ORDER BY t.id")
        sessions, delegations = _materialize_delegation_rows(rows, _timestamp)
    else:
        cap = max(0, int(limit))
        selected_ids = set(priority_ids)
        if cap > 0:
            selected_ids.update(all_ids[-cap:])
            selected_ids.update(awaiting_ids[-cap:])
            selected_ids.update(taken_over_ids[-cap:])
        ordered_ids = sorted(selected_ids)
        fetched = []
        for idx in range(0, len(ordered_ids), 500):
            chunk = ordered_ids[idx:idx + 500]
            placeholders = ",".join("?" * len(chunk))
            fetched.extend(db.execute(f"{full_select} WHERE t.id IN ({placeholders}) ORDER BY t.id", chunk))
        sessions, delegations = _materialize_delegation_rows(fetched, _timestamp)

    return {
        "sessions": sessions,
        "delegations": delegations,
        "sessions_count": sessions_count,
        "delegations_total": total,
        "delegations_truncated": len(delegations) < total,
        "delegation_counts": counts,
    }


def _save(tx, row, plan):
    facts = load_json(row["facts"])
    facts["delegation"] = plan
    tx._db.execute("UPDATE operation SET facts=? WHERE operation_id=? AND is_current=1",
                   (dump_json(facts), row["operation_id"]))
    tx._touch(row["task_key"], row["task_id"])


def record_user_interaction(tx, thread, turn_id, *, explicit_takeover=False):
    from chancery.state.modeb_projection import ref_for, select_operation

    match = tx._db.execute("""
        SELECT task_id FROM task WHERE provider='codex' AND json_extract(session_scope,'$[2]')=?
    """, (thread,)).fetchone()
    if not match:
        return
    row = select_operation(tx._db, match[0])
    if tx._db.execute("""
        SELECT 1 FROM turn b JOIN operation o ON o.id=b.op
        WHERE o.task=? AND json_extract(b.native_turn,'$')=?
    """, (row["task_key"], turn_id)).fetchone():
        return
    link = session_link(row)
    plan = saved_plan(row)
    if link.state in ("closed", "taken_over") or (not explicit_takeover and
            (plan.get("interaction_turn") == turn_id or link.state == "halted")):
        return
    link = link.on_user_interaction(explicit_takeover=explicit_takeover)
    plan.update(origin=link.origin, state=link.state, deliver_to=link.deliver_to, interaction_turn=turn_id)
    if explicit_takeover:
        if grant := plan.get("grant"):
            grant.update(deliver_to="user", re_delegate="deny")
        plan.update(nested_delegation="deny", close_effect=link.close_effect())
        tx.close_local(ref_for(row))
    _save(tx, row, plan)


def require_attached(row):
    plan = saved_plan(row)
    if (plan.get("state") in ("taken_over", "halted")
            or plan.get("state") == "closed" and plan.get("origin") != "chancery_created"):
        raise ToolError("delegation_inactive", "The original delegation no longer controls this session.",
                        task_id=row["task_id"], state=plan["state"], escalate_to=plan.get("deliver_to"))


def record_close(tx, row, *, local_only=False):
    plan = saved_plan(row)
    link = session_link(row)
    previous = plan.get("close_effect")
    effect = dict(previous) if previous else link.close_effect()
    if link.origin != "chancery_created" or link.state == "taken_over" or (local_only and not previous):
        effect["archive_native_session"] = False
    if effect != previous:
        plan.update(origin=link.origin, state="taken_over" if link.state == "taken_over" else "closed",
                    deliver_to=link.deliver_to, close_effect=effect)
        _save(tx, row, plan)
    return effect


def render_message(text, plan, *, initial=False, recovered=False):
    if not plan.get("grant"):
        return text
    current = DelegationGrant.from_dict(plan["grant"])
    if initial:
        # Ordinary top-level dispatch keeps its exact historical wire bytes.
        if plan.get("inject_header", True):
            return render_initial_delegation_header(current) + "\n\n" + text
        return text
    previous = DelegationGrant.from_dict(plan.get("sent_grant", plan["grant"]))
    delta = render_followup_delta(previous, current, recovered=recovered and plan.get("inject_header", True),
                                  user_intervened=plan.get("interaction_turn") != plan.get("sent_interaction"))
    return text + "\n\n" + delta if delta else text


def acknowledge_message(tx, ref, sent):
    """Consume a delta only after write evidence, never swallow a racing hook."""
    from chancery.state.modeb_projection import select_operation

    if not sent.get("grant"):
        return
    row = select_operation(tx._db, ref.task_id, operation_id=ref.operation_id)
    plan = saved_plan(row)
    if row["is_current"] and (plan.get("sent_grant") != sent["grant"]
                              or plan.get("sent_interaction") != sent.get("interaction_turn")):
        plan.update(sent_grant=sent["grant"], sent_interaction=sent.get("interaction_turn"))
        _save(tx, row, plan)


def worker_grant(service, context):
    """Resolve the connection's write authority, including pre-grant denials."""
    if not context or not context.depth:
        return None
    grant = context.grant
    if not grant:
        # Old or partially filtered markers have no verifiable scope on Mode B.
        limit = max(context.depth, service._load_policy()[0].same_family.max_depth)
        return DelegationGrant(context.parent_task_id or "unknown", None, context.depth, limit,
                               "lead", ".", permission_tier="read-only")
    if context.nested_delegation == "deny" or grant.depth >= grant.max_depth:
        return replace(grant, re_delegate="deny")
    # A still-running native process can outlive takeover or local close.
    with service.state.read() as db:
        live = _authority(db, service, context.parent_task_id)
    if live is not None and (live.get("state") in ("closed", "taken_over", "halted")
                             or live.get("grant") != grant.to_dict()):
        return replace(grant, re_delegate="deny")
    return grant


def _authority(db, service, task_id):
    row = db.execute("""
        SELECT t.head,t.startup,o.facts FROM task t JOIN operation o ON o.task=t.id AND o.is_current=1
        WHERE t.task_id=?
    """, (task_id,)).fetchone()
    if row:
        plan = saved_plan(row)
        return {**plan, "state": "closed"} if load_json(row["head"]).get("closed") else plan


def require_direct_child(service, grant, task_id):
    with service.state.read() as db:
        target = _authority(db, service, task_id)
    if target is not None and target.get("grant", {}).get("parent_delegation_id") != grant.delegation_id:
        raise ToolError("delegation_scope_denied", "Only the direct caller may control this delegation.",
                        task_id=task_id, delegation_id=grant.delegation_id, escalate_to=grant.escalate_to)

"""Public policy and capacity projections with no raw task or native payloads."""

from dataclasses import asdict
from decimal import Decimal
import json
import re
from unicodedata import normalize
from urllib.parse import unquote_plus

from chancery.common import ToolError, dumps
from chancery.hosts import CODEX_CEILING_BYTES
from .config import PERMISSION_MODES
from .selection import RouteBinding, allowed_permissions, permission_default


UNKNOWN = "unknown"
DIMENSIONS = ("file_writes", "network", "approval_callbacks", "per_request_elevation")
_CREDENTIAL = re.compile(
    r"(?:\b|(?<=_))(?:(?i:bearer\s+|(?:api[-_ ]?key|token|secret|password|authorization)(?:\\?[\"'])?\s*[:=])|"
    r"(?:sk-|gh[pousr]_|github_pat_|xox[bpars]-|AIza|AKIA|ASIA)[A-Za-z0-9_-]{4,}|"
    r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*)|"
    r"(?i:-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----)|"
    r"://[^/?#\s@:]*:[^/?#\s@]+@",
)
CAPACITY_MESSAGE = "The state root has no free admission slots."


def _evidence(description, source):
    return {"description": description, "source": source}


def _codex_dimensions(permission):
    sandbox, approval = permission.split("/", 1)
    scopes = {
        "read-only": ("The sample denied writes inside and outside the workspace.",
                      "The sampled request failed without network access."),
        "workspace-write": ("The sample allowed workspace writes and denied sibling writes.",
                            "Depends on the active Codex configuration and native readback."),
        "workspace-write+network": ("The sample allowed workspace writes and denied sibling writes.",
                                    "The sampled request succeeded with networkAccess enabled."),
        "danger-full-access": ("The sample allowed writes inside and outside the workspace.",
                               "The sampled network request succeeded."),
    }
    approvals = {
        "untrusted": ("Untrusted commands may request approval. Callback visibility depends on the reviewer.", UNKNOWN),
        "on-request": ("A command callback was observed with the user as reviewer.",
                       "One native accept decision allowed the selected command to write outside the workspace."),
        "never": ("Ordinary command approval is disabled by the native policy.",
                  "Manual elevation via ordinary command approval is unavailable."),
    }
    write, network = scopes.get(sandbox, (UNKNOWN, UNKNOWN))
    callback, elevation = approvals.get(approval, (UNKNOWN, UNKNOWN))
    return {
        **{key: _evidence(value, "codex-0.172.0" if value != UNKNOWN else None)
           for key, value in zip(DIMENSIONS, (write, network, callback, elevation))},
    }


def permission_dimensions(provider, permission):
    if provider == "codex":
        return _codex_dimensions(permission)
    if provider == "agy":
        samples = {
            "native": ("In default mode, the approved workspace edit succeeded and the denied outside edit did not.",
                       UNKNOWN,
                       "Sampled edits both inside and outside the workspace requested approval.",
                       "The edit callback offered one-time allow and deny."),
            "auto-approve": ("In accept-edits mode, the workspace edit succeeded automatically. "
                             "The outside edit was blocked after approval was denied.",
                             UNKNOWN,
                             "The workspace edit ran without a callback. The outside edit requested approval.",
                             "The outside edit callback offered one-time allow and deny."),
            "skip": ("With --dangerously-skip-permissions, sampled edits succeeded inside and outside the workspace.",
                     UNKNOWN,
                     "Neither sampled edit requested approval.",
                     "Both sampled edits ran without an elevation request."),
        }
        return {key: _evidence(value, "agy_native_acp_permission_probe" if value != UNKNOWN else None)
                for key, value in zip(DIMENSIONS, samples[permission])}
    return {key: _evidence(UNKNOWN, None) for key in DIMENSIONS}


def _contains_credential(text):
    normalized = normalize("NFKC", text)
    # Copied URLs can contain both an encoded parameter and an encoded URL.
    for _ in range(2):
        if _CREDENTIAL.search(normalized):
            return True
        decoded = normalize("NFKC", unquote_plus(normalized))
        if decoded == normalized:
            return False
        normalized = decoded
    return _CREDENTIAL.search(normalized) is not None


def quote_excerpt(text, limit, *, quoted=True):
    if text is None:
        return None
    if _contains_credential(text):
        excerpt = "[redacted]"
    else:
        excerpt = text[:limit] + ("…" if len(text) > limit else "")
    if quoted:
        excerpt = json.dumps(excerpt, ensure_ascii=False)
    return "".join(
        f"\\u{ord(char):04x}" if char in "<>&`" or not char.isprintable() else char
        for char in excerpt
    )


def _rule_fields(rule):
    return {key: value for key, value in asdict(rule).items() if value is not None}


def posture_fields(posture):
    return _note_fields({"tier": posture.tier}, posture.note)


def budget_fields(budget):
    fields = {
        key: format(value, "f") if key.startswith(("max_cost_usd_", "max_cost_cny_")) else value
        for key, value in asdict(budget).items() if key != "note" and value is not None
    }
    if budget.cost_basis == "base":
        fields.pop("cost_basis")
    return _note_fields(fields, budget.note)


def api_channels_fields(channels):
    profiles = {}
    for tag, prof in channels.profiles.items():
        row = {
            "kind": prof.kind,
            "pricing_mode": prof.pricing_mode,
        }
        if prof.display_name is not None:
            row["display_name"] = quote_excerpt(prof.display_name, 64, quoted=False).replace('"', "\\u0022")
        if prof.multiplier is not None:
            row["multiplier"] = format(prof.multiplier, "f")
        if prof.models:
            row["models"] = {model: {"multiplier": format(val, "f")} for model, val in prof.models.items()}
        if prof.bindings:
            row["bindings"] = [
                {"source": b.source, "fingerprint": b.fingerprint,
                 **({"route_id": b.route_id} if b.route_id is not None else {})}
                for b in prof.bindings
            ]
        profiles[tag] = row
    return {
        **({"default_tag": channels.default_tag} if channels.default_tag is not None else {}),
        "profiles": profiles,
    }


def _note_fields(fields, note):
    if note is not None:
        fields["note"] = quote_excerpt(note, 160, quoted=False).replace('"', "\\u0022")
    return fields


def concurrency_fields(policy, providers):
    config = policy.concurrency
    return {"mode": "execution", "global_max_active": policy.max_active, "max_open": config.max_open,
            "providers": {name: asdict(pool) for name, pool in config.providers.items() if name in providers}}


def same_family_fields(policy):
    rule = policy.same_family
    return {"allow": list(rule.allow), "max_depth": rule.max_depth,
            "require_distinct_model_origin": rule.require_distinct_model_origin}


def _capability_summary(catalog):
    tiers = []
    for tier in catalog.tiers.values():
        qualified = [spec.model + (f" [{spec.effort}]" if spec.effort else "") for spec in tier.qualified]
        tiers.append(_note_fields({"id": tier.id, "qualified": qualified}, tier.note))
    bans = [{**ban.to_compact_dict(), "reason": quote_excerpt(ban.reason, 160, quoted=False)}
            for ban in catalog.hard_bans]
    return {"tiers": tiers, "hard_bans_count": len(bans), "hard_bans": bans, "caveats_count": len(catalog.caveats)}


def subscription_fields(entry):
    def public(value):
        if isinstance(value, Decimal):
            return format(value, "f")
        if isinstance(value, tuple):
            return list(value)
        if isinstance(value, dict):
            return {k: public(v) for k, v in value.items() if v not in (None, (), {})}
        return value

    return public(asdict(entry))


def policy_report(snapshot, *, binding=None, provider=None, view="full"):
    policy = snapshot.document
    summary = view == "summary"
    if summary and binding is None:
        binding = RouteBinding()
    names = (provider,) if provider else policy.permissions
    overrides = getattr(snapshot, "overrides", ())
    providers = {}
    for name in names:
        rule = policy.permissions[name]
        entry = {} if summary else {
            "default": rule.default,
            "allowed": list(rule.allowed),
            "source": rule.source,
            "options": {value: permission_dimensions(name, value) for value in PERMISSION_MODES[name]},
        }
        if binding is not None:
            try:
                allowed, fallback = allowed_permissions(policy, name, binding)
            except ToolError as exc:
                entry["effective"] = {"reason": exc.details["reason"]}
            else:
                effective = permission_default(rule, allowed, fallback)
                entry["effective"] = {
                    "default": effective,
                    "allowed": list(allowed),
                    "source": rule.source if effective == rule.default else "route_default" if effective else UNKNOWN,
                }
        providers[name] = entry
    if summary:
        arguments = {"section": "policy", "view": "full", **({"provider": provider} if provider else {})}
        detail = {"detail_read": {"tool": "info", "arguments": arguments}}
        if policy.capabilities:
            detail["capabilities"] = _capability_summary(policy.capabilities)
    else:
        detail = {
            "routes": {key: {name: asdict(rule) for name, rule in rules.items() if name in names}
                       for key, rules in policy.routes.items()},
            "capabilities": policy.capabilities.report(),
        }
    return {
        "revision": snapshot.revision, "changed_at": snapshot.changed_at, "source": snapshot.source,
        **({"active_overrides": [rule for rule in overrides if rule["provider"] == "*" or rule["provider"] in names]}
           if overrides else {}),
        "permissions": providers, **detail,
        **({"codex": {"session_hygiene": {"mode": policy.codex_session_hygiene}}} if "codex" in names else {}),
        "defaults": {name: asdict(value) for name, value in policy.defaults.items() if name in names},
        "delegation": {
            "allow": None if policy.allow is None else [_rule_fields(rule) for rule in policy.allow],
            "deny": [_rule_fields(rule) for rule in policy.deny],
            **({} if summary else {"roles": [
                {"scenario": quote_excerpt(role.scenario, 80, quoted=False),
                 "note": quote_excerpt(role.note, 240, quoted=False),
                 "prefer": [_rule_fields(rule) for rule in role.prefer]} for role in policy.roles
            ]}),
            "max_active": policy.max_active,
            "same_family": same_family_fields(policy),
            **({"concurrency": concurrency_fields(policy, names)} if policy.concurrency is not None else {}),
            "posture": {name: posture_fields(value) for name, value in policy.posture.items() if name in names},
            "pricing": {
                **policy.pricing.public(names),
                **({"shadowed_by_api_channels": sorted(p for p in policy.api_channels if p in names and p in policy.pricing.providers)}
                   if any(p in names and p in policy.pricing.providers for p in policy.api_channels) else {}),
            },
            "subscriptions": {key: subscription_fields(item) for key, item in policy.subscriptions.items()
                              if item.provider in names},
            **({"api_channels": {name: api_channels_fields(item) for name, item in policy.api_channels.items()
                                 if name in names}} if any(name in names for name in policy.api_channels) else {}),
            "budget": {name: budget_fields(value) for name, value in policy.budget.items() if name in names},
        },
        "notifications": {"progress_interval_seconds": policy.progress_interval_seconds,
                          "quota_alert": {**asdict(policy.quota_alert), "windows": list(policy.quota_alert.windows)}},
        **({"diagnostics": list(policy.diagnostics)} if policy.diagnostics else {}),
    }


def capacity_counts(capacity):
    return {key: getattr(capacity, key) for key in ("limit", "active", "uncertain", "available")}


def _text_size(value):
    # An MCP text result serializes the body a second time in the JSON-RPC frame.
    return len(dumps(dumps(value)).encode("utf-8")) - 2


def capacity_details(capacity, *, max_bytes=CODEX_CEILING_BYTES):
    # Bound the preview work here. MCP applies its own final wire budget after
    # adding the admission metadata and substituting the caller's request ID.
    rows, refs = [], []
    read = {"tool": "wait", "arguments": {"tasks": refs, "seconds": 0}}
    result = {
        "scope": "state_root", **capacity_counts(capacity),
        **(capacity.details or {}),
        "occupants": rows, "read": read, "occupants_truncated": True,
    }
    body = ToolError("capacity_reached", CAPACITY_MESSAGE, **result).body()
    envelope = {"jsonrpc": "2.0", "id": 0, "result": {
        "content": [{"type": "text", "text": dumps(body)}], "isError": True,
    }}
    size = len(dumps(envelope).encode()) + 1
    for owner in capacity.owners:
        ref = owner.operation
        row = {
            "task_id": ref.task_id, "provider": ref.provider, "caller_family": owner.caller_family,
            "started_at": owner.started_at, "send_unknown": owner.send_unknown,
            "label": quote_excerpt(owner.label, 40),
        }
        if owner.reason is not None:
            row["reason"] = owner.reason
        operation = {"task_id": ref.task_id, "operation_id": ref.operation_id}
        size += _text_size(row) + _text_size(operation) + (2 if rows else 0)
        if size > max_bytes:
            break
        rows.append(row)
        refs.append(operation)
    result["occupants_truncated"] = len(rows) < len(capacity.owners)
    if not refs:
        result["read"] = capacity_tasks_read(result, truncated=result["occupants_truncated"])
    return result


def capacity_tasks_read(details, *, truncated=False):
    active = truncated or "limit_scope" in details
    arguments = {"state_filter": "active"} if active else {}
    if details.get("limit_scope") == "provider_execution":
        arguments["provider"] = details["provider"]
    return {"tool": "tasks", "arguments": arguments}


def capacity_error(capacity):
    return ToolError("capacity_reached", CAPACITY_MESSAGE, **capacity_details(capacity))

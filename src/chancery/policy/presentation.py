"""Public policy and capacity projections with no raw task or native payloads."""

from dataclasses import asdict
import json
import re

from chancery.common import ToolError, dumps
from chancery.hosts import CODEX_CEILING_BYTES
from .config import PERMISSION_MODES
from .selection import allowed_permissions


UNKNOWN = "unknown"
DIMENSIONS = ("file_writes", "network", "approval_callbacks", "per_request_elevation")
_SECRET_LABEL = re.compile(
    r"\b(?:bearer\s+|(?:api[-_ ]?key|token|secret|password|authorization)\s*[:=])", re.IGNORECASE,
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
            "native": ("Workspace edits succeeded after approval. Outside writes are unknown.", UNKNOWN,
                       "Workspace edits and redirected commands requested approval.",
                       "The callback offered allow once and deny once. Network elevation is unknown."),
            "auto-approve": ("There is no workspace boundary for native edits: edits inside and outside succeeded "
                             "directly, without callbacks.",
                             "The sampled HEAD request failed in the sandbox and succeeded after one bypass approval.",
                             "The sampled edits generated no callback. Redirected commands and the sampled network "
                             "bypass did generate callbacks.",
                             "The sampled BypassSandbox request succeeded with allow_once."),
            "skip": ("Samples wrote inside and outside the workspace without approval.",
                     "The sampled network request succeeded without approval.",
                     "The sampled operations generated no callbacks.",
                     "The sampled operations ran without elevation callbacks."),
        }
        return {key: _evidence(value, "agy-1.5.18" if value != UNKNOWN else None)
                for key, value in zip(DIMENSIONS, samples[permission])}
    return {key: _evidence(UNKNOWN, None) for key in DIMENSIONS}


def quote_excerpt(text, limit):
    if text is None:
        return None
    if _SECRET_LABEL.search(text):
        return '"[redacted]"'
    excerpt = text[:limit] + ("…" if len(text) > limit else "")
    quoted = json.dumps(excerpt, ensure_ascii=False)
    return "".join(
        f"\\u{ord(char):04x}" if char in "<>&`" or not char.isprintable() else char
        for char in quoted
    )


def _rule_fields(rule):
    return {key: value for key, value in asdict(rule).items() if value is not None}


def policy_report(snapshot, *, binding=None, provider=None):
    policy = snapshot.document
    names = (provider,) if provider else policy.permissions
    providers = {}
    for name in names:
        rule = policy.permissions[name]
        view = {
            "default": rule.default,
            "allowed": list(rule.allowed),
            "source": rule.source,
            "options": {value: permission_dimensions(name, value) for value in PERMISSION_MODES[name]},
        }
        if binding is not None:
            try:
                allowed, fallback = allowed_permissions(policy, name, binding)
            except ToolError as exc:
                view["effective"] = {"reason": exc.details["reason"]}
            else:
                effective = rule.default if rule.default in allowed else fallback
                view["effective"] = {
                    "default": effective if effective in allowed else None,
                    "allowed": list(allowed),
                    "source": rule.source if effective == rule.default and effective in allowed
                    else "route_default" if effective in allowed else UNKNOWN,
                }
        providers[name] = view
    return {
        "revision": snapshot.revision, "changed_at": snapshot.changed_at, "source": snapshot.source,
        "permissions": providers,
        "routes": {key: {name: asdict(rule) for name, rule in rules.items() if name in names}
                   for key, rules in policy.routes.items()},
        "defaults": {name: asdict(value) for name, value in policy.defaults.items() if name in names},
        "delegation": {
            "allow": None if policy.allow is None else [_rule_fields(rule) for rule in policy.allow],
            "deny": [_rule_fields(rule) for rule in policy.deny],
            "roles": [{"scenario": quote_excerpt(role.scenario, 80), "note": quote_excerpt(role.note, 240),
                       "prefer": [_rule_fields(rule) for rule in role.prefer]} for role in policy.roles],
            "max_active": policy.max_active,
        },
        "notifications": {"progress_interval_seconds": policy.progress_interval_seconds},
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
        result["read"] = {"tool": "tasks", "arguments": {}}
    return result


def capacity_error(capacity):
    return ToolError("capacity_reached", CAPACITY_MESSAGE, **capacity_details(capacity))

"""Convert approved task permission choices to and from Codex settings."""

import json

from chancery.common import ToolError


SANDBOX_TYPES = {
    "read-only": "readOnly",
    "workspace-write": "workspaceWrite",
    "danger-full-access": "dangerFullAccess",
}
SANDBOX_BY_TYPE = {wire: name for name, wire in SANDBOX_TYPES.items()}
APPROVAL_POLICIES = ("untrusted", "on-request", "never")
PERMISSION_PAIRS = tuple(
    f"{sandbox}/{approval}"
    for sandbox in ("native", *SANDBOX_TYPES)
    for approval in ("native", *APPROVAL_POLICIES)
)


def check_allowed(settings, selected, *, task_id=None):
    allowed = sorted({"native/native", *(settings.get("codex_allow_permission") or ())})
    pair = f"{selected.get('sandbox', 'native')}/{selected.get('approval_policy', 'native')}"
    if pair not in allowed:
        raise ToolError(
            "permission_not_allowed", "The Codex permission combination is not allowed by this service",
            permission=pair, allowed_permissions=allowed,
            **({"task_id": task_id} if task_id is not None else {}),
        )


def check_task_permissions(settings, task):
    task_id = task["task_id"]
    if diagnostic := json.loads(task["head_json"]).get("permission_mismatch"):
        raise ToolError("permission_mismatch", "Codex reported a different effective permission for this task",
                        task_id=task_id, permission_diagnostic=diagnostic)
    check_allowed(settings, json.loads(task["startup_json"]).get("permissions", {}), task_id=task_id)


def public_task_permissions(startup, head, outcome):
    if "permissions" not in startup:
        return {}
    result = {"permissions": head.get("configuration", {}).get("permissions", {
        "requested": startup["permissions"], "effective": {"sandbox": "unknown", "approval_policy": "unknown"},
    })}
    diagnostic = head.get("permission_mismatch") or outcome.get("diagnostic")
    if diagnostic and diagnostic.get("code") in {"permission_mismatch", "permission_not_applied"}:
        result["permission_diagnostic"] = diagnostic
    return result


def native_params(selected, *, turn=False):
    params = {}
    if sandbox := selected.get("sandbox"):
        if turn:
            params["sandboxPolicy"] = {"type": SANDBOX_TYPES[sandbox]}
        else:
            params["sandbox"] = sandbox
    if approval := selected.get("approval_policy"):
        params["approvalPolicy"] = approval
    return params


def observed_permissions(settings):
    sandbox = settings.get("sandbox")
    if isinstance(sandbox, dict):
        kind = sandbox.get("type")
        sandbox = SANDBOX_BY_TYPE.get(kind) if isinstance(kind, str) else None
    approval = settings.get("approvalPolicy")
    return {
        "sandbox": sandbox if isinstance(sandbox, str) and sandbox in SANDBOX_TYPES else "unknown",
        "approval_policy": approval if approval in APPROVAL_POLICIES else "unknown",
    }

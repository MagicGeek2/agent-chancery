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
NETWORK_PERMISSION = "workspace-write+network/never"
POLICY_PERMISSION_PAIRS = (*PERMISSION_PAIRS, NETWORK_PERMISSION)


def legacy_allowed_pairs(values=()):
    """Recover the effective v0.2.5 set from all occurrences of the legacy flag."""
    allowed = {"native/native"}
    for index, pair in enumerate(values):
        if pair not in PERMISSION_PAIRS:
            raise ValueError(f"Invalid --codex-allow-permission value at index {index}")
        allowed.add(pair)
    return sorted(allowed)


def permission_refusal(provider, permission, allowed, default, *, saved=False, reason="permission_not_allowed",
                       message="The permission combination is outside the current approved range.", **details):
    if not allowed:
        next_step = ("Review approval with `chancery policy show --state-dir <STATE_ROOT>`. "
                     "To change it, use `chancery policy edit --state-dir <STATE_ROOT>`.")
    elif saved:
        next_step = "Start a new task with an allowed permission, or ask the operator to approve the original permission."
    else:
        choose = ("Split an allowed_permissions entry at '/' into permissions.sandbox and permissions.approval_policy."
                  if provider == "codex" else "Set permissions.mode to an entry from allowed_permissions.")
        next_step = ("Omit permissions to use default_permission. " if default is not None else "") + choose
    return ToolError("permission_not_allowed", message, provider=provider, permission=permission,
                     allowed_permissions=list(allowed), default_permission=default, reason=reason,
                     next_step=next_step, **details)


def check_allowed(settings, selected, *, task_id=None):
    allowed = legacy_allowed_pairs(settings.get("codex_allow_permission") or ())
    pair = f"{selected.get('sandbox', 'native')}/{selected.get('approval_policy', 'native')}"
    if pair not in allowed:
        raise permission_refusal(
            "codex", pair, allowed, "native/native", saved=task_id is not None,
            message="The Codex permission combination is not allowed by this service.",
            **({"task_id": task_id} if task_id is not None else {}),
        )


def check_permission_mismatch(task):
    task_id = task["task_id"]
    if diagnostic := json.loads(task["head_json"]).get("permission_mismatch"):
        raise ToolError("permission_mismatch", "Codex reported a different effective permission for this task",
                        task_id=task_id, permission_diagnostic=diagnostic)


def check_task_permissions(settings, task):
    """Check a legacy task against the service's old command-line allowlist."""
    check_permission_mismatch(task)
    check_allowed(settings, json.loads(task["startup_json"]).get("permissions", {}), task_id=task["task_id"])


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


_WORKSPACE_WITH_NETWORK = "workspace-write+network"


def native_params(selected, *, turn=False, resume=False):
    sandbox = selected.get("sandbox")
    network_workspace = sandbox == _WORKSPACE_WITH_NETWORK
    if resume and not network_workspace:
        return {}
    params = {}
    if network_workspace:
        if turn:
            params["sandboxPolicy"] = {"type": "workspaceWrite", "networkAccess": True}
        else:
            params["sandbox"] = "workspace-write"
            params["config"] = {"sandbox_workspace_write": {"network_access": True}}
    elif sandbox:
        if turn:
            params["sandboxPolicy"] = {"type": SANDBOX_TYPES[sandbox]}
        else:
            params["sandbox"] = sandbox
    if approval := selected.get("approval_policy"):
        params["approvalPolicy"] = approval
    return params


def observed_permissions(settings, *, requested_sandbox=None):
    raw = settings.get("sandbox")
    sandbox = raw if isinstance(raw, str) and raw in SANDBOX_TYPES else None
    if isinstance(raw, dict):
        kind = raw.get("type")
        sandbox = SANDBOX_BY_TYPE.get(kind) if isinstance(kind, str) else None
    if requested_sandbox == _WORKSPACE_WITH_NETWORK and sandbox == "workspace-write":
        network = raw.get("networkAccess") if isinstance(raw, dict) else None
        if network is True:
            sandbox = _WORKSPACE_WITH_NETWORK
        elif network is not False:
            sandbox = None
    approval = settings.get("approvalPolicy")
    return {
        "sandbox": sandbox or "unknown",
        "approval_policy": approval if approval in APPROVAL_POLICIES else "unknown",
    }

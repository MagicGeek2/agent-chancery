"""Resolve the caller family once per MCP connection."""

from contextvars import ContextVar
from dataclasses import dataclass, replace

from chancery.providers import CALLER_HOSTS
from chancery.common import ToolError


CLIENT_FAMILIES = {
    "claude-code": "claude",
    "codex-mcp-client": "codex",
    "kimi-code": "kimi",
    "dsh-mcp-client": "dsh",
    "antigravity-client": "agy",
}
CALLER_FAMILIES = CALLER_HOSTS
_STARTING_CALLER = ContextVar("starting_caller", default=None)


@dataclass(frozen=True)
class CallerIdentity:
    family: str
    source: str
    handshake_family: str | None = None
    caller_model_origin: str | None = None

    def with_origin(self, value):
        if value is None:
            return self
        from chancery.policy.capabilities import declared_origin

        return replace(self, caller_model_origin=declared_origin(value, "caller_model_origin"))

    def start_turn(self, begin, *args):
        # Native startup reconstructs an admission identity on the controller thread.
        # Scope the declaration to this operation, including the final pre-write check.
        token = _STARTING_CALLER.set(self)
        try:
            return begin(*args)
        finally:
            _STARTING_CALLER.reset(token)

    @property
    def initialized(self):
        return self.source != "uninitialized"

    @classmethod
    def resolve(cls, label, client):
        name = client.get("name")
        observed = CLIENT_FAMILIES.get(name) if isinstance(name, str) else None
        if label is not None:
            if observed is not None and label != observed:
                return cls(label, "conflict", observed)
            return cls(label, "startup_label")
        if observed is not None:
            return cls(observed, "handshake")
        return cls("unknown", "unknown_handshake" if isinstance(name, str) and name else "missing_handshake")

    def check_write(self, arguments):
        if self.handshake_family is not None:
            refs = {key: arguments[key] for key in ("provider", "task_id", "request_id") if key in arguments}
            raise ToolError(
                "caller_identity_conflict", "Check --caller-family against the MCP clientInfo.name.",
                caller_family=self.family, handshake_caller_family=self.handshake_family, **refs,
            )

    def check_delegation(self, provider, *, rule=None, context=None,
                         parent_origin=None, **refs):
        # CLI option discovery imports this module before source capture starts.
        # Keep native adapter imports inside the initialized service boundary.
        if rule is None:
            from chancery.policy.config import SameFamily

            rule = SameFamily()
        same = self.family == provider
        if same and provider not in rule.allow:
            raise ToolError(
                "same_provider_delegation", "Use the caller's native SubAgent for same-provider delegation.",
                caller_family=self.family, provider=provider, **refs,
            )
        grant = getattr(context, "grant", None)
        limit = min(rule.max_depth, grant.max_depth) if grant else rule.max_depth
        if context is not None and (context.depth >= limit or context.nested_delegation == "deny"
                                    or grant and grant.re_delegate == "deny"):
            reason = ("delegation_depth_exceeded" if context.depth >= limit
                      else "nested_delegation_denied")
            raise ToolError(reason, "This connection cannot delegate another task.",
                            caller_family=self.family, provider=provider, delegation_depth=context.depth,
                            max_depth=limit, depth=context.depth,
                            escalate_to=grant.escalate_to if grant else context.parent_task_id, **refs)
        if same and rule.require_distinct_model_origin:
            if getattr(context, "depth", 0):
                origin = parent_origin(self.family, context) if parent_origin is not None else None
            else:
                caller = _STARTING_CALLER.get() if self.source == "admission" else self
                origin = caller.caller_model_origin if caller and caller.family == self.family else None
            if not origin:
                raise ToolError("model_origin_unconfirmed", "No confirmed model for the active caller turn.",
                                provider=provider, reason="caller_origin_unknown", **refs)
            return origin
        return None


def check_target_origin(provider, caller_origin, target, *, stale=False):
    if caller_origin is None:
        return
    origin = target["model_origin"]
    if stale or origin["level"] not in ("native_confirmed", "catalog") or origin["value"] is None:
        raise ToolError("model_origin_unconfirmed", "Verify this model in the native catalog.",
                        provider=provider, reason="target_origin_unknown")
    if origin["value"] == caller_origin:
        raise ToolError("same_model_origin", "Select a different model vendor for this task.",
                        provider=provider, reason="same_model_origin")

"""Resolve the caller family once per MCP connection."""

from dataclasses import dataclass

from chancery.common import ToolError


CLIENT_FAMILIES = {
    "claude-code": "claude",
    "codex-mcp-client": "codex",
    "kimi-code": "kimi",
    "dsh-mcp-client": "dsh",
    "antigravity-client": "agy",
}
CALLER_FAMILIES = ("claude", "codex", "dsh", "kimi", "agy")


@dataclass(frozen=True)
class CallerIdentity:
    family: str
    source: str
    handshake_family: str | None = None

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

    def check_delegation(self, provider, **refs):
        if self.family == provider:
            raise ToolError(
                "same_provider_delegation", "Use the caller's native SubAgent for same-provider delegation.",
                caller_family=self.family, provider=provider, **refs,
            )

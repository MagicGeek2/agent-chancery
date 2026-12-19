"""Canonical provider IDs, roles and external names."""

# Executor registration is independent of caller and quota support.
ADAPTED_EXECUTORS = ("codex", "kimi", "dsh", "agy", "grok")
EXECUTOR_PROVIDERS = ADAPTED_EXECUTORS
CALLER_HOSTS = ("claude", "codex", "kimi", "dsh", "agy")
HARNESSES = (*EXECUTOR_PROVIDERS, "claude-code")
ACP_PROVIDERS = ("kimi", "dsh", "agy", "grok")
NATIVE_QUOTA_PROVIDERS = ("codex", "kimi", "agy")
QUOTA_PROVIDERS = (*NATIVE_QUOTA_PROVIDERS, "dsh", "grok")

# Antigravity routes are opt-in.
BASE_ROUTE_FAMILIES = ("codex", "claude", "kimi", "dsh", "grok")
PROVIDER_DISPLAY_NAMES = {
    "codex": "Codex", "claude": "Claude Code", "kimi": "Kimi Code",
    "dsh": "DeepSeek Harness", "agy": "Antigravity", "grok": "Grok Build",
}
CC_SWITCH_APP_TYPES = {name: "grokbuild" if name == "grok" else name for name in PROVIDER_DISPLAY_NAMES}
CC_SWITCH_PROVIDERS = {app: provider for provider, app in CC_SWITCH_APP_TYPES.items()}

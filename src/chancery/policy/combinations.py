"""Parse and match delegation selectors without normalizing native identifiers."""

from collections.abc import Mapping
from dataclasses import dataclass


SHORTHAND_FIELDS = ("provider", "model", "effort")
RULE_FIELDS = ("model", "effort", "service_tier")
PROVIDERS = ("codex", "kimi", "dsh", "agy")


@dataclass(frozen=True)
class Combination:
    provider: str
    model: str | None = None
    effort: str | None = None
    service_tier: str | None = None

    @classmethod
    def parse(cls, value):
        if isinstance(value, str):
            parts = value.split("/")
            if len(parts) > len(SHORTHAND_FIELDS):
                raise ValueError("Use an inline table for service_tier or for identifiers that contain '/'")
            value = dict(zip(SHORTHAND_FIELDS, parts))
        if not isinstance(value, Mapping) or value.keys() - {"provider", *RULE_FIELDS}:
            raise ValueError("Expected a provider/model/effort string or a table with provider, model, effort or service_tier")

        provider = value.get("provider")
        if provider not in PROVIDERS:
            raise ValueError("Expected provider to be one of codex, kimi, dsh or agy")
        if "service_tier" in value and provider != "codex":
            raise ValueError("Combination service_tier is only supported for Codex")
        for field in RULE_FIELDS:
            if field in value and (not isinstance(value[field], str) or not value[field].strip()):
                raise ValueError(f"Expected combination {field} to be a nonempty string")
        return cls(provider, value.get("model"), value.get("effort"), value.get("service_tier"))

    def matches(self, provider, model, effort, service_tier=None):
        return (
            self.provider == provider
            and (self.model is None or self.model == model)
            and (self.effort is None or self.effort == effort)
            and (self.service_tier is None or self.service_tier == service_tier)
        )

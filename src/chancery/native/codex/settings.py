"""Translate the policy spelling of Codex's standard service tier."""

from .progress import contains_credentials


def native_service_tier(selected: str) -> str:
    return "default" if selected == "standard" else selected


def observed_service_tier(settings: dict, key: str = "serviceTier") -> str | None:
    """An omitted field supplies no evidence. An explicit null selects standard."""
    if key not in settings:
        return None
    value = settings[key]
    if value is None or value == "default":
        return "standard"
    if isinstance(value, str) and value.strip() and value.isprintable() and not contains_credentials(value):
        return value
    return None

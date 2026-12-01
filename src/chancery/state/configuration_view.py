"""Read compatibility values from the same original-turn evidence as the three columns."""


def model_settings(configuration, startup, outcome, *, first):
    keys = ("model", "reasoning_effort")
    legacy = {
        "requested": startup if first else {},
        "thread_settings": outcome.get("thread_settings") or {},
        "effective": {key: outcome.get(f"effective_{key}") for key in keys},
    }
    fields = {**configuration, "effective": configuration.get("effective", {}).get("fields", {})}
    values = {}
    for name, fallback in legacy.items():
        values[name] = {}
        for key in keys:
            field = fields.get(name, {}).get(key)
            if field is None or field.get("reason") == "missing_legacy_evidence":
                value = fallback.get(key)
            else:
                value = field["value"] if field["level"] != "unknown" else None
            values[name][key] = value if value is not None else "unknown"
    return values

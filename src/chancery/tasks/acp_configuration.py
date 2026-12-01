"""Build settings evidence for an original ACP operation and prompt."""

from chancery.usage.source import utc


FIELDS = ("model", "reasoning_effort", "permissions.mode")
OPTION_FIELDS = {"model": "model", "thinking": "reasoning_effort", "thought_level": "reasoning_effort",
                 "reasoning_effort": "reasoning_effort", "mode": "permissions.mode"}


def field(value, level, source, binding, stamp, *, reason=None):
    result = {"value": value, "level": level, "source": source, "binding": binding, "observed_at": stamp}
    if reason is not None:
        result["reason"] = reason
    return result


def unknown(binding, reason):
    return field(None, "unknown", None, binding, None, reason=reason)


def turn_configuration(plan, configuration, binding, stamp):
    resolved, sources = plan["resolved"], plan["sources"]
    requested = {
        name: field(resolved[name], "resolved", sources.get(name), binding, stamp)
        if name in resolved else unknown(binding, "native_default_not_resolved_at_admission")
        for name in FIELDS
    }
    native = {"model": configuration.get("effective_model"),
              "reasoning_effort": configuration.get("effective_reasoning_effort"),
              "permissions.mode": configuration.get("mode")}
    settings = {
        name: field(value, "native_session_setting", "acp.configOptions", binding, stamp)
        if value is not None else unknown(binding, "native_setting_unavailable")
        for name, value in native.items()
    }
    if binding["provider"] == "dsh":
        settings["permissions.mode"] = unknown(binding, "client_callback_policy_is_not_native_configuration")
    pending = ("native_turn_configuration_unavailable" if binding["provider"] == "agy"
               else "native_turn_configuration_pending")
    effective = {"fields": {name: unknown(binding, pending) for name in FIELDS[:2]}, "steps": []}
    return {"requested": requested, "thread_settings": settings, "effective": effective}


def execution_configuration(native, binding):
    binding = {**binding, "native_turn_id": native.turn}

    def observed(raw, target):
        value, line, source = raw
        return field(value, "native_turn_config", source, target, utc(line.value.get("time")),
                     reason="no_independent_server_confirmation")

    steps = []
    for step in native.execution_steps:
        target = {**binding, "step_ref": step.reference}
        fields = {
            name: observed(step.fields[name], target) if name in step.fields
            else unknown(target, "native_step_configuration_unavailable")
            for name in FIELDS[:2]
        }
        steps.append({"step_ref": step.reference, "fields": fields})
    effective = {}
    for name in FIELDS[:2]:
        known = [step.fields[name] for step in native.execution_steps if name in step.fields]
        if name == "model" and not steps and native.reply_model is not None:
            effective[name] = observed(native.reply_model, binding)
        elif known and len(known) == len(steps) and len({value[0] for value in known}) == 1 and (
            name != "model" or native.reply_model is None or native.reply_model[0] == known[0][0]
        ):
            effective[name] = observed(known[0], binding)
        else:
            reason = ("native_step_settings_differ_or_missing" if steps else "native_turn_configuration_unavailable")
            effective[name] = unknown(binding, reason)
    return {"fields": effective, "steps": steps}

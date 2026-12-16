"""Build settings evidence for an original ACP operation and prompt."""

from hashlib import sha256

from chancery.text import contains_credentials
from chancery.usage.source import utc


FIELDS = ("model", "reasoning_effort", "permissions.mode")


def field(value, level, source, binding, stamp, *, reason=None):
    result = {"value": value, "level": level, "source": source, "binding": binding, "observed_at": stamp}
    if reason is not None:
        result["reason"] = reason
    return result


def unknown(binding, reason):
    return field(None, "unknown", None, binding, None, reason=reason)


def execution_configuration(native, binding, *, limit=32):
    binding = {**binding, "native_turn_id": native.turn}
    native_ref = {key: binding[key] for key in ("operation_id", "connection_id") if key in binding}

    def observed(raw, target):
        value, line, source = raw
        if not isinstance(value, str) or not value.isprintable() or len(value) > 256 or contains_credentials(value):
            return unknown(target, "native_configuration_value_unavailable")
        return {**field(value, "native_turn_config", source, target, utc(line.value.get("time")),
                        reason="no_independent_server_confirmation"), "source_sha256": sha256(line.raw).hexdigest()}

    def bind(facts, step_ref=None):
        ref = native_ref if step_ref is None else {**native_ref, "step_ref": step_ref}
        return {name: {**fact, "native_ref": ref} for name, fact in facts.items()}

    steps = []
    for step in native.execution_steps[:limit]:
        target = {**binding, "step_ref": step.reference}
        fields = {
            name: observed(step.fields[name], target) if name in step.fields
            else unknown(target, "native_step_configuration_unavailable")
            for name in FIELDS[:2]
        }
        steps.append({"step_ref": step.reference, "fields": bind(fields, step.reference)})
    effective = {}
    for name in FIELDS[:2]:
        known = [step.fields[name] for step in native.execution_steps if name in step.fields]
        if name == "model" and not native.execution_steps and native.reply_model is not None:
            effective[name] = observed(native.reply_model, binding)
        elif known and len(known) == len(native.execution_steps) and len({value[0] for value in known}) == 1 and (
            name != "model" or native.reply_model is None or native.reply_model[0] == known[0][0]
        ):
            effective[name] = observed(known[0], binding)
        else:
            reason = ("native_step_settings_differ_or_missing" if native.execution_steps else "native_turn_configuration_unavailable")
            effective[name] = unknown(binding, reason)
    result = {"fields": bind(effective), "steps": steps}
    if omitted := len(native.execution_steps) - len(steps):
        result["steps_omitted"] = omitted
    return result

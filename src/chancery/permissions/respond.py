"""Route callback replies to their original owner and turn."""


from chancery.common import ToolError
from .review import original_options

UNRESOLVED = {"intent", "attempting", "sent", "unknown"}


def _form(content, params):
    schema = params.get("requestedSchema")
    if (params.get("mode", "form") != "form" or not isinstance(schema, dict) or schema.get("type") != "object"
            or set(schema) - {"type", "properties", "required", "title", "description", "additionalProperties"}):
        raise ValueError("The native elicitation form is unsupported")
    fields, required = schema.get("properties"), schema.get("required", [])
    if (not isinstance(fields, dict) or not isinstance(required, list)
            or not all(isinstance(key, str) and key in fields for key in required)
            or len(set(required)) != len(required) or schema.get("additionalProperties", False) is not False
            or not isinstance(content, dict) or content.keys() - fields.keys() or not all(key in content for key in required)):
        raise ValueError("The answer must match all required native form fields")
    for name, value in content.items():
        _field(value, fields[name])


def _choices(definition, keyword):
    choices = definition[keyword]
    if keyword != "enum":
        if not isinstance(choices, list) or any(
            not isinstance(choice, dict) or set(choice) - {"const", "title", "description"} for choice in choices
        ):
            raise ValueError("The native question choices are unsupported")
        choices = [choice.get("const") for choice in choices]
    if (not isinstance(choices, list) or not choices or any(not isinstance(choice, str) for choice in choices)
            or len(set(choices)) != len(choices)):
        raise ValueError("Native question choices must be distinct strings")
    return choices


def _length(value, definition, lower, upper):
    for key in (lower, upper):
        if key not in definition:
            continue
        limit = definition[key]
        if type(limit) is not int or limit < 0 or (len(value) < limit if key == lower else len(value) > limit):
            raise ValueError("The answer violates the native field length constraints")


def _field(value, definition):
    common = {"type", "title", "description"}
    if not isinstance(definition, dict):
        raise ValueError("An original form field is missing its schema")
    if definition.get("type") == "string":
        if set(definition) - common - {"enum", "oneOf", "minLength", "maxLength"} or not isinstance(value, str):
            raise ValueError("The question requires a supported text field")
        for key in definition.keys() & {"enum", "oneOf"}:
            if value not in _choices(definition, key):
                raise ValueError("The answer does not match a native choice")
        _length(value, definition, "minLength", "maxLength")
        return
    if definition.get("type") == "array":
        if set(definition) - common - {"items", "minItems", "maxItems", "uniqueItems"} or not isinstance(value, list):
            raise ValueError("The question requires a supported multi-select field")
        items = definition.get("items")
        unique = definition.get("uniqueItems", True)
        if (not isinstance(items, dict) or set(items) - {"anyOf", "enum", "type"}
                or items.get("type", "string") != "string" or len(items.keys() & {"anyOf", "enum"}) != 1
                or type(unique) is not bool):
            raise ValueError("The native multi-select choices are unsupported")
        choices = _choices(items, "anyOf" if "anyOf" in items else "enum")
        if (any(not isinstance(choice, str) or choice not in choices for choice in value)
                or len(set(value)) != len(value)):
            raise ValueError("The answer must contain distinct native choices")
        _length(value, definition, "minItems", "maxItems")
        return
    raise ValueError("The native form field type is unsupported")


def _response(request, facts, fields, *, option_id=None, review_sha256=None,
              source_snapshot_sha256=None, action="accept", content=None):
    params = facts["params"]
    permission = facts["kind"] == "permission"
    if not permission and (review_sha256 is not None or source_snapshot_sha256 is not None):
        raise ToolError("invalid_params", "Questions do not accept permission review digests", **fields)
    if request["method"] == "elicitation/create":
        if option_id is not None or action not in ("accept", "decline", "cancel") or (action == "accept") != (content is not None):
            raise ToolError("invalid_params", "Invalid native elicitation action or content", **fields)
        if action == "accept":
            try:
                _form(content, params)
            except ValueError as exc:
                raise ToolError("invalid_params", str(exc), **fields) from exc
            return {"action": action, "content": content}, None
        return {"action": action}, None
    if option_id is None or content is not None or action != "accept":
        raise ToolError("invalid_params", "An option reply requires one original option ID", **fields)
    options = original_options(params)
    choice = next((option for option in options or () if option["optionId"] == option_id), None)
    if choice is None:
        raise ToolError("permission_review_required" if permission else "invalid_params",
                        "The native option is missing or the original list is invalid", **fields)
    return {"outcome": {"outcome": "selected", "optionId": option_id}}, choice["kind"] if permission else None

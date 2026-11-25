"""Validate values for the primitive fields in a Codex MCP elicitation form."""

from datetime import date, datetime
import re
from urllib.parse import urlsplit


def _choices(field: dict, plain: str, titled: str) -> list[str] | None:
    if titled in field:
        options = field[titled]
        if not isinstance(options, list) or plain in field or any(
            not isinstance(option, dict) or set(option) != {"const", "title"}
            or not isinstance(option["title"], str) for option in options
        ):
            raise ValueError("Invalid titled Codex form choices")
        choices = [option["const"] for option in options]
    elif plain in field:
        choices = field[plain]
    else:
        return None
    if not isinstance(choices, list) or not choices or not all(isinstance(value, str) for value in choices):
        raise ValueError("Invalid Codex form choices")
    return choices


def _bounds(field: dict, lower: str, upper: str, types: tuple[type, ...]) -> tuple:
    low, high = field.get(lower), field.get(upper)
    if any(value is not None and type(value) not in types for value in (low, high)):
        raise ValueError("Invalid Codex form bounds")
    if low is not None and high is not None and low > high:
        raise ValueError("Inconsistent Codex form bounds")
    return low, high


def _format(value: str, kind: str | None) -> bool:
    try:
        if kind == "date":
            return bool(re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) and date.fromisoformat(value))
        if kind == "date-time":
            return "T" in value and datetime.fromisoformat(value.replace("Z", "+00:00")).tzinfo is not None
        if kind == "email":
            return re.fullmatch(r"[^\s@]+@[^\s@]+", value) is not None
        if kind == "uri":
            return bool(urlsplit(value).scheme) and not any(c.isspace() for c in value)
    except ValueError:
        return False
    return kind is None


def form_fields(schema: dict) -> tuple[dict, list]:
    if (not isinstance(schema, dict) or schema.get("type") != "object"
            or set(schema) - {"type", "properties", "required", "$schema", "additionalProperties"}
            or schema.get("additionalProperties", False) is not False):
        raise ValueError("Unsupported Codex form schema")
    fields, required = schema.get("properties"), schema.get("required") or []
    if (not isinstance(fields, dict) or not isinstance(required, list)
            or not all(isinstance(key, str) and key in fields for key in required)
            or len(set(required)) != len(required) or any(not isinstance(field, dict) for field in fields.values())):
        raise ValueError("Malformed Codex form schema")
    return fields, required


def _field_matches(value, field: dict) -> bool:
    kind = field.get("type")
    if kind == "boolean":
        return type(value) is bool
    if kind in ("integer", "number"):
        types = (int,) if kind == "integer" else (int, float)
        low, high = _bounds(field, "minimum", "maximum", (int, float))
        return type(value) in types and (low is None or value >= low) and (high is None or value <= high)
    if kind == "string":
        choices = _choices(field, "enum", "oneOf")
        low, high = _bounds(field, "minLength", "maxLength", (int,))
        return (isinstance(value, str) and (choices is None or value in choices)
                and (low is None or len(value) >= low) and (high is None or len(value) <= high)
                and _format(value, field.get("format")))
    if kind == "array":
        items = field.get("items")
        if not isinstance(items, dict):
            return False
        choices = _choices(items, "enum", "anyOf")
        low, high = _bounds(field, "minItems", "maxItems", (int,))
        return (choices is not None and isinstance(value, list)
                and all(isinstance(choice, str) and choice in choices for choice in value)
                and len(set(value)) == len(value)
                and (low is None or len(value) >= low) and (high is None or len(value) <= high))
    return False


def validate_form(content, schema: dict) -> None:
    fields, required = form_fields(schema)
    if (not isinstance(content, dict) or content.keys() - fields.keys()
            or any(key not in content for key in required)
            or any(not _field_matches(value, fields[key]) for key, value in content.items())):
        raise ValueError("The answer must match the original Codex form fields")

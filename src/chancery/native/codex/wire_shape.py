"""Classify app-server payloads against the recorded schema for retention."""

from __future__ import annotations

from ._wire_schema import DEFINITIONS, METHOD_SCHEMAS


def json_integer(value) -> bool:
    return type(value) is int or (type(value) is float and value.is_integer())


_JSON_TYPES = {
    "array": lambda value: isinstance(value, list),
    "boolean": lambda value: type(value) is bool,
    "integer": json_integer,
    "number": lambda value: type(value) in (int, float),
    "null": lambda value: value is None,
    "object": lambda value: isinstance(value, dict),
    "string": lambda value: isinstance(value, str),
}


def _matches(value, schema: dict | bool) -> bool:
    if isinstance(schema, bool):
        return schema
    if "$ref" in schema:
        name = schema["$ref"].removeprefix("#/definitions/")
        return _matches(value, DEFINITIONS[name])
    if "type" in schema:
        kinds = schema["type"]
        if isinstance(kinds, str):
            kinds = (kinds,)
        if not any(_JSON_TYPES[kind](value) for kind in kinds):
            return False
    if "enum" in schema and value not in schema["enum"]:
        return False
    if "oneOf" in schema and sum(_matches(value, alternative) for alternative in schema["oneOf"]) != 1:
        return False
    if "anyOf" in schema and not any(_matches(value, alternative) for alternative in schema["anyOf"]):
        return False
    if "allOf" in schema and not all(_matches(value, part) for part in schema["allOf"]):
        return False
    if isinstance(value, dict):
        if any(name not in value for name in schema.get("required", ())):
            return False
        properties = schema.get("properties", {})
        additional = schema.get("additionalProperties", True)
        return all(_matches(field, properties.get(name, additional)) for name, field in value.items())
    if isinstance(value, list) and "items" in schema:
        return all(_matches(item, schema["items"]) for item in value)
    if isinstance(value, str) and "minLength" in schema:
        return len(value) >= schema["minLength"]
    if type(value) in (float, int) and "minimum" in schema:
        return value >= schema["minimum"]
    return True


def protected_payload_shape(method: str, value) -> bool:
    """Apply the Draft-07 validation keywords used by the recorded schemas."""
    try:
        return _matches(value, METHOD_SCHEMAS[method])
    except RecursionError:
        return False


def _applicable_shapes(value, schema):
    if isinstance(schema, bool):
        return
    if "$ref" in schema:
        yield from _applicable_shapes(value, DEFINITIONS[schema["$ref"].removeprefix("#/definitions/")])
        return
    yield schema
    for part in schema.get("allOf", ()):
        yield from _applicable_shapes(value, part)
    for variant in (*schema.get("oneOf", ()), *schema.get("anyOf", ())):
        if _matches(value, variant):
            yield from _applicable_shapes(value, variant)


def _extension_path(value, schemas) -> tuple[str, ...] | None:
    if not isinstance(value, (dict, list)):
        return None
    shapes = [shape for schema in schemas for shape in _applicable_shapes(value, schema)]
    if isinstance(value, list):
        items = [shape["items"] for shape in shapes if "items" in shape]
        if items:
            for item in value:
                if (path := _extension_path(item, items)) is not None:
                    return ("[]", *path)
        return None
    properties = {}
    additional = []
    for shape in shapes:
        for key, field in shape.get("properties", {}).items():
            properties.setdefault(key, []).append(field)
        if shape.get("additionalProperties"):
            additional.append(shape["additionalProperties"])
    # Untyped or explicitly open maps can be opaque schema fields. The
    # archive allowlists decide whether to retain any of those fields.
    for key, field in value.items():
        options = properties.get(key, additional)
        if properties and not options:
            return ("*",)
        if options and (path := _extension_path(field, options)) is not None:
            # Wire keys outside the schema can themselves contain private data.
            return (key if key in properties else "*", *path)
    return None


def protected_payload_issue(method: str, value: dict) -> dict | None:
    if method in {"turn/interrupt", "thread/settings/update"}:
        return {"reason": "unknown_field", "field_path": "$.*"} if value else None
    if method == "turn/start" and "threadId" in value:
        # Some replies include the optional identity checked by the driver.
        value = {key: field for key, field in value.items() if key != "threadId"}
    try:
        schema = METHOD_SCHEMAS[method]
        if not _matches(value, schema):
            return {"reason": "schema_mismatch"}
        if (path := _extension_path(value, (schema,))) is not None:
            location = "$" + "".join(part if part == "[]" else "." + part for part in path[:8])
            return {"reason": "unknown_field", "field_path": location if len(path) <= 8 else location + "…"}
    except RecursionError:
        return {"reason": "schema_depth_exceeded"}
    return None


def protected_payload_unrecognized(method: str, value: dict) -> bool:
    return protected_payload_issue(method, value) is not None


def _safe_shape(value, schema) -> bool:
    try:
        return _matches(value, schema) and _extension_path(value, (schema,)) is None
    except RecursionError:
        return False


def method_field_shape(method: str, field: str, value) -> bool:
    return _safe_shape(value, METHOD_SCHEMAS[method]["properties"][field])


def native_field_shape(name: str, field: str, value) -> bool:
    return _safe_shape(value, DEFINITIONS[name]["properties"][field])


def thread_config_value_shape(field: str, value) -> bool:
    """Use the negotiated reply's field shape on optional config extensions."""
    return method_field_shape("thread/start", field, value)


def active_flag_known(value) -> bool:
    return _matches(value, DEFINITIONS["ThreadActiveFlag"])


KNOWN_ITEM_TYPES = frozenset(
    tag for variant in DEFINITIONS["ThreadItem"]["oneOf"]
    for tag in variant["properties"]["type"]["enum"]
)


def file_changes_shape(value) -> bool:
    return isinstance(value, list) and all(_safe_shape(change, DEFINITIONS["FileUpdateChange"]) for change in value)

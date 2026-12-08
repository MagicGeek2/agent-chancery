"""Keep published identifier schemas aligned with their validators."""

import pytest

from chancery.api.schema import DISCOVERY, _object, validate
from chancery.common import ToolError


def identifier_properties(schema, prefix=""):
    for name, rule in schema.get("properties", {}).items():
        path = f"{prefix}{name}"
        if name.endswith("_id"):
            yield name, path, rule
        yield from identifier_properties(rule, f"{path}.")
    if isinstance(items := schema.get("items"), dict):
        yield from identifier_properties(items, f"{prefix.removesuffix('.')}[].")


@pytest.mark.parametrize(
    "tool, name, path, rule",
    [pytest.param(tool["name"], name, path, rule, id=f"{tool['name']}.{path}")
     for tool in DISCOVERY["tools"]
     for name, path, rule in identifier_properties(tool["inputSchema"])],
)
def test_identifier_schema_and_nonempty_validation(tool, name, path, rule):
    if tool == "report_issue" and path == f"evidence_refs[].{name}":
        # Evidence references use a separate identifier validator and retain
        # the length bounds published for issue submissions.
        assert rule == {"type": "string", "minLength": 1, "maxLength": 128}
        args = {"title": "Fixture issue", "symptom": "Fixture symptom", "impact": "Fixture impact",
                "category": "cli", "severity": "low"}
        for blank in ("", " \t"):
            with pytest.raises(ToolError, match=f"Invalid {name}") as error:
                validate(tool, args | {"evidence_refs": [{name: blank}]})
            assert error.value.code == "invalid_params"
        return

    # These operation selectors share the global nonblank check, including
    # selectors nested in wait.tasks[].
    assert rule == {"type": "string"}
    for blank in ("", " \t"):
        with pytest.raises(ToolError) as error:
            _object({name: blank}, {"properties": {name: rule}})
        assert error.value.code == "invalid_params"
        assert error.value.details == {"field": name, "reason": "empty_string"}

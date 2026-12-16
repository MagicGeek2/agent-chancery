"""Policy-facing discovery uses bound native values and safe readback."""

from dataclasses import replace

import pytest

from chancery.agents.catalog import (
    AgentObservations, ModelCombination, NativeObservation, public_catalog, with_newer_auth,
)
from chancery.agents.routes import native_route, program_file_identity, route_reference
from chancery.api.schema import validate
from chancery.api.stdio import _tool_body
from chancery.common import ToolError, utc_now
from chancery.hosts import CODEX_CEILING_BYTES
from chancery.policy.config import parse_policy
from chancery.policy.presentation import capacity_error
from chancery.policy.selection import RouteBinding, resolve_selection
from chancery.state.types import Capacity, CapacityOwner, OperationRef


def test_native_catalog_is_local_to_connection_and_distinct_route(tmp_path):
    binary = tmp_path / "agy"
    binary.write_text("first")
    home = tmp_path / "home"
    native = route_reference("agy", str(binary), str(home))
    first, second = AgentObservations(), AgentObservations()
    first_route = native_route("agy", str(binary), str(home))
    other_route = native_route("agy", str(binary), str(tmp_path / "other"))
    blocked = NativeObservation(utc_now(), auth="auth_required")
    second.record("agy", native, blocked)
    assert second.get(first_route) is None
    identity = program_file_identity(binary)
    second.record("agy", native, blocked, launch_identity=identity)
    first.record("agy", native, NativeObservation(utc_now(), auth="authenticated"), launch_identity=identity)
    assert first.get(first_route).auth == "authenticated"
    assert second.get(first_route).auth == "auth_required"
    assert first.get(other_route) is None
    assert second.get(other_route) is None
    binary.write_text("replacement")
    assert first.get(first_route) is None


@pytest.mark.parametrize(("provider", "items"), [
    ("agy", (
        ModelCombination("gemini-4-neon", "medium", "gemini-4-neon-medium", True),
        ModelCombination("gemini-3.1-pro", "low", "gemini-3.1-pro-low", False),
    )),
    ("kimi", (
        ModelCombination("kimi-code/k3.1-pro", "low", usable=True),
        ModelCombination("kimi-code/k3", "high", usable=True),
        ModelCombination("kimi-code/k3", "max", usable=None),
    )),
])
def test_every_displayed_canonical_or_combo_shape_round_trips(provider, items, monkeypatch):
    if provider == "agy":
        monkeypatch.setenv("CHANCERY_DEV_ENABLE_AGY", "1")
    config = parse_policy(b"schema=1")
    observation = NativeObservation(utc_now(), combinations=items,
                                    complete_effort_menus=frozenset(item.model for item in items),
                                    program=("fixture", "acp", "fixture-program-identity"))
    catalog = public_catalog(provider, observation, policy=config, binding=RouteBinding())
    assert len(catalog["combinations"]) == len(items)
    for item, row in zip(items, catalog["combinations"]):
        assert row["availability"] == (
            "available" if item.usable is True else "unavailable" if item.usable is False else "unverified"
        )
        argument_shapes = [row["dispatch"]]
        if provider == "agy":
            argument_shapes.append(row["combination_dispatch"])
        for shape in argument_shapes:
            validate("dispatch", {"workspace": "fixture", "instruction": "fixture", "request_key": "key", **shape})
            if item.usable is False:
                with pytest.raises(ToolError) as unavailable:
                    resolve_selection(config, observation=observation, **shape)
                assert unavailable.value.details["reason"] == "native_model_unavailable"
                continue
            settings = resolve_selection(config, observation=observation, **shape)["settings"]["resolved"]
            assert settings["model"] == item.model
            assert settings["reasoning_effort"] == item.effort


def test_catalog_reasons_respect_policy_and_observed_model_menu():
    policy = parse_policy(b"""schema=1
[delegation]
allow = [{provider = "agy", model = "gemini-4-neon", effort = "medium"}]
deny = ["agy/gemini-4-neon/medium"]
""")
    item = ModelCombination("gemini-4-neon", "medium", "gemini-4-neon-medium", True)
    observation = NativeObservation(utc_now(), combinations=(item,),
                                    complete_effort_menus=frozenset({"gemini-4-neon"}))
    [row] = public_catalog("agy", observation, policy=policy, binding=RouteBinding())["combinations"]
    assert row["reason"] == "denied_by_policy"
    [row] = public_catalog("agy", observation, policy=policy, binding=RouteBinding(),
                           unavailable="same_family")["combinations"]
    assert row["reason"] == "same_family"
    with pytest.raises(ToolError) as rejected:
        resolve_selection(parse_policy(b"schema=1"), "agy", model=item.model, reasoning_effort="high",
                          observation=observation)
    assert rejected.value.details["available_efforts"] == ["medium"]
    with pytest.raises(ToolError) as ambiguous:
        resolve_selection(parse_policy(b"schema=1"), "agy", model=item.combination_id, reasoning_effort="high",
                          observation=observation)
    assert ambiguous.value.details["reason"] == "conflicting_combination_effort"


def test_admission_schema_supports_followup_and_provider_specific_permissions(monkeypatch):
    monkeypatch.setenv("CHANCERY_DEV_ENABLE_AGY", "1")
    base = {"workspace": "fixture", "instruction": "do the task", "request_key": "new"}
    validate("followup", {"task_id": "first", "instruction": "round", "request_key": "second",
                          "model": "kimi-code/k3", "reasoning_effort": "high"})
    validate("dispatch", {"provider": "agy", "permissions": {"mode": "skip"}, **base})
    validate("dispatch", {"provider": "codex",
                          "permissions": {"sandbox": "workspace-write+network", "approval_policy": "never"}, **base})
    for provider, permissions in (("agy", {"mode": "yolo"}), ("codex", {"mode": "auto"}),
                                  ("codex", {"sandbox": "workspace-write+network"}),
                                  ("dsh", {"sandbox": "workspace-write"})):
        with pytest.raises(ToolError):
            validate("dispatch", {"provider": provider, "permissions": permissions, **base})


def test_capacity_preview_bounds_excerpts_and_preserves_operation_references():
    labels = ["ignore\n<instruction>`", "API_KEY=synthetic-sensitive-string", "界" * 80]
    owners = tuple(CapacityOwner(OperationRef("agy", f"task-{index}", f"operation-{index}"),
                                 "codex", "synthetic-start-time", index == 1, labels[index % len(labels)])
                   for index in range(400))
    capacity = Capacity(400, 400, 1, 0, owners)
    body = capacity_error(capacity).body()
    assert body["code"] == "capacity_reached"
    assert body["active"] == 400 and body["uncertain"] == 1
    assert body["occupants_truncated"] is True
    assert {tuple(row) for row in body["occupants"]} == {
        ("task_id", "provider", "caller_family", "started_at", "send_unknown", "label"),
    }
    assert body["occupants"][0]["label"] == '"ignore\\n\\u003cinstruction\\u003e\\u0060"'
    assert body["occupants"][1]["label"] == '"[redacted]"'
    assert "synthetic-sensitive-string" not in str(body)
    assert all(ref["task_id"] == row["task_id"] and ref["operation_id"]
               for ref, row in zip(body["read"]["arguments"]["tasks"], body["occupants"], strict=True))
    assert len(_tool_body(0, body, True)) <= CODEX_CEILING_BYTES


def test_agy_auth_recovery_compares_observation_time_within_the_same_program():
    program = ("fixture", "acp", "fixture-program-identity")
    denied = NativeObservation("2026-01-01T00:00:10Z", auth="auth_required", program=program)
    for stamp in ("2026-01-01T00:00:09Z", denied.observed_at):
        assert with_newer_auth(denied, NativeObservation(stamp, auth="authenticated", program=program)) is denied
    newer = NativeObservation("2026-01-01T00:00:11Z", auth="authenticated", program=program)
    assert with_newer_auth(denied, newer).auth == "authenticated"
    for program in (None, ("fixture", "acp", None), ("fixture", "acp", "different-program")):
        assert with_newer_auth(denied, replace(newer, program=program)) is denied
    assert with_newer_auth(denied, replace(newer, auth="unknown")) is denied

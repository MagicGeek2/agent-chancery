"""The legacy registration's permission set is the migration baseline."""

import pytest

from chancery.codex_permissions import check_allowed, legacy_allowed_pairs
from chancery.common import ToolError


def test_legacy_codex_permissions_preserve_each_explicit_pair_and_the_implicit_default():
    read_route = ["read-only/untrusted", "read-only/never", "read-only/untrusted"]
    write_route = ["workspace-write/on-request", "workspace-write/never"]
    assert legacy_allowed_pairs() == ["native/native"]
    assert legacy_allowed_pairs(read_route) == ["native/native", "read-only/never", "read-only/untrusted"]
    assert legacy_allowed_pairs(write_route) == [
        "native/native", "workspace-write/never", "workspace-write/on-request",
    ]


def test_legacy_codex_permissions_reject_invalid_values_without_echoing_them():
    with pytest.raises(ValueError, match=r"Invalid --codex-allow-permission value at index 1") as rejected:
        legacy_allowed_pairs(["read-only/never", "synthetic-invalid-value"])
    assert "synthetic-invalid-value" not in str(rejected.value)


def test_legacy_codex_permission_enforcement_does_not_mix_fields_from_approved_pairs():
    settings = {"codex_allow_permission": ["read-only/never", "workspace-write/on-request"]}
    check_allowed(settings, {})
    check_allowed(settings, {"sandbox": "workspace-write", "approval_policy": "on-request"})
    with pytest.raises(ToolError) as denied:
        check_allowed(settings, {"sandbox": "workspace-write", "approval_policy": "never"})
    assert denied.value.code == "permission_not_allowed"
    assert denied.value.details["allowed_permissions"] == [
        "native/native", "read-only/never", "workspace-write/on-request",
    ]
    assert denied.value.details["default_permission"] == "native/native"
    assert "permissions.sandbox and permissions.approval_policy" in denied.value.details["next_step"]

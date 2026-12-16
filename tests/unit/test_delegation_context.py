"""Never inherit an ancestor's worker markers when creating an executor."""

import json
import os
from pathlib import Path

import pytest

from chancery.native import env


@pytest.fixture
def clean(monkeypatch, tmp_path):
    for name in (env.CALLEE_SUBPROCESS, env.DELEGATION_DEPTH, env.PARENT_TASK_ID, env.NESTED_DELEGATION, env.DELEGATION_GRANT):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    return monkeypatch


def test_depth_is_owned_by_the_current_worker(clean):
    root = env.DelegationContext.from_environment()
    assert root == env.DelegationContext(0, None, "allow")
    old = {env.CALLEE_SUBPROCESS: "1", env.DELEGATION_DEPTH: "2", env.PARENT_TASK_ID: "ancestor",
           env.NESTED_DELEGATION: "allow", "CODEX_THREAD_ID": "old", "PATH": "fixed"}
    assert env.clean_child_env(old) == {"PATH": "fixed"}
    for requested in (None, "allow", "deny"):
        first = root.child(same_family=False, max_depth=1, requested=requested)
        assert first == {"delegation_depth": 1, "parent_task_id": None, "same_family": False,
                         "nested_delegation": "deny"}
        assert env.worker_environment("new", first, old) == {
            "PATH": "fixed", env.CALLEE_SUBPROCESS: "1", env.DELEGATION_DEPTH: "1",
            env.PARENT_TASK_ID: "new", env.NESTED_DELEGATION: "deny",
        }
    assert root.child(same_family=True, max_depth=2)["nested_delegation"] == "deny"
    assert root.child(same_family=False, max_depth=2)["nested_delegation"] == "allow"
    marked = root.child(same_family=True, max_depth=2, requested="allow")
    assert root.child(same_family=True, max_depth=2, previous=marked) == marked
    assert root.child(same_family=True, max_depth=1, previous=marked)["nested_delegation"] == "deny"
    for key, value in env.worker_environment("parent", marked, {}).items():
        clean.setenv(key, value)
    child = env.DelegationContext.from_environment()
    assert child == env.DelegationContext(1, "parent", "allow")
    second = child.child(same_family=True, max_depth=2, requested="allow")
    assert second == {"delegation_depth": 2, "parent_task_id": "parent", "same_family": True,
                      "nested_delegation": "deny"}
    follow = root.child(same_family=False, max_depth=3, previous=second)
    assert follow["delegation_depth"] == 2 and follow["nested_delegation"] == "deny"


@pytest.mark.parametrize("depth", [None, "0", "-1", "+1", " 1", "1.0", "4", "9"*1000])
def test_missing_or_invalid_callee_depth_cannot_reset_the_chain(clean, depth):
    clean.setenv(env.CALLEE_SUBPROCESS, "1")
    clean.setenv(env.NESTED_DELEGATION, "allow")
    clean.setenv(env.PARENT_TASK_ID, "parent")
    if depth is not None:
        clean.setenv(env.DELEGATION_DEPTH, depth)
    context = env.DelegationContext.from_environment()
    assert context.depth >= 1 and context.nested_delegation == "deny"


def test_filtered_environment_and_incomplete_markers_are_conservative(clean, tmp_path):
    clean.setenv("TMPDIR", str(tmp_path / "chancery-codex-callee-fixture"))
    assert env.DelegationContext.from_environment() == env.DelegationContext(1, None, "deny")
    clean.setenv("TMPDIR", str(tmp_path))
    clean.setenv(env.PARENT_TASK_ID, "../not-a-parent")
    clean.setenv(env.DELEGATION_DEPTH, "1")
    clean.setenv(env.NESTED_DELEGATION, "allow")
    assert env.DelegationContext.from_environment() == env.DelegationContext(1, None, "deny")
    clean.setenv(env.PARENT_TASK_ID, "parent")
    clean.setenv(env.NESTED_DELEGATION, "ALLOW")
    assert env.DelegationContext.from_environment() == env.DelegationContext(1, "parent", "deny")
    assert os.environ[env.PARENT_TASK_ID] == "parent"


def test_grant_survives_codex_standard_environment_only_and_is_not_inherited(clean, tmp_path):
    from chancery.tasks.delegation_contract import DelegationGrant

    grant = DelegationGrant("worker", None, 1, 2, "lead", str(tmp_path), re_delegate="allow")
    fields = env.worker_environment("task", {"grant": grant.to_dict(), "delegation_depth": 1,
                                              "nested_delegation": "allow"},
                                   {"TMPDIR": str(tmp_path), "NOT_LINEAGE": "private"})
    with env.callee_temp_directory(fields) as directory:
        clean.setenv("TMPDIR", directory)
        assert env.DelegationContext.from_environment() == env.DelegationContext(1, "task", "allow", grant)
        assert "NOT_LINEAGE" not in json.loads((Path(directory) / "lineage.json").read_text())
        assert env.DELEGATION_GRANT not in env.worker_environment("next", {}, fields)
    assert env.DelegationContext.from_environment().nested_delegation == "deny"


@pytest.mark.parametrize("broken", ["null", "{}", "malformed", '{"depth":1}', '["invalid"]'])
def test_invalid_grant_never_restores_write_permission(clean, broken):
    for name, value in ((env.PARENT_TASK_ID, "parent"), (env.DELEGATION_DEPTH, "1"),
                        (env.NESTED_DELEGATION, "allow"), (env.DELEGATION_GRANT, broken)):
        clean.setenv(name, value)
    assert env.DelegationContext.from_environment().nested_delegation == "deny"

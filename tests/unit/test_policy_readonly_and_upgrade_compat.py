"""Verify policy compatibility and error guidance at the state and MCP boundaries."""

from contextlib import closing
from hashlib import sha256
import os
from pathlib import Path
import tomllib

import pytest

from chancery import __version__
from chancery.common import ToolError
from chancery.policy.config import INITIAL_POLICY, InvalidPolicy, parse_policy
from chancery.policy.selection import RouteBinding, resolve_permissions
from chancery.policy.store import inspect_policy, publish_policy, read_file, read_policy_writer_version
from chancery.state.generation import open_state
from chancery.state.modeb_store import ModeBState
from peers import codex_frames
from peers.control import BINARIES


WRITER = "0.5.0"
VERSIONED = f'schema = 1\nwritten_by_version = "{WRITER}"\n'.encode()
READ_ONLY = {"sandbox": "read-only", "approval_policy": "never"}


def test_new_root_allows_explicit_read_only_and_defaults_to_native(tmp_path):
    root = tmp_path / "state"
    with closing(open_state(root)):
        codex = tomllib.loads((root / "policy.toml").read_text())["permissions"]["codex"]
        assert codex == {"allowed": ["native/native", "read-only/never"], "default": "native/native"}
        _, snapshot = inspect_policy(root)
        policy = snapshot.document
        assert policy.permissions["codex"] == parse_policy(INITIAL_POLICY).permissions["codex"]
        assert resolve_permissions(policy, "codex", RouteBinding(), READ_ONLY) == (
            {"permissions.sandbox": "read-only", "permissions.approval_policy": "never"}, "explicit",
        )
        assert resolve_permissions(policy, "codex", RouteBinding())[0] == {
            "permissions.sandbox": "native", "permissions.approval_policy": "native",
        }
        for request, binding in [
            ({"sandbox": "workspace-write", "approval_policy": "never"}, RouteBinding()),
            (READ_ONLY, RouteBinding(codex_pairs=())),
        ]:
            with pytest.raises(ToolError) as refused:
                resolve_permissions(policy, "codex", binding, request)
            assert refused.value.code == "permission_not_allowed"


def test_omitted_permissions_in_an_existing_minimal_policy_keep_the_old_allowlist():
    assert parse_policy(b"schema = 1\n").permissions["codex"].allowed == ("native/native",)


def test_mcp_dispatch_sends_explicit_read_only_to_codex_from_a_new_root(default_lab):
    lab = default_lab
    initialize = codex_frames.initialize_steps()
    initialize[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    sandbox = {"type": "readOnly"}
    steps = codex_frames.completed_steps(text="read-only result")
    finished = steps[-1]["send"]["params"]["turn"]["items"][0]
    lab.peers.plan("codex", [
        *initialize,
        *codex_frames.thread_steps(lab.workspace, params={"sandbox": "read-only", "approvalPolicy": "never"},
                                   settings={"sandbox": sandbox, "approvalPolicy": "never"}),
        *codex_frames.turn_steps(params={"sandboxPolicy": sandbox, "approvalPolicy": "never"}),
        *codex_frames.history_steps(lab.workspace, items={codex_frames.TURN_ID: [[finished]]}),
        *steps,
    ])
    mcp = lab.serve("--codex-binary", BINARIES["codex"])
    receipt = mcp.dispatch("codex", permissions=READ_ONLY)
    assert receipt.get("status") == "accepted", receipt
    head = mcp.call("wait", task_id=receipt["task_id"], seconds=3)
    assert head["final"] and head["business_outcome"] == "succeeded", head
    assert mcp.close() == 0


@pytest.mark.parametrize(("section", "field"), [
    (b"foo = 1\n", "foo"),
    (b"[delegation]\nfoo = 1\n", "delegation.foo"),
    (b"[delegation]\nallow = [{provider = 'codex', foo = 1}]\n", "delegation.allow[0].foo"),
    (b"[permissions.codex]\nfoo = 1\n", "permissions.codex.foo"),
    (b"[routes.reviewer.permissions.codex]\nfoo = 1\n", "routes.reviewer.permissions.codex.foo"),
])
def test_strict_policy_reports_the_unknown_path_and_writer(section, field):
    with pytest.raises(InvalidPolicy, match="unknown field") as rejected:
        parse_policy(VERSIONED + section)
    assert rejected.value.details == {"unknown_fields": [field], "written_by_version": WRITER}
    assert field in str(rejected.value)


@pytest.mark.parametrize("metadata", [b"written_by_version = 500\n", b"extensions = []\n"])
def test_policy_metadata_requires_the_declared_types(metadata):
    with pytest.raises(InvalidPolicy):
        parse_policy(b"schema = 1\n" + metadata)


def test_policy_version_probe_ignores_unavailable_and_unsafe_files(tmp_path):
    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    policy = root / "policy.toml"
    assert read_policy_writer_version(root) is None
    policy.write_bytes(VERSIONED)
    policy.chmod(0o644)
    assert read_policy_writer_version(root) is None
    policy.chmod(0o600)
    policy.write_bytes(b"\xff")
    assert read_policy_writer_version(root) is None


def _stage(install, version):
    directory = install / "releases" / version / "bin"
    directory.mkdir(parents=True)
    for name in ("chancery", "python"):
        executable = directory / name
        executable.write_text("#!/bin/sh\nexit 99\n")
        executable.chmod(0o700)


def _wire_error_has_reconnect(error, code, *, installed=None, written=None):
    assert error["code"] == code
    assert error["running_version"] == __version__
    assert error.get("installed_version") == installed
    assert error.get("written_by_version") == written
    assert __version__ in error["message"]
    assert "reconnect the mcp session" in error["message"].lower()
    assert not error["this_call_may_have_sent"]


def test_live_stdio_reports_install_pointer_drift_without_restarting(default_lab):
    lab = default_lab
    install = lab.directory / "install"
    _stage(install, __version__)
    _stage(install, WRITER)
    pointer = install / "current"
    pointer.symlink_to(f"releases/{__version__}")
    mcp = lab.serve(env={"CHANCERY_INSTALL_DIR": str(install)})

    same = mcp.call("future_tool")
    assert same["code"] == "unknown_tool" and "version_drift" not in same
    assert "reconnect" not in same["message"].lower()
    next_pointer = install / "next"
    next_pointer.symlink_to(f"releases/{WRITER}")
    os.replace(next_pointer, pointer)

    for error, code in [(mcp.call("future_tool"), "unknown_tool"),
                        (mcp.call("info", future_field=True), "invalid_params")]:
        _wire_error_has_reconnect(error, code, installed=WRITER)
        assert error["version_drift"] is True
        assert f"installed version {WRITER}" in error["message"]

    # Publish an informational extension while the existing connection is open.
    with ModeBState.open(lab.root) as state:
        original = read_file(lab.root)
        compatible = original.data.replace(b"schema = 1\n", VERSIONED, 1) + b"""
[extensions.future]
display = { format = 2 }
[extensions.permissions.codex]
allowed = ["danger-full-access/never"]
"""
        new = publish_policy(state, compatible, expected_revision=original.revision, source="policy_edit")
        assert read_file(lab.root).data == compatible
        assert new.document == parse_policy(original.data)
        assert mcp.call("info", section="policy")["revision"] == new.revision
        both = mcp.call("info", future_field=True)
        _wire_error_has_reconnect(both, "invalid_params", installed=WRITER, written=WRITER)
        assert both["field"] == "future_field" and both["reason"] == "unknown_field"

        # Model a newer writer publishing a core key unknown to the live process.
        incompatible = compatible + b"\n[delegation]\nfoo = true\n"
        (lab.root / "policy.toml").write_bytes(incompatible)
        revision = sha256(incompatible).hexdigest()
        with state.write() as tx:
            tx.put_meta("policy", "current", {"v": 1, "revision": revision, "sha256": revision})

    for error in (mcp.dispatch("kimi"), mcp.call("info", section="policy")):
        _wire_error_has_reconnect(error, "policy_unavailable", installed=WRITER, written=WRITER)
        assert error["version_drift"] is True and error["reason"] == "policy_invalid"
        assert error["unknown_fields"] == ["delegation.foo"]
        assert "delegation.foo" in error["message"] and f"policy written by version {WRITER}" in error["message"]
    assert not lab.peers.events("kimi")
    assert mcp.close() == 0


def test_stdio_guidance_uses_policy_writer_when_install_is_unreadable(lab):
    install = lab.directory / "install"
    install.mkdir()
    (install / "current").write_text("not a managed pointer")
    mcp = lab.serve(env={"CHANCERY_INSTALL_DIR": str(install)})
    unknown = mcp.call("future_tool")
    _wire_error_has_reconnect(unknown, "unknown_tool")
    assert unknown["version_drift"] is None
    def write_unrecognized_policy(data):
        (lab.root / "policy.toml").write_bytes(data)
        revision = sha256(data).hexdigest()
        with open_state(lab.root) as state, state.write() as tx:
            tx.put_meta("policy", "current", {"v": 1, "revision": revision, "sha256": revision})

    write_unrecognized_policy(VERSIONED + b"[delegation]\nfoo = true\n")
    error = mcp.dispatch("kimi")
    _wire_error_has_reconnect(error, "policy_unavailable", written=WRITER)
    assert error["reason"] == "policy_invalid" and error["version_drift"] is True
    assert error["unknown_fields"] == ["delegation.foo"]
    write_unrecognized_policy(b"schema = 1\n[delegation]\nfoo = true\n")
    unknown_writer = mcp.call("info", section="policy")
    assert unknown_writer["code"] == "policy_unavailable" and "version_drift" not in unknown_writer
    assert "reconnect" not in unknown_writer["message"].lower()
    write_unrecognized_policy(b"invalid TOML [")
    invalid = mcp.call("info", section="policy")
    assert invalid["reason"] == "policy_invalid" and "running_version" not in invalid
    assert mcp.close() == 0


def test_review_skill_describes_the_managed_entry_and_sandbox_requirement():
    skill = Path(__file__).resolve().parents[2] / "resources/skills/chancery-review/SKILL.md"
    document = skill.read_text()
    for text in ('info(section="installation")', "installation_command.command", "绝对路径", "沙箱外执行",
                 "'<CHANCERY_BIN>' review"):
        assert text in document

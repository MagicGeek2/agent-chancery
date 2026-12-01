import pytest

from chancery.agents.project import ProjectError, legacy_permission_sets, serve_settings
from chancery.codex_permissions import PERMISSION_PAIRS, check_allowed
from chancery.common import ToolError


def test_legacy_routes_preserve_repeat_flags_and_implicit_permissions():
    claude = {
        "command": "./bin/chancery",
        "args": ["serve", "--state-dir", "./state", "--caller-family", "claude",
                 "--codex-allow-permission", "read-only/never",
                 "--codex-allow-permission", "workspace-write/never",
                 "--codex-allow-permission", "read-only/never",
                 "--kimi-permission-mode", "auto", "--dsh-permission-policy", "reject"],
    }
    codex = {
        "command": "./bin/python3",
        "args": ["-I", "-B", "-m", "chancery.cli", "serve", "--state-dir", "./state", "--caller-family", "codex"],
    }
    a, b = (legacy_permission_sets(entry) for entry in (claude, codex))
    assert a["declared"]["codex"] == ("read-only/never", "workspace-write/never", "read-only/never")
    assert a["effective"] == {
        "codex": ("native/native", "read-only/never", "workspace-write/never"), "kimi": ("auto",), "dsh": ("reject",),
    }
    assert b["declared"] == {"codex": (), "kimi": (), "dsh": ()}
    assert b["effective"] == {"codex": ("native/native",), "kimi": ("yolo",), "dsh": ("auto-approve",)}
    assert serve_settings(claude)["codex_allow_permission"] == "read-only/never"
    for route in (a, b):
        observed = set()
        for pair in PERMISSION_PAIRS:
            sandbox, approval = pair.split("/")
            try:
                check_allowed({"codex_allow_permission": route["declared"]["codex"]},
                              {"sandbox": sandbox, "approval_policy": approval})
            except ToolError:
                continue
            observed.add(pair)
        assert observed == set(route["effective"]["codex"])


@pytest.mark.parametrize("command,args", [
    ("./custom-launcher", ["serve", "--state-dir", "./state"]),
    ("./chancery", ["serve", "--codex-allow-permission", "missing/never"]),
    ("./chancery", ["serve", "--kimi-permission-mode"]),
])
def test_legacy_import_rejects_unrecognized_inputs(command, args):
    with pytest.raises(ProjectError):
        legacy_permission_sets({"command": command, "args": args})

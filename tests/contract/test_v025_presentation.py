"""§5 and §8: connection greeting, decision guidance, and permission pages."""

from contextlib import closing
import json
from pathlib import Path
import sys

import pytest

from chancery.agents.probe import Probe, record_probes
from chancery.agents.routes import FAMILIES, path_failure, resolve_routes
from chancery.common import utc_now
from chancery.state import State
from tests.contract.mcp_cases import refused
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v024_codex_callbacks import callbacks, pending_callback
from tests.contract.test_v025_inventory import available, inventory, programs
from tests.contract.v024_cases import CLIENTS, connect
from tests.contract.v024_codex_cases import begin_codex, opening
from tests.contract.v025_cases import cli_ok, discover, packaged_skill
from tests.fixtures.v025_program import VERSIONS
from tests.peers.codex_frames import turn_steps


def greeting(mcp):
    value = mcp.greeting["instructions"]
    assert isinstance(value, str) and len(value) <= 1200
    return value


def _complete_inventory(lab, programs, *, codex_auth="configured"):
    # Give the presentation tests explicit terminal observations. Native
    # authentication commands are covered by the inventory contract tests.
    routes = resolve_routes({f"{family}_binary": str(programs.paths[family]) for family in FAMILIES},
                            source="cli_env", env=lab.env | programs.env, cwd=lab.cwd)
    auth = {"claude": "logged_in", "codex": codex_auth, "dsh": "unknown", "kimi": "logged_in"}
    probes = {}
    for family, route in routes.items():
        error = path_failure(route.path)
        probes[family] = Probe(None, error, None) if error else Probe(VERSIONS[family], "ok", {"status": auth[family]})
    with closing(State(lab.root)) as state:
        record_probes(state, routes, probes, utc_now(), source="cli_probe")


def _dsh_startup(lab, programs, *, timed_out):
    path = programs.paths["dsh"]
    if timed_out:
        path.write_text(f"#!{sys.executable} -S\nimport signal\nsignal.pause()\n", encoding="utf-8")
        return {}
    # Deliver the timely subprocess result at the probe boundary so the test
    # never assumes that the host can schedule DSH within the service budget.
    return _child_patch(lab, f"""
from subprocess import CompletedProcess
from chancery.agents import probe

real_run = probe._bounded_run
def run(argv, env, deadline, limit, *, cwd=None):
    if argv == [{str(path)!r}, "--version"]:
        return CompletedProcess(argv, 0, {VERSIONS['dsh'].encode()!r}, b"")
    return real_run(argv, env, deadline, limit, cwd=cwd)
probe._bounded_run = run
""")


def test_unknown_caller_with_inventory_can_read_candidate_identity_hint(lab, programs):
    _complete_inventory(lab, programs)
    mcp = lab.serve(*programs.flags, env=programs.env)
    note = greeting(mcp)
    assert "--caller-family" in note and "原生" in note
    assert "--caller-family" in json.dumps(mcp.call("info"), ensure_ascii=False)


def test_conflicting_caller_gets_fix_and_cannot_write(lab, programs):
    _complete_inventory(lab, programs)
    mcp = lab.serve("--caller-family", "claude", *programs.flags, env=programs.env,
                    client_name=CLIENTS["codex"]["clientInfo"]["name"])
    note = greeting(mcp)
    assert "--caller-family" in note and ("冲突" in note or "conflict" in note.lower())
    assert mcp.call("tasks")["tasks"] == []
    refused(mcp.dispatch("kimi"), "caller_identity_conflict")
    assert not lab.peers.events("kimi")


def test_empty_candidate_list_is_explained(lab, programs):
    for family in ("codex", "dsh"):
        programs.paths[family].chmod(0o600)
    _complete_inventory(lab, programs)
    mcp = programs.service(lab, caller="kimi")
    assert inventory(mcp)["inventory_present"] and not available(mcp)
    note = greeting(mcp)
    assert ("无" in note or "没有" in note) and ("候选" in note or "可选" in note)
    assert "setup" in note


@pytest.mark.parametrize("startup_timeout", [False, True], ids=["timely", "timeout"])
def test_greeting_keeps_three_candidates_and_freezes_until_reconnect(lab, programs, startup_timeout):
    _complete_inventory(lab, programs)
    initial = programs.service(lab)
    for row in inventory(initial)["entries"]:
        if row["family"] != "claude":
            value = {"kimi": "双语", "dsh": "表格", "codex": "代码"}[row["family"]] * 100
            cli_ok(lab, "agents", "note", "--state-dir", lab.root,
                   "--entry", row["entry_id"], "--set", value)
            cli_ok(lab, "agents", "alias", "--state-dir", lab.root,
                   "--entry", row["entry_id"], "--set", "synthetic-private-agent-alias")
    assert initial.close() == 0
    overrides = _dsh_startup(lab, programs, timed_out=startup_timeout)
    client = programs.service(lab, overrides=overrides)
    candidates = client.call("info")["candidates"]
    assert {row["family"] for row in candidates} == {"kimi", "dsh", "codex"}
    dsh, = [row for row in candidates if row["family"] == "dsh"]
    assert dsh["auth"] == {"status": "unknown", "stale": False}
    assert dsh.get("startup_probe_timed_out", False) is startup_timeout
    note = greeting(client)
    prefix = note[:512]
    for row in candidates:
        assert row["display_name"] in prefix and row["family"] in prefix
    assert "unknown" in prefix or "未知" in prefix
    dsh_line, = [line for line in prefix.splitlines() if dsh["display_name"] in line]
    assert ("启动探测超时" in dsh_line) is startup_timeout
    assert all(value in note for value in ("info", "dispatch", "wait", "result"))
    assert str(programs.original_home) not in note and str(programs.directory) not in note
    assert "synthetic-private-agent-alias" not in note
    _complete_inventory(lab, programs, codex_auth="logged_out")
    assert "codex" not in available(client)
    duplicate = client.request("initialize", CLIENTS["codex"])["result"]
    assert duplicate["instructions"] == note
    newer = programs.service(lab, overrides=overrides)
    assert greeting(newer) != note and "codex" not in available(newer)


@pytest.mark.parametrize("provider", ("codex", "claude", "fictional-program"))
def test_unavailable_target_never_expands_provider_enum_and_errors_include_alternatives(lab, programs, provider):
    _complete_inventory(lab, programs, codex_auth="logged_out")
    mcp = programs.service(lab)
    tool = discover(mcp, "dispatch")
    assert set(tool["inputSchema"]["properties"]["provider"]["enum"]) == {"kimi", "dsh", "codex"}
    result = mcp.dispatch(provider, key="unavailable")
    assert result["code"] and not result["this_call_may_have_sent"], result
    assert "kimi" in json.dumps(result) and "dsh" in json.dumps(result), result
    assert not mcp.call("tasks")["tasks"]


def test_tool_and_skill_guidance_includes_scope_and_old_turn_lookup(lab):
    mcp = connect(lab)
    descriptions = {name: discover(mcp, name)["description"] for name in ("info", "dispatch", "status", "cancel")}
    assert "候选" in descriptions["info"]
    assert "同类" in descriptions["dispatch"] and "权限" in descriptions["dispatch"]
    assert "轮" in descriptions["status"] and "轮" in descriptions["cancel"]
    assert any(term in descriptions["status"] for term in ("阶段", "开工", "终态"))
    assert any(term in descriptions["cancel"] for term in ("副作用", "发出", "回读", "核对"))
    script = packaged_skill().read_text(encoding="utf-8")
    description = script.splitlines()[2].removeprefix("description: ")
    assert len(description) <= 117  # 1.5 times the previous 78 characters.
    assert "分工或点名涉及外部" in description and "另一家独立意见" in description
    assert "多份材料逐项对照" in description
    assert "委派 Kimi Code、DeepSeek Harness 或 Codex" in description
    assert "只改写单句且项目未安排独立核对时" in description
    assert "按整项交付和项目约定判断分工。只需改写单句，且项目未安排独立核对时，自己完成。" in script
    assert "分组" in script and "原生子代理" in script
    third = script.split("\n3.", 1)[1].split("\n\n", 1)[0]
    assert all(token in third for token in ("final=false", "result", "wait"))
    assert "首页" in third and ("快照" in third or "首次" in third)


def test_codex_permission_reference_and_each_page_share_original_write_evidence(lab):
    events, _ = callbacks(lab, "command")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *events, {"gate": "permission-held"},
    ])
    mcp = connect(lab, codex=True)
    original, _ = begin_codex(mcp, lab)
    head, permission = pending_callback(mcp, original, "item/commandExecution/requestApproval")
    request = {"task_id": original["task_id"], "request_id": permission["request_id"]}
    fields = ("acceptance", "write_status", "native_prompt_send_unknown")
    pointer = mcp.call("result", **request)
    page1 = mcp.call("result", **request, offset=0, limit=7)
    assert not page1["eof"]
    page2 = mcp.call("result", **request, offset=page1["next_offset"], limit=7,
                     snapshot_sha256=page1["snapshot_sha256"])
    for value in (pointer, page1, page2):
        assert set(fields) <= value.keys(), f"permission detail omits original write evidence: {value.keys()}"
        assert {key: value[key] for key in fields} == {key: head[key] for key in fields}
        assert (value["operation_id"], value["turn_id"]) == (head["operation_id"], head["turn_id"])
    assert pointer["snapshot_ref"]["sha256"] == page1["snapshot_sha256"] == page2["snapshot_sha256"]
    lab.peers.release("codex", "permission-held")


def test_user_docs_include_delegation_and_upgrade_contracts():
    root = Path(__file__).resolve().parents[2]
    setup = root / "docs/agent-setup.md"
    assert setup.is_file(), "missing the v0.2.5 Agent setup guide"
    usage, onboarding = (root / "docs/usage.md").read_text(encoding="utf-8"), setup.read_text(encoding="utf-8")
    assert "让调用方主动分工" in usage and "示例" in usage
    for document in (usage, onboarding):
        assert "v0.2.4" in document and "回滚" in document
        assert "backup" in document and "verify" in document

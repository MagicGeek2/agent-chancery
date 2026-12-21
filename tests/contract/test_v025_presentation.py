"""§5 and §8: connection greeting, decision guidance, and permission pages."""

from contextlib import closing
import json
from pathlib import Path
import sys

import pytest

from chancery.agents.probe import Probe, record_probes
from chancery.agents.routes import FAMILIES, path_failure, resolve_routes
from chancery.common import utc_now
from chancery.state.generation import open_state
from tests.contract.mcp_cases import refused
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v024_codex_callbacks import callbacks
from tests.contract.test_v025_inventory import available, inventory, programs
from tests.contract.v024_cases import CLIENTS, connect
from tests.contract.v024_codex_cases import begin_codex, codex_head, opening
from tests.contract.v025_cases import cli_ok, discover, packaged_skill
from tests.fixtures.v025_program import VERSIONS
from tests.peers.codex_frames import turn_steps


def greeting(mcp):
    value = mcp.greeting["instructions"]
    assert isinstance(value, str) and len(value) <= 1200
    return value


def _complete_inventory(lab, programs):
    # Give the presentation tests explicit terminal observations. Native
    # authentication commands are covered by the inventory contract tests.
    routes = resolve_routes({f"{family}_binary": str(programs.paths[family]) for family in FAMILIES},
                            source="cli_env", env=lab.env | programs.env, cwd=lab.cwd)
    auth = {"claude": "logged_in", "codex": "configured", "dsh": "unknown", "kimi": "logged_in"}
    probes = {}
    for family, route in routes.items():
        error = path_failure(route.path)
        probes[family] = Probe(None, error, None) if error else Probe(VERSIONS[family], "ok", {"status": auth[family]})
    with closing(open_state(lab.root)) as state:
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
    markers = {"kimi": "双语", "dsh": "表格", "codex": "代码"}
    for row in inventory(initial)["entries"]:
        if row["family"] in markers:
            value = markers[row["family"]] * 100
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
    auth_labels = {"configured": " · 认证已配置，尚未验证", "unknown": " · 认证未知"}
    for row in candidates:
        name = f'{row["display_name"]}（{row["family"]}）'
        [line] = [line for line in prefix.splitlines() if line.startswith(name)]
        qualification = auth_labels.get(row["auth"]["status"], "")
        if row.get("startup_probe_timed_out"):
            qualification += " · 启动探测超时"
        assert line.split("。", 1)[0] == name + qualification
    assert all(value in note for value in ("info", "dispatch", "notification.read", "result"))
    assert str(programs.original_home) not in note and str(programs.directory) not in note
    assert "synthetic-private-agent-alias" not in note
    programs.paths["codex"].chmod(0o600)
    _complete_inventory(lab, programs)
    assert "codex" not in available(client)
    duplicate = client.request("initialize", CLIENTS["codex"])["result"]
    assert duplicate["instructions"] == note
    newer = programs.service(lab, overrides=overrides)
    assert greeting(newer) != note and "codex" not in available(newer)


@pytest.mark.parametrize("provider", ("codex", "claude", "fictional-program"))
def test_unavailable_target_never_expands_provider_enum_and_errors_include_alternatives(lab, programs, provider):
    programs.paths["codex"].chmod(0o600)
    _complete_inventory(lab, programs)
    mcp = programs.service(lab)
    tool = discover(mcp, "dispatch")
    assert set(tool["inputSchema"]["properties"]["provider"]["enum"]) == {"kimi", "dsh", "codex", "agy", "grok", "auto"}
    result = mcp.dispatch(provider, key="unavailable")
    refused(result, "provider_unavailable" if provider == "codex" else "invalid_params")
    assert "kimi" in json.dumps(result) and "dsh" in json.dumps(result), result
    assert not mcp.call("tasks")["tasks"]


def test_tool_and_skill_guidance_includes_scope_and_old_turn_lookup(lab):
    mcp = connect(lab)
    guidance = {
        "info": ("agents", "可用组合", "排除原因", "policy", "默认权限"),
        "dispatch": ("同类", "原生子代理", "request_key", "sandbox", "approval_policy"),
        "tasks": ("scope=mine",),
        "status": ("operation_id", "turn_id", "native_start_evidence", "prompt_terminal"),
        "cancel": ("status", "目标轮", "delivery", "native_stop_confirmed"),
        "result": ("原轮", "快照摘要", "next_offset", "eof"),
    }
    for name, terms in guidance.items():
        description = discover(mcp, name)["description"]
        assert all(term in description for term in terms), (name, description)

    skill = packaged_skill()
    script = skill.read_text(encoding="utf-8")
    description = script.splitlines()[2].removeprefix("description: ")
    assert len(description) <= 117  # 1.5 times the previous 78 characters.
    assert all(term in description for term in (
        "点名", "另一位独立复核", "多份材料逐项核对", "list_delegates", "查本连接",
        "只改写单句", "项目未安排独立核对", "自己完成", "宿主内复核", "原生子代理",
    ))
    assert all(term in script for term in ("整项交付", "分享权限", "等确认再派", "原生子代理"))
    assert 'info(section="agents")' in script
    reference = "references/operation-details.md"
    assert f"({reference})" in script
    operations = (skill.parent / reference).read_text(encoding="utf-8")
    assert all(term in operations for term in ("wait(tasks=", "final=false"))
    assert all(term in operations for term in ("answer_attribution", "native_record_ref", "turn_id", "offset=0"))
    orchestration = "references/orchestration.md"
    assert f"({orchestration})" in script
    assert (skill.parent / orchestration).is_file()


def test_codex_permission_reference_and_each_page_share_original_write_evidence(lab):
    events, _ = callbacks(lab, "command")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *events, {"gate": "permission-held"},
    ])
    mcp = connect(lab, codex=True)
    original, _ = begin_codex(mcp, lab)
    head = codex_head(mcp, original, lambda row: any(
        request["method"] == "item/commandExecution/requestApproval" for request in row["pending_requests"]
    ))
    [permission] = head["pending_requests"]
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
    assert pointer["source_snapshot_sha256"] == page1["snapshot_sha256"] == page2["snapshot_sha256"]
    lab.peers.release("codex", "permission-held")


def test_user_docs_include_delegation_and_backup_contracts():
    root = Path(__file__).resolve().parents[2]
    setup = root / "docs/agent-setup.md"
    assert setup.is_file()
    usage, onboarding = (root / "docs/usage.md").read_text(encoding="utf-8"), setup.read_text(encoding="utf-8")
    assert "让调用方主动分工" in usage and "示例" in usage
    for document in (usage, onboarding):
        assert "mode-b/1" in document
        assert "backup" in document and "verify" in document

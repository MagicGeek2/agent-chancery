import pytest

from chancery.api.identity import CallerIdentity
from chancery.api.instructions import connection_instructions
from chancery.api.schema import INSTRUCTIONS


CODEX = CallerIdentity.resolve(None, {"name": "codex-mcp-client"})
CLAUDE = CallerIdentity.resolve(None, {"name": "claude-code"})
UNKNOWN = CallerIdentity.resolve(None, {"name": "test-client"})
CONFLICT = CallerIdentity.resolve("codex", {"name": "claude-code"})


def candidate(family, display_name, status, *, stale=False, capability=""):
    return {
        "family": family, "display_name": display_name,
        "auth": {"status": status, "stale": stale},
        "capability_summary": [
            {"text": capability, "source": "user"},
            {"text": "private-unapproved-description", "source": "profile"},
        ],
        "cc_switch": {"name": "private-card-sentinel"},
        "alias": "private-alias-sentinel",
        "home": "/example/private-home-sentinel",
    }


def selection(*candidates, **unavailable):
    keys = {"model_configuration_unknown": "default_reason", "program_missing": "program_reason",
            "not_executable": "program_reason"}
    return {"candidates": candidates, "unavailable": unavailable,
            "route_facts": {provider: {keys.get(reason, "blocker"): reason} for provider, reason in unavailable.items()}}


@pytest.mark.parametrize("caller", [CODEX, CLAUDE, UNKNOWN, CONFLICT])
def test_no_inventory_exposes_the_read_only_selection_entry(caller):
    note = connection_instructions(caller, None)
    assert note == INSTRUCTIONS
    assert note.startswith("点名、需要另一位独立复核")
    assert "list_delegates" in note and "可验收的工件" in note
    assert "没有库存清单" in note
    assert 'info(section="agents", provider=...)' in note
    assert 'section="configuration"' in note


def test_unknown_and_conflicting_identity_have_distinct_instructions():
    routed = selection(candidate("kimi", "Kimi Code", "unknown"))
    unknown = connection_instructions(UNKNOWN, routed)
    conflict = connection_instructions(CONFLICT, routed)
    assert "身份未识别，同类 Agent 请用原生子代理，可用 --caller-family 补齐。" in unknown
    assert "Kimi Code（kimi） · 认证未知" in unknown
    assert "调用方身份冲突" in conflict and "--caller-family" in conflict
    assert "写入会被拒绝" in conflict and "Kimi Code" not in conflict


def test_empty_inventory_explains_why_candidates_are_unavailable():
    empty = connection_instructions(CODEX, selection(codex="same_family", dsh="not_executable"))
    block = empty.split("\n\n")[1]
    assert "当前没有省参候选" in block
    assert "codex 与调用方同类" in block
    assert "dsh 程序不可执行" in block and "chancery setup" in block


def test_unavailable_program_is_explained_with_other_candidates_available():
    routed = selection(candidate("kimi", "Kimi Code", "unknown"), dsh="program_missing")
    block = connection_instructions(CODEX, routed).split("\n\n")[1]
    assert "Kimi Code（kimi）" in block
    assert "dsh 服务找不到程序" in block and "chancery setup" in block


def test_long_public_descriptions_cannot_displace_names_and_qualifications():
    candidates = [
        candidate("codex", "Codex", "configured", capability="整理多份独立材料。" * 25),
        candidate("kimi", "Kimi Code", "unknown", capability="逐项核对合成稿件的来源。" * 18),
        candidate("dsh", "DeepSeek Harness", "unknown", stale=True, capability="核对约束和输出。" * 25),
    ]
    instructions = connection_instructions(CLAUDE, selection(*candidates, claude="caller_only"))
    rules, block, operation = instructions.split("\n\n")
    assert len(instructions) <= 1200 and (block + "\n\n") in instructions[:512]
    assert len(block.splitlines()) == 5
    assert "Codex（codex） · 认证已配置，尚未验证" in block
    assert "Kimi Code（kimi） · 认证未知" in block
    assert "DeepSeek Harness（dsh） · 认证待刷新" in block
    assert "…" in block and "private-" not in instructions
    assert (rules, operation) == tuple(INSTRUCTIONS.split("\n\n")[index] for index in (0, 2))
    assert "用户指定" in rules and "协调成本" in rules
    assert "只改写单句且项目未安排独立核对时自己完成。" in rules


@pytest.mark.parametrize("with_candidates", [False, True])
def test_unknown_default_is_explained_separately_from_hard_exclusions(with_candidates):
    candidates = [candidate("kimi", "Kimi Code", "unknown")] if with_candidates else []
    note = connection_instructions(CLAUDE, selection(*candidates, codex="model_configuration_unknown",
                                                      dsh="denied_by_policy", claude="caller_only"))
    block = note.split("\n\n")[1]
    assert len(note) <= 1200
    assert "按默认配置派发" in block
    assert "codex 的省参首派缺少可确认的默认模型配置" in block
    assert "显式选获准组合" in block and 'info(section="agents", provider="codex")' in block
    assert "暂不可委派 dsh 策略明确禁止" in block
    assert "暂不可委派 codex" not in block


def test_configuration_read_requires_the_original_turn_and_uses_public_result_arguments():
    from chancery.api.schema import TOOLS
    from chancery.guide import (
        CONFIGURATION_BINDING_FIELDS, CONFIGURATION_EVIDENCE_REQUIREMENTS, CONFIGURATION_FIELD_PATH,
        CONFIGURATION_STEP_PATH, configuration_result_args,
    )

    reference = dict(task_id="task-1", operation_id="op-2", turn_id="turn-3")
    args = configuration_result_args(reference)
    assert args == {"task_id": "task-1", "turn_id": "turn-3", "section": "configuration"}
    [result] = [tool for tool in TOOLS if tool["name"] == "result"]
    assert args.keys() <= result["inputSchema"]["properties"].keys()
    for key in CONFIGURATION_BINDING_FIELDS:
        assert configuration_result_args({**reference, key: None}) is None
        assert key in CONFIGURATION_EVIDENCE_REQUIREMENTS
    assert CONFIGURATION_FIELD_PATH == "turn_configuration.effective.fields.<字段>"
    assert CONFIGURATION_STEP_PATH == "turn_configuration.effective.steps[]"
    for term in (CONFIGURATION_FIELD_PATH, CONFIGURATION_STEP_PATH, "step_ref", "level、value、source", "unknown"):
        assert term in CONFIGURATION_EVIDENCE_REQUIREMENTS


def test_greeting_budget_keeps_all_candidate_names_when_probes_report_multiple_timeouts():
    from chancery.agents.routes import DISPLAY_NAMES

    candidates = [
        candidate(family, DISPLAY_NAMES[family], "configured") for family in ("codex", "kimi", "dsh", "agy")
    ]
    for row in candidates:
        row["auth"]["probe_timed_out"] = True
        row.update(startup_probe_timed_out=True, version_probe_timed_out=True)
    note = connection_instructions(UNKNOWN, selection(*candidates, claude="caller_only"))
    assert len(note) <= 1200
    assert note.split("\n\n")[0].startswith("点名")
    for row in candidates:
        assert f'{row["display_name"]}（{row["family"]}） · 认证已配置，尚未验证' in note[:512]
    assert "查 list_delegates 取完整缺项及候选依据" in note

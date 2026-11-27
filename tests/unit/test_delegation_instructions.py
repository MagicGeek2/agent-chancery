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
    return {"candidates": candidates, "unavailable": unavailable}


@pytest.mark.parametrize("caller", [CODEX, CLAUDE, UNKNOWN, CONFLICT])
def test_no_inventory_retains_old_instructions(caller):
    assert connection_instructions(caller, None) == INSTRUCTIONS


def test_unknown_and_conflicting_identity_have_distinct_instructions():
    routed = selection(candidate("kimi", "Kimi Code", "unknown"))
    unknown = connection_instructions(UNKNOWN, routed)
    conflict = connection_instructions(CONFLICT, routed)
    assert unknown.startswith("身份未识别，同类 Agent 请用原生子代理，可用 --caller-family 补齐。")
    assert "Kimi Code（kimi） · 认证未知" in unknown
    assert conflict.startswith("调用方身份冲突") and "--caller-family" in conflict
    assert "写入会被拒绝" in conflict and "Kimi Code" not in conflict


def test_empty_inventory_explains_why_candidates_are_unavailable():
    empty = connection_instructions(CODEX, selection(codex="same_family", dsh="not_executable"))
    block = empty.split("\n\n", 1)[0]
    assert "当前没有可委派的外部 Agent" in block
    assert "codex 与调用方同类" in block
    assert "dsh 程序不可执行" in block and "chancery setup" in block


def test_unavailable_program_is_explained_with_other_candidates_available():
    routed = selection(candidate("kimi", "Kimi Code", "unknown"), dsh="program_missing")
    block = connection_instructions(CODEX, routed).split("\n\n", 1)[0]
    assert "Kimi Code（kimi）" in block
    assert "dsh 服务找不到程序" in block and "chancery setup" in block


def test_long_public_descriptions_cannot_displace_names_and_qualifications():
    candidates = [
        candidate("codex", "Codex", "configured", capability="整理多份独立材料。" * 25),
        candidate("kimi", "Kimi Code", "unknown", capability="逐项核对合成稿件的来源。" * 18),
        candidate("dsh", "DeepSeek Harness", "unknown", stale=True, capability="核对约束和输出。" * 25),
    ]
    instructions = connection_instructions(CLAUDE, selection(*candidates, claude="caller_only"))
    block, rules, operation = instructions.split("\n\n")
    assert len(instructions) <= 1200 and (block + "\n\n") in instructions[:512]
    assert len(block.splitlines()) == 5
    assert "Codex（codex） · 认证已配置，尚未验证" in block
    assert "Kimi Code（kimi） · 认证未知" in block
    assert "DeepSeek Harness（dsh） · 认证待刷新" in block
    assert "…" in block and "private-" not in instructions
    assert "用户指定" in rules and operation == INSTRUCTIONS
    assert rules.endswith("按整项交付和项目约定判断分工。只需改写单句，且项目未安排独立核对时，自己完成。")

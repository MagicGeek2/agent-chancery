"""Render the routed Agent candidates in a connection's MCP greeting."""

from .schema import INSTRUCTIONS


UNKNOWN_CALLER = "身份未识别，同类 Agent 请用原生子代理，可用 --caller-family 补齐。"
CONFLICTING_CALLER = "调用方身份冲突，请核对 --caller-family 和客户端身份。当前连接可读取，写入会被拒绝。"
DELEGATION_RULES = (
    "回答有哪些外部 Agent 时，逐一说明候选能接的工作和主要限制。"
    "选择人选、解释不可用或需要更新后的观察时查 info。优先尊重用户指定和材料分享范围。"
    "同类走宿主的原生子代理，Claude Code 只作调用方。"
    "按整项交付和项目约定判断分工。只需改写单句，且项目未安排独立核对时，自己完成。"
)
AUTH_QUALIFICATIONS = {
    "unknown": "认证未知",
    "configured": "认证已配置，尚未验证",
}
PROTOCOL_LIMITS = {
    "codex": "需原生分页历史",
    "kimi": "auto 模式关闭结构化提问",
    "dsh": "权限由服务策略处理",
}
UNAVAILABLE_REASONS = {
    "caller_only": "只作调用方",
    "program_missing": "服务找不到程序",
    "not_executable": "程序不可执行",
    "probe_pending": "程序待确认",
    "logged_out": "尚未登录",
    "same_family": "与调用方同类",
}
PROGRAM_FAILURES = frozenset({"program_missing", "not_executable"})


def connection_instructions(caller, selection):
    if selection is None:
        return INSTRUCTIONS
    if caller.source == "conflict":
        return f"{CONFLICTING_CALLER}\n{INSTRUCTIONS}"
    identity_hint = [UNKNOWN_CALLER] if caller.family == "unknown" else []
    candidates = selection["candidates"]
    unavailable = selection["unavailable"]

    heading = "当前连接的外部 Agent 候选" if candidates else "当前没有可委派的外部 Agent。"
    qualifications = []
    capabilities = []
    for candidate in candidates:
        family = candidate["family"]
        label = f'{candidate["display_name"]}（{family}）'
        observation = candidate["auth"]
        auth = "认证待刷新" if observation.get("stale") else AUTH_QUALIFICATIONS.get(observation["status"])
        if auth:
            label += f" · {auth}"
        if observation.get("probe_timed_out"):
            label += " · 认证探测超时"
        if candidate.get("startup_probe_timed_out"):
            label += " · 启动探测超时"
        if candidate.get("version_probe_timed_out"):
            label += " · 终端版本探测超时"
        qualifications.append(f"{label} · {PROTOCOL_LIMITS[family]}")
        capabilities.append(" ".join(
            " ".join(capability["text"].split())
            for capability in candidate["capability_summary"]
            if capability["source"] in {"adapter", "user"}
        ))

    reasons = [
        f"{family} {UNAVAILABLE_REASONS[reason]}"
        for family, reason in unavailable.items()
        if reason in UNAVAILABLE_REASONS and (not candidates or reason != "same_family")
    ]
    summary = ["暂不可委派 " + "，".join(reasons) + "。"] if reasons else []
    if PROGRAM_FAILURES.intersection(unavailable.values()):
        summary.append("程序失效时可重跑 chancery setup 更新配置。")

    introduction = [*identity_hint, heading]
    tail = f"{DELEGATION_RULES}\n\n{INSTRUCTIONS}"
    bare = "\n".join([*introduction, *qualifications, *summary])
    budget = min(512, 1200 - len(tail) - 2) - len(bare) - 2
    for index, capability in enumerate(capabilities):
        allowance = budget // (len(capabilities) - index) - 1
        if not capability or allowance < 2:
            continue
        if len(capability) > allowance:
            capability = capability[:allowance - 1] + "…"
        qualifications[index] += f"。{capability}"
        budget -= len(capability) + 1

    candidate_block = "\n".join([*introduction, *qualifications, *summary])
    return f"{candidate_block}\n\n{tail}"

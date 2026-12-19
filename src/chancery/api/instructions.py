"""Render the routed Agent candidates in a connection's MCP greeting."""

from chancery.guide import DELEGATE_TOOL, SELECTION_RULES, render_handshake

from .schema import INSTRUCTIONS


UNKNOWN_CALLER = "身份未识别，同类 Agent 请用原生子代理，可用 --caller-family 补齐。"
CONFLICTING_CALLER = "调用方身份冲突，请核对 --caller-family 和客户端身份。当前连接可读取，写入会被拒绝。"
AUTH_QUALIFICATIONS = {
    "unknown": "认证未知",
    "configured": "认证已配置，尚未验证",
}
UNAVAILABLE_REASONS = {
    "caller_only": "只作调用方",
    "provider_not_configured": "当前路由未启用该 Provider",
    "program_missing": "服务找不到程序",
    "not_executable": "程序不可执行",
    "probe_pending": "程序待确认",
    "logged_out": "尚未登录",
    "auth_required": "仍需认证",
    "same_family": "与调用方同类",
    "nested_delegation_denied": "当前执行者不允许再派",
    "delegation_depth_exceeded": "已达派发深度上限",
    "model_origin_unconfirmed": "缺少模型厂商证据",
    "same_model_origin": "目标与调用方使用同一模型厂商",
    "policy_invalid": "策略无效",
    "policy_missing": "缺少策略",
    "policy_unreadable": "策略无法读取",
    "capacity_reached": "状态根名额已满",
    "denied_by_policy": "策略明确禁止",
    "not_in_allowlist": "不在策略允许清单内",
}
CAPACITY_REASONS = {
    "open": "未结束操作已达上限",
    "global_execution": "全根执行已达上限",
    "provider_execution": "当前调用方在该池无可用执行名额",
}
MODEL_CONFIGURATION_UNKNOWN = "model_configuration_unknown"
PROGRAM_FAILURES = frozenset({"program_missing", "not_executable"})


def model_configuration_hint(provider, missing_fields=None, program_reason=None, *, followup=False):
    lookup = f'info(section="agents", provider="{provider}")'
    if missing_fields == ["service_tier"]:
        remedy = (f"{provider} 的本路由没有可确认的档位，保留已选模型和强度。"
                  f'查 {lookup} 与 info(section="policy", provider="{provider}")。')
    else:
        missing = "、".join(missing_fields or ())
        subject = f"缺少可确认的默认模型配置（{missing}）" if missing else "缺少可确认的默认模型配置"
        operation = "续轮" if followup else "省参首派"
        remedy = f"{provider} 的{operation}{subject}，可用 {lookup} 查目录并显式选获准组合。"
    if program_reason:
        return f"{provider} {UNAVAILABLE_REASONS.get(program_reason, program_reason)}。先核程序或认证。{remedy}"
    return remedy


def connection_instructions(caller, selection):
    if selection is None or not selection.get("inventory_present", True):
        return INSTRUCTIONS
    if caller.source == "conflict":
        return render_handshake(CONFLICTING_CALLER)
    identity_hint = [UNKNOWN_CALLER] if caller.family == "unknown" else []
    candidates = selection["candidates"]
    facts = selection["route_facts"]
    unresolved_defaults = [name for name, fact in facts.items()
                           if fact.get("default_reason") == MODEL_CONFIGURATION_UNKNOWN]
    if candidates:
        heading = "当前连接可按默认配置派发的外部 Agent 候选"
    elif unresolved_defaults:
        heading = "当前连接没有可按默认配置派发的外部 Agent 候选。"
    else:
        heading = "当前没有省参候选。可查本连接的其他候选依据。"
    labels, qualifications, compact_qualifications, capabilities = [], [], [], []
    for candidate in candidates:
        family = candidate["family"]
        label = f'{candidate["display_name"]}（{family}）'
        observation = candidate["auth"]
        auth = "认证待刷新" if observation.get("stale") else AUTH_QUALIFICATIONS.get(observation["status"])
        if auth:
            label += f" · {auth}"
        labels.append(label)
        timeouts = [text for flag, text in (
            (candidate.get("startup_probe_timed_out"), "启动探测超时"),
            (candidate.get("version_probe_timed_out"), "终端版本探测超时"),
            (observation.get("probe_timed_out"), "认证探测超时"),
        ) if flag]
        qualifications.append(" · ".join([label, *timeouts]))
        compact_qualifications.append(" · ".join([label, *timeouts[:1]]))
        capabilities.append(" ".join(
            " ".join(capability["text"].split())
            for capability in candidate["capability_summary"]
            if capability["source"] in {"adapter", "user"}
        ))

    blocked, default_denials = [], []
    for provider, fact in facts.items():
        blocker, program = fact.get("blocker"), fact.get("program_reason")
        reasons = [reason for reason in (blocker, program) if reason]
        if reasons and not (reasons == ["same_family"] and candidates) and provider not in unresolved_defaults:
            messages = [UNAVAILABLE_REASONS.get(reason, reason) for reason in reasons]
            if blocker == "capacity_reached" and (scopes := fact.get("capacity", {}).get("blocked_by")):
                messages[0] = CAPACITY_REASONS.get(scopes[0], messages[0])
            blocked.append(provider + " " + "、".join(messages))
        if (reason := fact.get("default_reason")) and provider not in unresolved_defaults:
            default_denials.append(f"省参 {provider} {UNAVAILABLE_REASONS.get(reason, reason)}")
    route_hints = ["暂不可委派 " + "，".join(blocked) + "。"] if blocked else []
    route_hints.extend(f"{reason}，可查定向目录。" for reason in default_denials)
    summary = [
        model_configuration_hint(provider, facts[provider].get("missing_fields"), facts[provider].get("program_reason"))
        for provider in unresolved_defaults
    ] + route_hints
    if any(fact.get("program_reason") in PROGRAM_FAILURES for fact in facts.values()):
        summary.append("程序失效时可重跑 chancery setup 更新配置。")

    introduction = [*identity_hint, heading]
    prefix_budget = 512 - len(SELECTION_RULES) - 4
    block_budget = min(prefix_budget, 1200 - len(render_handshake("")))
    bare = "\n".join([*introduction, *qualifications, *summary])
    if len(bare) > block_budget:
        concise = []
        for index, provider in enumerate(unresolved_defaults):
            fact = facts.get(provider, {})
            program = fact.get("program_reason")
            first = f"{UNAVAILABLE_REASONS.get(program, program)}，先核程序或认证。" if program else ""
            if fact.get("missing_fields") == ["service_tier"]:
                remedy = "没有可确认的档位，保留已选模型和强度。"
            else:
                remedy = "缺默认模型或强度。"
            concise.append((summary[index], f"{provider} {first}{remedy}"))
        concise.extend((hint, hint) for hint in route_hints)
        read_hint = f"查 {DELEGATE_TOOL} 取完整缺项及候选依据。"
        qualifications = compact_qualifications
        summary = []
        bare = "\n".join([*introduction, *qualifications, read_hint])
        if len(bare) > block_budget:
            qualifications = labels
            bare = "\n".join([*introduction, *qualifications, read_hint])
        # Keep each directed lookup that still fits before shortening it.
        for detail, short in concise:
            text = detail if len(bare) + 1 + len(detail) <= block_budget else short
            if len(bare) + 1 + len(text) <= block_budget:
                summary.append(text)
                bare += "\n" + text
        summary.append(read_hint)
    budget = block_budget - len(bare)
    for index, capability in enumerate(capabilities):
        allowance = budget // (len(capabilities) - index) - 1
        if not capability or allowance < 2:
            continue
        if len(capability) > allowance:
            capability = capability[:allowance - 1] + "…"
        qualifications[index] += f"。{capability}"
        budget -= len(capability) + 1

    candidate_block = "\n".join([*introduction, *qualifications, *summary])
    return render_handshake(candidate_block)

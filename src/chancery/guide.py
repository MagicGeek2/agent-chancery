"""Render the same delegation workflow for MCP, the terminal and the skill."""

from chancery import __version__


DELEGATE_TOOL = "list_delegates"
SELECTION_DECISIONS = (
    ("点名、需要另一位独立复核或多份材料逐项核对", f"先用 {DELEGATE_TOOL} 查本连接"),
    ("只改写单句且项目未安排独立核对", "自己完成"),
    ("指定宿主内复核", "用原生子代理"),
)
SKILL_DESCRIPTION = "。".join(f"{trigger}时{action}" for trigger, action in SELECTION_DECISIONS) + "。"
DELEGATE_SELECTION = "时".join(SELECTION_DECISIONS[0]) + "。"
DELEGATE_FALLBACK = f'旧服务未公布 {DELEGATE_TOOL} 时用 info(section="agents")。'
DELEGATE_PLAN = (
    "按整项交付、用户指定、项目约定、分享权限和协调成本分工。逐位写可接范围、可验收的工件和限制，"
    "说明推荐和核收者，写明待核人选的采用条件。用户要求先确认时，等确认再派。"
)
SELECTION_RULES = SKILL_DESCRIPTION + DELEGATE_PLAN
DEFAULT_DISPATCH_GUIDANCE = (
    '省参清单只涵盖默认派发。缺模型或强度时用 info(section="agents", provider=...) 查获准组合。'
    "只缺档位时保留模型和强度，查该路由和策略。"
    "整路由阻断看 blocker，省参失败看 default_reason，程序或认证问题看 program_reason。"
    "目录证据 catalog_evidence 带观察时间和 stale 标记。"
    "no_success_on_this_route 表示观察范围内没有业务成功，service_tier_unverified 表示已有业务成功但缺档位证据，"
    "available 表示该组合的执行维度已核实。"
)

CONFIGURATION_SECTION = "configuration"
CONFIGURATION_BINDING_FIELDS = ("task_id", "operation_id", "turn_id")
CONFIGURATION_FIELD_PATH = "turn_configuration.effective.fields.<字段>"
CONFIGURATION_STEP_PATH = "turn_configuration.effective.steps[]"
CONFIGURATION_EVIDENCE_REQUIREMENTS = (
    f"实际配置看 {CONFIGURATION_FIELD_PATH}，步骤值取 "
    f"{CONFIGURATION_STEP_PATH} 中同一 step_ref 的 fields。"
    f"逐字段核对原 {'/'.join(CONFIGURATION_BINDING_FIELDS)} 及 level、value、source。"
    "缺证报 unknown 和原原因。请求值和线程设置各按原列报告。"
)


def configuration_result_args(reference):
    """Build the public read arguments once the full original turn is known."""
    if not all(reference.get(key) for key in CONFIGURATION_BINDING_FIELDS):
        return None
    return {"task_id": reference["task_id"], "turn_id": reference["turn_id"],
            "section": CONFIGURATION_SECTION}


CONFIGURATION_GUIDANCE = (
    "只在要报告或依赖执行配置时核查，首派和续轮分别核对。"
    "同轮提醒或用量已有字段证据或明确缺证原因时可直接引用。"
    f'否则按原 task_id 与 turn_id 读 result(section="{CONFIGURATION_SECTION}")。'
    + CONFIGURATION_EVIDENCE_REQUIREMENTS
)

AGY_BACKGROUND_HANDOFF = (
    "Antigravity 收到 pending_binding 后，在原对话按 host_action 启动后台命令。"
    "宿主确认命令已在后台运行后即可结束本轮，等命令退出唤醒。"
)
AGY_WATCH_GUIDANCE = (
    "Antigravity CLI 可作调用方和执行者。用 info(section=\"agents\", provider=\"agy\") 查首派前的认证与组合。"
    "CLI 和 ACP 菜单能唯一对应时用 combination_dispatch。"
    f"{AGY_BACKGROUND_HANDOFF}"
    "后台命令使用原回执的状态根和票据，通过 ANTIGRAVITY_CONVERSATION_ID 绑定原对话。"
    "要核对监听是否存活，优先使用 status_read，回执未提供时用 read，看到 can_end_turn=true 即可结束本轮。"
    "到期后在原对话重挂原命令。醒来沿提醒的 read 读取，绑定待证时用派发回执的 read 查原轮。"
    "后台命令及读回参数请留在原对话。"
)
AGY_SETUP_GUIDANCE = (
    "用 `setup --scope user --client agy --dry-run` 预览 Antigravity CLI 的 MCP 和 skill。"
    "经用户批准后，对预检标为可备份的每个旧 skill 路径分别传 `--backup-legacy-skill <PATH>`。"
    "已有 schema 4 根用 `state upgrade-agy-subscriptions --state-dir <STATE_ROOT> --dry-run` 预检。"
    "需要升级时，先退出共用该根的服务和监听。用 state backup 创建归档、用 state verify 校验，"
    "再执行正式升级并用 --pre-upgrade-backup 关联归档。回退时用旧版 state restore 恢复到独立状态根。"
)
AGY_PERMISSION_GUIDANCE = (
    "agy 1.5.23 权限探针中，native/default 的区内外试写均触发审批，"
    "auto-approve/accept-edits 的区外试写触发审批，"
    "skip/--dangerously-skip-permissions 的两项试写均无审批回调。"
    "当前范围见 info(section=\"policy\", provider=\"agy\")。"
)
CODEX_COMPLETION_GUIDANCE = (
    "Codex 完成提醒保留 ref、read、prompt_terminal 和 final。正文待核时沿 read 回查原轮，"
    "正文核实后会补发同一原轮的后续修订。正文归属冲突时按最终提醒对照 final_reason。"
)

EVENT_WAKE_HANDOFF = (
    "收到 event_wake 且 can_end_turn=true 后，简报已派发并结束当前调用轮，等提醒开启新一轮。"
    "完成提醒若已在本轮送达，沿原引用读取结果后交付。"
)

WORKFLOW = (
    ("选人", DELEGATE_FALLBACK + DEFAULT_DISPATCH_GUIDANCE),
    ("核对权限", '有策略视图时用 info(section="policy") 核对默认权限及证据。满足任务时省略 permissions。'),
    ("派发", "用 dispatch 派发。同类走原生子代理，Claude Code 只作调用方。预计用时超过 5 分钟，"
     "设置 progress_interval_seconds，最小为 300 秒。"
     "保存 task_id、operation_id 和已有的 turn_id。同键重试沿用原参数。"),
    ("等提醒", f"{EVENT_WAKE_HANDOFF}"
     "Kimi 和 DSH 的后台通道按回执启动。"
     f"{AGY_BACKGROUND_HANDOFF}"
     "提醒通道受限或确认漏收时，按 notification.read 回读原操作。"),
    ("读原轮", "醒来沿提醒入口读取。待答或待批时先核原请求、允许的答复和用户授权，再按原请求 respond，处理后继续等。"
     "完成后用 result 读原轮正文和归属，按业务标准核收工件。正文待核时沿 read 补读并核对 final。"),
    ("调整或停止", "按工具支持情况用 steer 纠偏、followup 续聊换模型，或 cancel 后核对原生终态。"),
    ("核对实际配置", CONFIGURATION_GUIDANCE),
)

PERMISSION_REVIEW = (
    "权限 ready 时核对授权，用 respond_args 和原 option_id。"
    "full_read_required 时先读完整原件，提交两个摘要和原选项。"
    "review_required 时等待复核或提交绑定的原拒绝项。"
)

TOOL_DESCRIPTIONS = {
    DELEGATE_TOOL: (
        f"{DELEGATE_SELECTION}这是只读的委派人选查询。requested_name 只填公开名称或别名，"
        "可同时取得点名结论和候选表。按 work_scope 和 deliverable 逐位给方案。"
        "用查询结果回答当前连接能否接单，直接试程序须有另行授权。"
    ),
    "info": (
        f"查就绪、安装、服务来源和调用记录。选人用 {DELEGATE_TOOL}。{DELEGATE_FALLBACK}"
        '用 info(section="agents", provider=...) 查单家的可用组合和排除原因。'
        "selectable 表示可选，availability 表示实跑证据。"
        '有策略视图时用 info(section="policy") 查默认权限。'
    ),
    "dispatch": (
        f"{DELEGATE_SELECTION}写清分工和工件，传稳定的 request_key，只分享获准材料。同类走原生子代理。"
        f"{DEFAULT_DISPATCH_GUIDANCE}"
        "选填字段以当前候选和工具声明为准。constraints 用于 DSH。"
        "permissions 对 Codex 使用 sandbox 和 approval_policy，对 Kimi、DSH 和 Antigravity 使用 mode。"
        "预计用时超过 5 分钟，设置 progress_interval_seconds，最小为 300 秒。保存原操作引用。"
        f"{EVENT_WAKE_HANDOFF}"
        "满额时按 capacity_reached 回执中的 read 查占用者。"
    ),
    "tasks": "分页列任务。用 scope=mine 查当前调用方会话或连接的任务。用 state_filter=active 只看仍占用名额的原操作并附 attention。",
    "status": (
        "读取任务当前操作及其 operation_id 和 turn_id。用 acceptance 查受理，write_status 查是否写出，"
        "native_start_evidence 查原生开工。用 prompt_terminal 和 stop_reason 查原轮终态，"
        "business_outcome 查已知业务结局，native_stop_confirmed 查取消是否经原生确认。"
    ),
    "wait": (
        "提醒通道受限、确认漏收或按已收到的提醒回读时，用原引用等待或读取指定操作。"
        "task_id、tasks、notification_id 三选一。"
        "用 tasks 携带 operation_id 固定原操作。seconds=0 立即读取。Codex 通知分批返回时沿 next_read 继续。"
        "待答或待批时按原请求核对授权并使用 respond，处理后继续等。DSH 定时回查按 scheduled_check.allow_reschedule 续登。"
    ),
    "respond": "按原请求答复权限或提问。" + PERMISSION_REVIEW,
    "followup": (
        "在原会话续聊。须原轮终结或确证未发，新一轮用新键。"
        "用 model、reasoning_effort 换参。后续省略的字段沿用同一原生会话最近一次确认的设置。"
        "任务写锁发生竞争时，按回执中的 reason 和 retirement 查看已有退役记录。"
        "派发和续聊若因组合不兼容而被拒，查 available_efforts 或 available_efforts_reason。原生协商后拒绝见原操作诊断。"
    ),
    "steer": (
        "向 Codex 当前活动的原生轮补充指令，按原轮权限与现行策略和路由核对。用稳定的 request_key 关联插话。"
        "发送待证时沿原轮查证。原轮终结后用 followup。"
    ),
    "cancel": (
        "请求停止当前操作。先用 status 核对目标轮，提交后结合 delivery、prompt_terminal、"
        "stop_reason 和 native_stop_confirmed 核对原轮是否停止。"
    ),
    "close": (
        "显式关闭当前服务支持关闭的原生会话。先核对目标任务及原轮，再从回执查关闭状态。"
        "并发关闭复用同一关闭记录，记录形成前可能返回任务锁竞争和退役状态。"
    ),
    "result": (
        "读原轮答案、配置、用量或诊断。续页固定原轮和快照摘要，用 next_offset 读到 eof，摘要变化从 0 重读。"
        "用 answer_attribution 分别核对正文完整性和最终段归属。transcript 按原轮顺序展示可公开的过程。"
        "失败结果随回执提供诊断代码及可用的原件引用，完整原因用 section=diagnostics 读取。"
        f"{CONFIGURATION_GUIDANCE}"
        "权限用 request_id 取引用，offset=0 读原件首页。"
    ),
    "artifact": "读工作区当前 UTF-8 文件及摘要。",
}

REFERENCE_SELECTION = SELECTION_RULES + DELEGATE_FALLBACK


REFERENCE_SECTIONS = {
    "operation-details.md": {"selection": REFERENCE_SELECTION + DEFAULT_DISPATCH_GUIDANCE,
                             "configuration": CONFIGURATION_GUIDANCE, "agy": AGY_WATCH_GUIDANCE + AGY_PERMISSION_GUIDANCE,
                             "codex_completion": CODEX_COMPLETION_GUIDANCE},
    "orchestration.md": {"selection": REFERENCE_SELECTION, "dispatch": DEFAULT_DISPATCH_GUIDANCE},
    "usage-reports.md": {"configuration": CONFIGURATION_GUIDANCE},
}


def render_reference(name, text):
    """Refresh the shared sections while retaining the reference page's own text."""
    for section, content in REFERENCE_SECTIONS[name].items():
        start, end = f"<!-- begin: {section} -->", f"<!-- end: {section} -->"
        before, found, old = text.partition(start)
        _, closed, after = old.partition(end)
        if not found or not closed or text.count(start) != 1 or text.count(end) != 1:
            raise ValueError(f"Expected one generated {section} section in {name}")
        text = before + start + content + end + after
    return text


HANDSHAKE_INVENTORY_UNKNOWN = "当前没有库存清单。用选人入口查证。"
HANDSHAKE_WORKFLOW = (
    f"{DELEGATE_FALLBACK}"
    '省参清单按默认派发。缺项用 info(section="agents", provider=...) 查证。'
    '用 info(section="policy") 核权限，满足时省略 permissions。'
    "用 dispatch 派发，保存原引用。同类用原生子代理。同键沿用参数。超过 5 分钟设进度间隔，最小 300 秒。"
    f"{EVENT_WAKE_HANDOFF}"
    "按回执启动后台通道。Antigravity 确认后台 watch 启动后可结束本轮。"
    "提醒通道受限或确认漏收时按 notification.read 回读。"
    "待答或待批时先核原请求和授权，再 respond。完成用 result 读原轮并按业务核收。"
    "要报告或依赖配置时核证，可引用同轮提醒或用量中的完整字段证据。"
    f'证据不全时按原轮读 result(section="{CONFIGURATION_SECTION}")。'
    f"{CONFIGURATION_EVIDENCE_REQUIREMENTS}{PERMISSION_REVIEW}"
)


def render_handshake(candidate_block=HANDSHAKE_INVENTORY_UNKNOWN):
    return f"{SELECTION_RULES}\n\n{candidate_block}\n\n{HANDSHAKE_WORKFLOW}"


def _workflow_markdown(*, selection_note=""):
    lines = [f"{index}. **{title}**。{text}" for index, (title, text) in enumerate(WORKFLOW, 1)]
    lines[0] += selection_note
    return "\n".join(lines)


def render_guide():
    tools = "\n".join(f"- `{name}`。{text}" for name, text in TOOL_DESCRIPTIONS.items())
    return (
        f"# 机枢院 {__version__} 委派指南\n\n{SELECTION_RULES}\n\n{_workflow_markdown()}\n"
        "\n回执的 `event_wake` 表示事件通道，`scheduled_check` 表示按回执登记一次回查，"
        "`wait_only` 表示当前只能等待。旧服务没有提醒回执时用原操作引用。"
        "机器短标记只用于读取事件，沿回执或受信宿主上下文核对原操作。"
        "DSH 定时回查仅在原连接读取，只有 allow_reschedule 为真时才登记下一次。\n"
        f"\n{CODEX_COMPLETION_GUIDANCE}\n\n{AGY_WATCH_GUIDANCE}\n\n{AGY_PERMISSION_GUIDANCE}\n\n{AGY_SETUP_GUIDANCE}\n"
        f"\n## 工具\n\n{tools}\n"
    )


def render_skill():
    workflow = _workflow_markdown(
        selection_note="拆分并行任务、按任务类型选组合和核收后调整见[拆分与选组合](references/orchestration.md)。",
    )
    return (
        "---\nname: agent-chancery\n"
        f"description: {SKILL_DESCRIPTION}\nmetadata:\n  version: \"{__version__}\"\n---\n"
        f"\n# 委派给原生 Agent\n\n{SELECTION_RULES}\n\n{workflow}\n"
        "\n用 `chancery guide` 查看当前安装的工具说明。选择替代人选时先核对用户授权。"
        "发送未知时保留原引用，沿原操作查证。旧服务没有提醒回执时按已公布的工具形状用 wait。"
        "DSH 定时回查只有回复允许续登时才登记下一次。Codex 通知分批返回时沿 next_read 继续。\n"
        "满额时按回执的 read 查占用者。续聊或关闭遇到任务锁竞争时，按 reason 和 retirement 核对退役记录。"
        "程序停用或缺失时，沿原引用读取已有任务和结果。需要停止后续操作时显式 close，按 native_close 核对原生关闭是否确认。\n"
        "\n- [操作细节](references/operation-details.md)涵盖提醒、多任务、原轮归属、续页、插话和答复。"
        "Claude Code 若把 asyncRewake 标在 Stop hook 下，根据随附的机枢院事件判断下一步。\n"
        f"- [权限原件](references/permission-transport.md)说明如何核对原请求及摘要。{PERMISSION_REVIEW}"
        "权限变化时重新核对授权。\n"
        "- [用量报告](references/usage-reports.md)说明怎样统计已发生的用量和查证原轮。\n"
        f"\n{CODEX_COMPLETION_GUIDANCE}\n\n{AGY_WATCH_GUIDANCE}\n\n{AGY_PERMISSION_GUIDANCE}\n\n{AGY_SETUP_GUIDANCE}\n"
        "\n用户请你安装或配置时，按机枢院安装说明先预览差异。使用项目 setup 时，"
        "只有用户明确同意读取 CC Switch 卡片才用 `--cc-switch yes`。"
        "确认前说明读取范围、SQLite 按页读取会经过含凭据的数据页，以及跳过读卡的选项。"
        "用户明确选跳过后用 `--cc-switch no`，等答复期间留在预览。"
        "用户要求跳过用户 hook 扫描时，项目预检和正式运行都加 `--skip-user-hook-scan`。\n"
    )


def _run(args):
    print((render_skill() if args.format == "skill" else render_guide()), end="")


def register(subparsers):
    guide = subparsers.add_parser("guide", help="read the installed version's delegation guide")
    guide.add_argument("--format", choices=("guide", "skill"), default="guide")
    guide.set_defaults(handler=_run)

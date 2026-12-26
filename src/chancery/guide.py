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
    "no_success_on_this_route 表示观察范围内没有业务成功，success_scope_unknown 表示成功证据未扫描或超出有界范围，"
    "service_tier_unverified 表示已有业务成功但缺档位证据，available 表示该组合的执行维度已核实。"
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
    "常规派发简报默认按所选配置直接写，无需为汇报专门回查。"
    "只在排查异常、审计取证或怀疑配置漂移时按首派和续轮分别核对。"
    "同轮提醒或用量已有字段证据或明确缺证原因时可直接引用。"
    f'否则按原 task_id 与 turn_id 读 result(section="{CONFIGURATION_SECTION}", view="summary")。'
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
    "用 `chancery setup --scope user --client agy --dry-run` 预览 Antigravity CLI 的 MCP 和 Skill。"
    "经用户批准后，对预检标为可备份的每个旧 skill 路径分别传 `--backup-legacy-skill <PATH>`。"
    "运行时只支持 mode-b/2。mode-b/1 请先停服，再运行 chancery state upgrade --state-dir <root>。更早的格式请另选空目录。"
    "维护现役状态根前先退出共用该根的服务和监听，用 `chancery state backup` 创建归档，"
    "用 `chancery state verify` 校验。需要恢复时，用 `chancery state restore` 恢复到独立空目录。"
)
AGY_PERMISSION_GUIDANCE = (
    '用 info(section="policy", provider="agy") 核对当前连接的 Antigravity 默认权限与允许的模式。'
)
CODEX_COMPLETION_GUIDANCE = (
    "Codex 完成提醒保留 ref、read、prompt_terminal 和 final。正文待核时沿 read 回查原轮，"
    "正文核实后会补发同一原轮的后续修订。正文归属冲突时按最终提醒对照 final_reason。"
)

EVENT_WAKE_HANDOFF = (
    "收到 event_wake 且 can_end_turn=true 后，简报已派发并结束当前调用轮，等提醒开启新一轮。"
    "完成提醒若已在本轮送达，沿原引用读取结果后交付。"
)

CONCURRENCY_GUIDANCE = (
    "启用并发池时，在 list_delegates 看目标 Provider 的 capacity.eligible_now 和 blocked_by。"
    "常规池满时，当前调用方在该池没有执行占用且仍有突发名额，就能派首单。"
    "已确认的阻塞交互只占未结束名额，满池时仍可按原请求 respond。"
)
CAPACITY_READBACK = (
    "满额时看 capacity_reached 的 limit_scope，并按 read 查对应的原操作。"
    "open 表示未结束操作积压，global_execution 表示全根执行满额，provider_execution 表示目标池满额。"
)

WORKFLOW = (
    ("查策略和任务", '先用 `info(section="policy", view="summary")` 核对默认权限、能力档位、预算和近期用量。'
     '用 `tasks(view="summary")` 查任务，按需用 `info(section="agents", provider=..., refresh=false)` 核对组合。'
     '旧服务不支持 `view` 或 `refresh` 时，只省略该参数，保留原 `section` 或 `provider`。'),
    ("选人", f"用 `{DELEGATE_TOOL}` 查本连接。{DELEGATE_FALLBACK}"
     f"{CONCURRENCY_GUIDANCE}"
     "先看目标模型所属额度组。额度会影响分工且观测缺失或过期时，按 quota.read 定向刷新一家。"
     "configured_budget 使用机枢院记录的近 5 小时或 24 小时用量核算。"
     "结合任务所需能力、实时额度节奏、预算和近期用量选人。额度状态供分工参考。"
     "主力池有余量时，将可独立验收的编码、多文件改动、调试、测试和调研交给执行者。"),
    ("派发", "用 `dispatch` 写清目标、分工和工件。同类默认用原生子代理，策略开放后仍受深度与共享池限制；Claude Code 只作调用方。"
     "需要能力硬门禁或独立复核时传 `task_tier`、`purpose=\"review\"`（严禁静默降级或静默退回同厂商，除非显式传 `allow_same_vendor_fallback=true`）。"
     "默认权限够用时省略 `permissions`。预计超过 5 分钟时设置 `progress_interval_seconds`，最小 300 秒。"
     "用稳定的 `request_key`，同键重试沿用原参数。保存 `task_id`、`operation_id` 和已有的 `turn_id`。"),
    ("等提醒与验收", "按回执启动后台通道，看到 `can_end_turn=true` 时可结束调用轮。"
     "收到提醒或确认漏收时沿回执的读取入口查原轮，用 `result` 核收原轮正文和工件。"),
    ("处理拒绝或干预", "派发被拒时按原因核对容量、能力硬门禁（`qualified_pool_exhausted` / `cross_vendor_review_unavailable`）、路由、权限或组合，再按用户授权调整。"
     f"{CAPACITY_READBACK}"
     "若回执标注 `reliability.halt_required=true`，说明机枢院自身不可靠，须立即停止新派发、禁止绕开接手或盲目取消在途任务，并按 `halt_snapshot` 向用户汇报。"
     "发送未知时保留原引用并查证。待批或待答用 `respond`，先核对原请求和授权。"
     "用户直接向执行者补充要求会标记 `user_intervened`，仅显式接管（`taken_over`）才解除委托。"
     "Codex 活动轮用 `steer` 纠偏，原轮终结后用 `followup` 追问或换模型。"
     "需要停止时用 `cancel`，并核对原生终态；`close` 仅对机枢院自建会话允许归档，绝不归档用户会话。"),
    ("交接", "按原引用记录结论、变化、证据路径和下一步。压缩上下文或新会话接手时，先用"
     ' `tasks(scope="mine", state_filter="active")` 找回在途任务。'
     '阶段性开发收尾时，用 `chancery-review` 复盘本阶段的机枢院使用，经用户确认后提报问题。'),
)

PERMISSION_REVIEW = (
    "按 request_read 读全并核对授权。有选项用原 option_id，权限表单无选项时用 action，接受时填 content。"
    "Mode B 权限和 Codex 工具权限表单附 review_sha256 与 source_snapshot_sha256。"
    "旧根 ready 按 respond_args，full_read_required 读全附双摘要，review_required 等复核或用原拒绝项。"
)

TOOL_DESCRIPTIONS = {
    DELEGATE_TOOL: (
        f"{DELEGATE_SELECTION}这是只读的委派人选查询。requested_name 只填公开名称或别名，"
        "可同时取得点名结论和候选表。按 work_scope 和 deliverable 逐位给方案。"
        "quota 展示已观测的登录额度或配置的本地周期预算。此入口不启动原生程序。"
        "用查询结果回答当前连接能否接单，直接试程序须有另行授权。"
    ),
    "info": (
        f"查就绪、安装、服务来源和调用记录。选人用 {DELEGATE_TOOL}。{DELEGATE_FALLBACK}"
        '用 info(section="agents", provider=...) 查单家的可用组合和排除原因。'
        "selectable 表示可选，availability 表示实跑证据。"
        '有策略视图时用 info(section="policy") 查默认权限。'
        '无法读取本地技能时用 info(section="guide") 查委派流程。'
        '用 info(section="quota") 读取额度和本地预算：默认自动刷新缺失、过期（超过 5 分钟）或窗口已重置的订阅源，5 分钟内复用共享缓存；传 refresh=false 仅冷读缓存，refresh=true 阻塞合并刷新。Mode B 共享脱敏读数并在订阅任务完工后按冷却自动更新。'
        "同类调用方可以查获准的自身路由额度。"
    ),
    "dispatch": (
        f"{DELEGATE_SELECTION}写清分工和工件，传稳定的 request_key，只分享获准材料。同类默认用原生子代理，策略开放后仍受深度与共享池限制。"
        f"{DEFAULT_DISPATCH_GUIDANCE}"
        "选填字段以当前候选和工具声明为准。constraints 用于 DSH。"
        "permissions 对 Codex 使用 sandbox 和 approval_policy，对 Kimi、DSH 和 Antigravity 使用 mode。"
        "预计用时超过 5 分钟，设置 progress_interval_seconds，最小为 300 秒。保存原操作引用。"
        f"{EVENT_WAKE_HANDOFF}"
        f"{CAPACITY_READBACK}"
    ),
    "tasks": "分页巡检用 view=summary，scope=mine 查调用方任务，state_filter=active 查在途及 attention。",
    "status": (
        "读取任务当前操作及其 operation_id 和 turn_id。用 acceptance 查受理，write_status 查是否写出，"
        "native_start_evidence 查原生开工。用 prompt_terminal 和 stop_reason 查原轮终态，"
        "business_outcome 查已知业务结局，native_stop_confirmed 查取消是否经原生确认。"
    ),
    "wait": (
        "提醒通道受限、确认漏收或按已收到的提醒回读时，用原引用等待或读取指定操作。"
        "task_id、tasks、notification_id 三选一。"
        "用 tasks 携带 operation_id 固定原操作。seconds=0 立即读取。Codex 通知分批返回时沿 next_read 继续。"
        "待答或待批先按 request_read 读原件，核对授权后 respond。DSH 定时回查按 scheduled_check.allow_reschedule 续登。"
    ),
    "respond": "按原请求答复权限或提问。并发池满时仍可答复，原操作恢复执行。" + PERMISSION_REVIEW,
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
        "可用 operation_id 选择任务的原操作，同时提供 turn_id 时两者必须一致。"
        "读原轮答案、配置、用量或诊断。续页固定原轮和快照摘要，用 next_offset 读到 eof，摘要变化从 0 重读。"
        "用 answer_attribution 分别核对正文完整性和最终段归属。transcript 按原轮顺序展示可公开的过程。"
        "需要核对原生来源时，从同轮摘要的 source_refs 取引用，再用 transcript_view=native 和 source_ref 读取。"
        "诊断用 section=diagnostics 和原 turn_id。配置用 section=configuration、view=summary 查 effective.fields 和请求摘要。核实跨厂商复核要看每轮 subject.model_origin 的 native_confirmed 证据。"
        f"{CONFIGURATION_GUIDANCE}"
        "原请求用 request_id 和 offset=0 读原件首页。"
    ),
    "artifact": "读工作区当前 UTF-8 文件及摘要。",
    "report_issue": ("经用户确认后提报已脱敏的机枢院问题，每份新提报单独入库。"
                     "回执返回问题编号。重试沿用同一 request_key，replayed 标记是否重放原回执。"),
}

REFERENCE_SELECTION = SELECTION_RULES + DELEGATE_FALLBACK


REFERENCE_SECTIONS = {
    "operation-details.md": {"selection": REFERENCE_SELECTION + DEFAULT_DISPATCH_GUIDANCE,
                             "configuration": CONFIGURATION_GUIDANCE, "agy": AGY_WATCH_GUIDANCE,
                             "codex_completion": CODEX_COMPLETION_GUIDANCE},
    "orchestration.md": {"selection": REFERENCE_SELECTION, "dispatch": DEFAULT_DISPATCH_GUIDANCE},
    "setup-and-upgrade.md": {"agy_setup": AGY_SETUP_GUIDANCE, "agy_permissions": AGY_PERMISSION_GUIDANCE},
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
    '默认配置缺项可查 info(section="agents", provider=...)。'
    '用 info(section="policy") 核权限，够用就省略 permissions。'
    "选人看各池 eligible_now，满额按 read 查原操作。"
    '用 tasks(view="summary") 巡检。dispatch 后保存原引用。同类默认用原生子代理。同键同参。超过 5 分钟设进度间隔，至少 300 秒。'
    f"{EVENT_WAKE_HANDOFF}"
    "按回执启动后台通道。Antigravity 确认 watch 启动后可结束本轮。"
    "提醒通道受限或确认漏收时用 notification.read。"
    "用 result 核收原轮，诊断用 section=diagnostics 和原 turn_id。"
    f'常规派发按所选配置简报；仅排障或审计时查同轮配置或 result(section="{CONFIGURATION_SECTION}", view="summary")，'
    "逐字段核对 level、value、source，缺证报 unknown 和原因。"
    f"满池也可 respond。{PERMISSION_REVIEW}"
)


def render_handshake(candidate_block=HANDSHAKE_INVENTORY_UNKNOWN):
    return f"{SELECTION_RULES}\n\n{candidate_block}\n\n{HANDSHAKE_WORKFLOW}"


def _workflow_markdown():
    return "\n".join(f"{index}. **{title}**。{text}" for index, (title, text) in enumerate(WORKFLOW, 1))


def render_guide_section() -> dict:
    """Read-only guidance for MCP clients without access to local skill files."""
    return {
        "version": __version__, "read_only": True,
        "workflow": [title for title, _ in WORKFLOW],
        "selection": SELECTION_RULES,
        "dispatch": "核对策略和权限。dispatch 用稳定的 request_key，保存 task_id、operation_id 和 turn_id。"
                    "发送状态未知时沿原引用查证，禁止盲目重发。",
        "review": '独立复核用 purpose="review"。遵守跨厂商约束，用 result 核对原轮正文和工件。',
        "watch": "按回执启动 hook watch，重挂时在原会话使用原票。提醒漏收时用 wait 核对原操作。",
        "close": "验收后调用 close(task_id=...)。用户会话只解除委托。停止执行用 cancel 并核对原生终态。",
    }


def render_guide():
    tools = "\n".join(f"- `{name}`。{text}" for name, text in TOOL_DESCRIPTIONS.items())
    return (
        f"# 机枢院 {__version__} 委派指南\n\n{SELECTION_RULES}\n\n{_workflow_markdown()}\n"
        "\n回执的 `event_wake` 表示事件通道，`scheduled_check` 表示按回执登记一次回查，"
        "`wait_only` 表示当前只能等待。旧服务没有提醒回执时用原操作引用。"
        "机器短标记只用于读取事件，沿回执或受信宿主上下文核对原操作。"
        "DSH 定时回查仅在原连接读取，只有 allow_reschedule 为真时才登记下一次。\n"
        "\nMCP 客户端可在 initialize 中分别设置 `receipt_format=compact-v1` 和 `inline_answer_chars`。"
        "两个选项默认关闭。内联最多 512 字符，只返回已封存且能完整放入回执的正文，"
        "其余按 answer_read 参数读取原轮。紧凑回执在 claude_wakeups 中按票据列出原操作。\n"
        f"\n{CODEX_COMPLETION_GUIDANCE}\n\n{AGY_WATCH_GUIDANCE}\n{AGY_PERMISSION_GUIDANCE}\n\n{AGY_SETUP_GUIDANCE}\n"
        f"\n## 工具\n\n{tools}\n"
    )


def render_skill():
    return (
        "---\nname: agent-chancery\n"
        f"description: {SKILL_DESCRIPTION}\nmetadata:\n  version: \"{__version__}\"\n---\n"
        f"\n# 委派给原生 Agent\n\n{DELEGATE_PLAN}\n\n{_workflow_markdown()}\n"
        "\n终端用 `chancery ps --state-dir <STATE_ROOT> --json --compact` 巡检任务和槽位，"
        "`chancery control --state-dir <STATE_ROOT> --json` 读控制面快照，用 `chancery guide` 查当前安装的工具说明。\n"
        "\n- [派发与交接](references/orchestration.md)提供派发清单、上下游交接格式和恢复在途任务的步骤。\n"
        "- [编排模式与经验](references/orchestration-patterns.md)提供协作模式选型、DAG 拆分、隔离交接、独立复核、防卡死与反模式参考。\n"
        "- [操作细节](references/operation-details.md)涵盖提醒、原轮归属、续页和实际配置。\n"
        "- [权限原件](references/permission-transport.md)说明如何核对原请求和答复证据。\n"
        "- [用量报告](references/usage-reports.md)说明怎样统计原轮用量。\n"
        "- 安装、配置和迁移见[安装与升级](references/setup-and-upgrade.md)。\n"
    )


def _run(args):
    print((render_skill() if args.format == "skill" else render_guide()), end="")


def register(subparsers):
    guide = subparsers.add_parser("guide", help="read the installed version's delegation guide")
    guide.add_argument("--format", choices=("guide", "skill"), default="guide")
    guide.set_defaults(handler=_run)

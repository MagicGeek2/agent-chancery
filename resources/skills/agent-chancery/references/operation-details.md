# 操作细节

## 就绪与查找任务

- <!-- begin: selection -->点名、需要另一位独立复核或多份材料逐项核对时先用 list_delegates 查本连接。只改写单句且项目未安排独立核对时自己完成。指定宿主内复核时用原生子代理。按整项交付、用户指定、项目约定、分享权限和协调成本分工。逐位写可接范围、可验收的工件和限制，说明推荐和核收者，写明待核人选的采用条件。用户要求先确认时，等确认再派。旧服务未公布 list_delegates 时用 info(section="agents")。省参清单只涵盖默认派发。缺模型或强度时用 info(section="agents", provider=...) 查获准组合。只缺档位时保留模型和强度，查该路由和策略。整路由阻断看 blocker，省参失败看 default_reason，程序或认证问题看 program_reason。目录证据 catalog_evidence 带观察时间和 stale 标记。no_success_on_this_route 表示观察范围内没有业务成功，service_tier_unverified 表示已有业务成功但缺档位证据，available 表示该组合的执行维度已核实。<!-- end: selection -->`selectable` 指当前可选的菜单值，实跑证据看 `availability`。Kimi 和 DSH 的菜单来自本连接已协商的原生会话。目录缺证或原生明确拒绝目录方法时，查看 `reason` 和 `next_step`。用 `info(section="policy")` 核对权限与默认值。
- `tasks(provider=..., cursor=..., limit=...)` 按 `next_cursor` 找回任务。默认查询整个状态根。`scope="mine"` 用已核实的会话或当前连接筛选，范围见 `scope_basis`。`state_filter="active"` 只返回仍占用名额的原操作，并附派生 `attention` 分类与原因。`next_cursor=null` 为末页。
- 额度会影响分工时，先看 `list_delegates` 中的 `quota` 摘要（含目标模型所属额度组，如 Antigravity 的 `gemini` 与 `claude_gpt`）以及 `capacity`（启用并发池时提供 `eligible_now`、`blocked_by`、`burst_available` 和 `caller_granularity`）。观测缺失或过期时，按 `quota.read` 调用 `info(section="quota", provider=..., refresh=true)` 定向刷新单家（同类调用方也可查自身获准路由）；`basis="native_live"` 来自原生实时接口，`basis="configured_budget"` 按机枢院近 5 小时或 24 小时账本核算。额度结果只作参考，不硬拒派发。
- 派发可传 `context`、`model` 和 `reasoning_effort`。`constraints` 用于 DSH。模型及强度取本连接候选声明的值。若同一工作区另有在途任务，派发回执会附只读 `workspace_in_flight` 提示，不阻断派发。派发或续聊因为组合不兼容而被拒时，回执或原操作诊断给同路由已观察到的 `available_efforts` 或具体的 `available_efforts_reason`。
- 默认权限满足任务时省略 `permissions`。Codex 用 `permissions={"sandbox":"read-only","approval_policy":"on-request"}` 这类对象。Kimi、DSH 和 Antigravity 用 `permissions={"mode":"<APPROVED_MODE>"}`，取各自策略视图中的允许值。旧注册旗标按原路由继续收窄。

## 等待、产物与诊断

- `status(task_id=...)` 查任务当前轮。单任务 `status` 或 `wait` 可附同任务的 `since_revision`。混合等待用 `wait(tasks=[{"task_id":"<TASK>","operation_id":"<OP>","turn_id":"<TURN>"}], seconds=25)`，按需要加入其他任务。每项必填 `task_id`，可加原 `operation_id` 或 `turn_id`，两者同时给时须绑定同一轮。没有原轮的项省略 `turn_id`。分别处理 `completed`、`in_flight`、`needs_interaction` 和 `unknown`。`seconds=0` 取一次快照。
- 用 `acceptance` 查受理，用 `write_status` 查写出。`written` 表示请求帧已完整写出。`native_prompt_send_unknown=true` 表示发送或原轮归属待证。用 `native_start_evidence` 核开工，保留原请求键和任务、操作及已取得的轮引用。
- 有 `prompt_terminal=true` 时，核 `terminal_kind` 与 `stop_reason` 判断原轮怎样结束。批量等待中 `unknown` 项的 `observation_ended=true` 指本地观察结束；单项 `wait` 和 `status` 直接查 `observation_end_basis`。单项 `wait` 可能因正文进展、修订或回调诊断提前返回，DSH 已有正文也可能反复触发返回。原生终态与正文完整分别判断：`final=false` 或归属待证时沿同一轮补读。`eof=true` 表示当前快照已读完。用 `final` 和原生终态一起判断结果。需要排查时用 `result(task_id=..., section="diagnostics")` 找原操作的错误，用 `section="actions"` 查动作送达。如需核原轮身份，读 `section="turns"`，它和 `answer` 支持按 `turn_id` 选历史轮。投影暂未追上时，沿原轮有界等待。
- Codex 正文证据有冲突时，按原 `task_id` 和 `turn_id` 用 `result(task_id=..., turn_id=..., offset=0)` 读正文首页。从 `answer_attribution` 取得 `reason` 和 `native_record_ref`，带上原轮引用去原生线程核对。
- 从 `business_outcome` 核对原轮业务证据，从 `answer_attribution.complete` 和 `final_separated` 核对正文完整性和最终段归属。空白原文仍可分页读取，归属原因为 `native_final_answer_blank`。Kimi 和 DSH 缺少可靠的最终段标记时，保留可归属的全文和原因。`result(section="transcript")` 按原轮顺序展示可公开的计划、正文与工具摘要。
- 状态、等待和进展提醒共享同轮已取得的计划、近期工具、正文摘录和变更计数。ACP 原生上报上下文时，见 `progress.context_usage.used/size`。`diagnostic_summary` 或提醒中的 `diagnostics` 辅助区分执行问题和 `affects_execution=false` 的读回信息。后台 watch 提醒可沿 `wait(notification_id=...)` 读回三栏配置。
- `artifact(task_id=..., relative_path=..., offset=0)` 读工作区内当前普通 UTF-8 文件；路径须为相对路径，不接受绝对路径、父级跳转或越出工作区的链接。Kimi 整文件上限 8 MiB，缩小分页不能绕过。按 `next_offset` 和固定 `snapshot_sha256` 读到 `eof=true`。`result` 和 `artifact` 的 `limit` 以 Unicode 字符计，范围为 1–16,000。结合原轮结果判断产物归属和正确性。

失败回执附原操作的诊断。提醒显示诊断代码，`result` 提供代码和可用的原件引用。需要完整原因时，沿原操作读取 `result(section="diagnostics")`。

## 实际配置

<!-- begin: configuration -->只在要报告或依赖执行配置时核查，首派和续轮分别核对。同轮提醒或用量已有字段证据或明确缺证原因时可直接引用。否则按原 task_id 与 turn_id 读 result(section="configuration")。实际配置看 turn_configuration.effective.fields.<字段>，步骤值取 turn_configuration.effective.steps[] 中同一 step_ref 的 fields。逐字段核对原 task_id/operation_id/turn_id 及 level、value、source。缺证报 unknown 和原原因。请求值和线程设置各按原列报告。<!-- end: configuration --> 如需补读，调用 `result(task_id="<TASK>", turn_id="<TURN>", section="configuration")`。续页固定原轮和快照摘要。旧版顶层兼容值可能有记录，同时原轮证据仍明确缺失。

## 提问与续聊

提醒或手动等待显示仍有效的 `needs_interaction` 时，沿原操作和请求引用核对原请求、允许的答复及用户授权，用 `respond` 按原请求回答或批准。处理后再重挂 watch 或继续等待。DSH Schedule 仍按回执允许的时间和条件续登。

Kimi 的表单支持封闭对象中的文本、单选和字符串多选，不支持任意 JSON Schema 或 URL 问答；不适用时按用户决定 `decline` 或 `cancel`。DSH 策略只选唯一合法的 `allow_once` 或 `reject_once`。找不到唯一合法选项时会取消权限回调。取消答复完整写出且同轮尚无原生终态时，`status` 的 `observation_end_basis.local_end.reason` 可能显示 `native_permission_policy`。用 `result(section="actions")` 按 `request_id` 核对答复的 `write_status`。

Kimi `pending_requests` 中 `method="session/request_permission"` 的 `kind="question"` 是原生选项式提问。用当前题的原 `option_id` 回 `respond`。`method="elicitation/create"` 时用 `action="accept"` 和符合 `params.requestedSchema` 的 JSON 对象 `content`，或按用户意思用 `decline` / `cancel` 且省略 `content`。问题答复省略权限摘要。答复后继续等原轮，送达未知时沿原答复查看凭据。

`followup` 需要原 prompt 有匹配终态或确证未发，且没有待答或未决控制。Kimi 和 DSH 跨进程时由服务核旧 owner、原会话身份和原日志，符合条件后恢复。每次 Kimi 续轮都检查可能出现的 `answer_attribution`：同连接、同会话的前轮终态尚不可见且片段缺有效 `messageId` 时，重叠正文保留原始记录、不计入新轮，标 `unknown/native_message_id_absent`；前轮已取消、按顺序归入的片段可能带迟到尾文，标 `limited/previous_prompt_cancelled`。

Codex 已有可写连接时，服务沿用该连接。需要重新取得写资格时，服务向原生 Codex 请求恢复并核对原线程。服务在确认线程空闲后才发新轮。收到 `native_owner_conflict` 或恢复回包无法核对时，沿原引用读取诊断。原持有者释放写资格后，可为确证未写出的操作用新键显式续聊。续轮可传 `model` 或 `reasoning_effort`。省略字段沿用同一原生会话最近一次确认的设置。缺少已确认值时按当前策略或原生默认解析，任务权限仍须满足当前策略和原路由。活动轮需要补充指令时，用 `steer`。遇到 `operation_unsettled` 或 `recovery_unavailable`，查看原轮及诊断。同键同输入只找回原操作，发送未知时保留原引用。

当 Codex 原轮还在运行时，`steer` 按该轮的已受理权限、现行策略和有效路由核对。策略收紧后，同键同输入仍可回读原插话。ACP 写前收到原会话设置变化而无法确认一致时，沿原操作查 `write_status="not_written"` 和诊断。

名额满时，按 `capacity_reached` 的 `read` 查已列出的原操作。启用并发池时，`capacity_reached` 另给 `limit_scope`（`open`、`global_execution` 或 `provider_execution`）、`blocked_by` 与 `pool`；常规池满但当前调用方在该池尚无执行占用且仍有突发名额时可派首单。已确认进入阻塞交互的任务释放执行槽（仅占 `max_open`），满池时按原请求 `respond` 仍可回占执行槽。续聊或关闭遇到写锁竞争时，用回执的 `reason` 和 `retirement` 核对退役状态。资源页可继续读同一记录。前一持有者的交锁时间只对应回执里的 `owner_epoch`。关闭记录建立后，重复 `close` 读取同一动作和 `native_close`。

## Codex 回调答复

先用 `status` 核对原操作、轮和当前待答；必要时用 `result(task_id="<TASK>", request_id="<REQUEST>", offset=0)` 读详情。每种答复都带 `task_id` 和 `request_id`，按原请求及用户授权选择：

| 原生方法 | `respond` 的其他参数示例 |
| --- | --- |
| `item/commandExecution/requestApproval` | `action="accept", option_id="<原可答选项>"`；只选原菜单中可答项。 |
| `item/fileChange/requestApproval` | 同意 `action="accept", content={}`；拒绝 `action="decline"`。 |
| `item/permissions/requestApproval` | 同意 `action="accept", content={"permissions": <已授权的原权限子集>}`；拒绝 `action="decline"`。 |
| `item/tool/requestUserInput` | `action="accept", content={"answers":{"<原问题ID>":{"answers":["<答案>"]}}}`；空 `answers` 跳过。 |
| `mcpServer/elicitation/request` 的表单 | `action="accept", content=<符合原schema的对象>`，或 `action="decline"` / `action="cancel"`。 |

这里没有 Kimi 的 `respond_args`。文件系统权限回调只授予当前轮原请求的子集，不支持网络授予或会话授权；命令审批若原菜单提供经核验的会话、执行规则或网络策略选项，须分别核对用户授权。非阻塞提问不压停原轮。请求已撤回或连接代次过旧时不要答复，回读当前状态。受理、答复写出和原生确认分别看回包与 `result(section="actions")`。`unsupported_native_callback` 表示不支持，`native_callback_unbound` 表示无法绑定；沿原轮查诊断。URL/challenge、动态工具及旧协议或账户类回调不支持。

## 过载与回包

`server_busy` 表示本次未执行、`this_call_may_have_sent=false`；可在队列有空时按原键重试。`response_too_large` 表示完整回包超过单帧限额，按 `this_call_may_have_sent` 和原回执确认投递，避免盲目重发。持续过载耗尽拒绝储备时服务可能停读，当前调用可能没有回包；按原任务或原键查询送达，不把无回包当成确证零写。

## 取消和关闭

`cancel(task_id=...)` 请求停止原轮。后续用 `wait` 或 `status` 核对原 `operation_id` / `turn_id` 和 `native_stop_confirmed`。在尝试发送前就取消的任务可确证 `prompt_not_sent`。Codex 的取消以同轮原生 `interrupted` 终态确认。Kimi 和 DSH 的已绑定原会话使用 `close(task_id=...)`。用 `native_close` 查确认进度，`native_session_closed=true` 表示原生关闭得到确认。用 `result(section="resource")` 查看进程退役和原生接收排空。原轮结局继续用原终态和结果判断。Codex 的 `close` 记录本地关闭，原生关闭状态为 `unconfirmed`。活 owner 冲突时沿原连接观察。动作用 `delivery` 判断受理、写出和原生确认，未知送达保留原凭据。

## 宿主提醒

派发和续聊先看 `notification.mode` 和 `can_end_turn`。收到 `event_wake` 且 `can_end_turn=true` 后，简报已派发并结束当前调用轮，等提醒开启新一轮，短任务也用这个默认动作。完成提醒若已在本轮送达，沿原引用读取结果后交付。Claude Code 的空闲唤醒以保留监听 hook 为前提。通道受限或确认漏收时，按回执的 `notification.read` 回读原操作。首条的 `failed`、`start_failed` 和 `start_unconfirmed` 分别对应原轮失败、受理后零写失败及开工待证。按回执的原操作入口核对各自的证据。

Codex 在同一 Codex home 和机枢院安装下收到过任一线程的 `Stop` 后，已绑定的派发或续聊回执才可给 `can_end_turn=true`。如果回执给 `hook_stop_unobserved`，按 `notification.read` 等待原操作。已有订阅会继续接收事件。

- **Antigravity CLI 后台 watch**。<!-- begin: agy -->Antigravity CLI 可作调用方和执行者。用 info(section="agents", provider="agy") 查首派前的认证与组合。CLI 和 ACP 菜单能唯一对应时用 combination_dispatch。Antigravity 收到 pending_binding 后，在原对话按 host_action 启动后台命令。宿主确认命令已在后台运行后即可结束本轮，等命令退出唤醒。后台命令使用原回执的状态根和票据，通过 ANTIGRAVITY_CONVERSATION_ID 绑定原对话。要核对监听是否存活，优先使用 status_read，回执未提供时用 read，看到 can_end_turn=true 即可结束本轮。到期后在原对话重挂原命令。醒来沿提醒的 read 读取，绑定待证时用派发回执的 read 查原轮。后台命令及读回参数请留在原对话。<!-- end: agy -->
- **Kimi 终端和 DSH 后台 watch** 按 `notification.host_action` 启动受理回执里的后台命令，保持原状态根和票据。成功启动后即可结束本轮。醒来用提醒给出的 `wait(notification_id=..., seconds=0)` 读取。绑定未核实时按原派发回执的 `wait` 入口读取。提醒暂停或停用时按原引用核对任务状态。若持有已完整输出里的通知 ID 但送达回执未落盘，同一 MCP 连接仍可以读原事件，`delivery_state=delivery_unknown` 保留 watch 的送达待证。
- **DSH Web 定时回查** 若收到 `scheduled_check`，在原会话按 `host_action` 创建一次性 Schedule。回查用原 MCP 连接发起一次 `wait(notification_id=..., seconds=0)`。只有 `allow_reschedule=true` 时按 `next_at` 登记下一次。无事件时读到“无新事件”。暂停、关闭或登记失败时停止续登，留存原操作的手动读取入口。

- **Claude Code** 的待答提醒携带原操作和请求引用。用 `status(task_id=...)` 回读原操作、轮和当前待答，按[权限原件](permission-transport.md)或[Codex 回调答复](#codex-回调答复)核对授权后答复。完成用 `result` 读原轮答案。观察结束用 `wait(tasks=[原轮引用], seconds=0)` 读 `observation_end_basis`。hook 超时、输出待证或非交互宿主时继续按回执使用 `wait`。
- <!-- begin: codex_completion -->Codex 完成提醒保留 ref、read、prompt_terminal 和 final。正文待核时沿 read 回查原轮，正文核实后会补发同一原轮的后续修订。正文归属冲突时按最终提醒对照 final_reason。<!-- end: codex_completion -->
- **Codex 桌面** 在收到提醒的原线程和宿主上下文调用 `wait(notification_id=..., seconds=0)`。只回读这个通知认领的事件修订。批次未读完时沿 `next_read` 继续。忙时由 `Stop` 续写原轮，回包审计晚到时也在原轮提示。只有最近一轮由正常 `Stop` 放行且仍空闲时才入队。中断后停发新队列提醒，下一次对话结束时 `Stop` 会在该轮提示仍需处理的待办。中断期间尚未投递的待办给出 `hook_turn_interrupted` 和 `fallback=wait`，可主动按原任务 `wait`。`awaiting_turn_completion` 表示正在等本轮结束。三个 hook 须一起安装。缺 `Stop` 或 `Interrupt` 可能漏掉空闲唤醒。`pending` 是当前待办，`processed` 给处理凭据，`unknown` 给待证原因。`confirmation_pending` 的 `reply_basis` 给最新代的同线程完整答复回包和原生写出凭据，取得原生确认后进入 `processed`。经本线程写出答复的请求有未解决新代时，沿该请求的通知或原操作读取。DSH 自动答复不产生交互提醒。待答用 `status` 核查原请求，完成用原 `turn_id` 读答案，观察结束用 `wait(tasks=[原轮引用], seconds=0)` 取依据。`queued` 表示 CLI 确认收件，`prompt_seen` 表示轮首见到标记。只记录完整写入受信上下文的事件修订已消费。`stop_output` 表示指令已写出，宿主是否采纳始终为 `host_adoption=unknown`。读过通知仍有审计记录。轮首未见标记时，认领超过 5 秒且认领后已有一轮正常结束，也会释放名额。即使发送和 hook 都成功，或发送进程停顿超过 CLI 超时上限，每次按时间释放也可能多留一条提醒、多开一轮。旧通知带 `possible_overlap=true`、`release_reason` 和 `fallback=wait`，仍可读到该通知的原事件。没有按时间释放时，每线程最多一条未取提醒。`queue_send_deadline_elapsed` 表示 CLI 未调用，这次没有唤醒，照常按原任务 `wait`。手动粘贴完整提醒正文不在保证范围内。
  普通 `wait` 的读前登记遇状态库写锁最多等 25 毫秒，跳过登记后仍照常读取，但消费记录尚未落库时可能多开一轮过时提醒。轮首未见标记且认领超过 5 秒、其后已有一轮正常结束时，名额按时间释放；发送进程停顿超过 CLI 的 4 秒超时也可能留下旧提醒。每次按时间释放最多多留一条提醒。缺可信轮边界或 hook 未受信时可能漏唤醒；按原轮 `wait`。关闭提醒后读取工具不写 Codex 提醒记录。
- **Codex 读取类消费** 要求回包含原轮终态或观察结束的判定字段、绑定同一线程、完整写出且不超过 32,768 B，按含换行的完整 stdout JSON-RPC 帧计。`tasks` 逐项核对，`cancel` 也按回包字段判断。`result` 的 `diagnostics`、`observation` 和 `turns` 可以分页读取；只有该次回包从 `offset=0` 到 `eof=true`、在单帧构成完整可解析 JSON 时才符合消费判据。分页读取不计这类消费，原事件可能再次提醒。在原线程补读时，只给 `task_id` 的 `status` 和 `wait` 读取当前轮。补读历史轮的完成事件，可用 `result(task_id="<TASK>", turn_id="<TURN>", offset=0)` 读答案。完成或观察结束事件也可用 `wait(tasks=[{"task_id":"<TASK>","operation_id":"<OP>","turn_id":"<TURN>"}], seconds=0)` 按原引用补读。观察结束的依据在 `unknown` 项的 `observation_end_basis`。原引用没有轮 ID 时省略 `turn_id`。宿主还可能按自己的正文预算裁剪回包。超限、写出不完整、回包报错或缺少原线程绑定时，原待办仍可通过提醒读回。回包裁剪时，按原引用用较小的 `wait(tasks=[...], seconds=0)` 批次或调小 `result` 的 `limit` 重读。提醒无确认时沿原任务继续等。

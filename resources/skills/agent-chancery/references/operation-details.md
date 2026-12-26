# 操作细节

## 选人和授权

<!-- begin: selection -->点名、需要另一位独立复核或多份材料逐项核对时先用 list_delegates 查本连接。只改写单句且项目未安排独立核对时自己完成。指定宿主内复核时用原生子代理。按整项交付、用户指定、项目约定、分享权限和协调成本分工。逐位写可接范围、可验收的工件和限制，说明推荐和核收者，写明待核人选的采用条件。用户要求先确认时，等确认再派。旧服务未公布 list_delegates 时用 info(section="agents")。省参清单只涵盖默认派发。缺模型或强度时用 info(section="agents", provider=...) 查获准组合。只缺档位时保留模型和强度，查该路由和策略。整路由阻断看 blocker，省参失败看 default_reason，程序或认证问题看 program_reason。目录证据 catalog_evidence 带观察时间和 stale 标记。no_success_on_this_route 表示观察范围内没有业务成功，success_scope_unknown 表示成功证据未扫描或超出有界范围，service_tier_unverified 表示已有业务成功但缺档位证据，available 表示该组合的执行维度已核实。<!-- end: selection -->

以当前连接的工具声明和回执为准。派发和续聊前用 `info(section="policy")` 核对允许范围。默认权限足够时沿用默认值。需要额外权限时先核对用户授权和当前路由。只向执行者分享获准材料。

- **参数形状与引用。** `permissions` 必须是对象而不是 JSON 字符串：Codex 传 `{"approval_policy": "never", "sandbox": "workspace-write"}` 等策略允许的组合，Kimi、DSH 和 Antigravity 传 `{"mode": "<获准档位>"}`（如 DSH／Antigravity 的 `auto-approve`、Kimi 的 `auto`）。保持 `dispatch` 与 `followup` 参数干净：`provider`、`workspace`、`permissions`、`constraints` 属于 `dispatch`，续轮用 `followup` 的 `task_id`、`instruction`、`request_key`、`model`、`reasoning_effort` 及门禁意图字段。读 `result` 时保持同一 `task_id`、`operation_id` 与已知 `turn_id`，不要跨轮混读或把不同操作拼在一起。
- **双窗额度检查。** 派发前同时核对 7d 与 5h 窗口：5h 仍为 100% 不代表健康；若 7d 余量偏低、`pace_state="ahead"` 或 `will_exhaust_before_reset=true`，按紧张窗口收紧分工建议，不要继续加派。观测缺失或过期时按 `quota.read` 定向刷新一家；额度只是软建议，仍先过能力硬门禁。
- **本地 skill 兜底与调用审计。** 无法读取本地 skill 文件或需向旧连接核对流程时，用 `info(section="guide")` 读取只读委派流程（不需要调用方身份）；需要查看内部程序探测时用 `info(section="calls", include_probes=true)`。

## 送达和原轮结果

- 保存原 `request_key` 和回执的任务、操作及轮引用。受理、请求写出、原生开工和业务完成各有证据。超时、回包缺失或本地进程退出时，沿原键和原操作查证，保留首次错误。发送或归属待证时避免另起任务或换键重发。同键同输入可找回原操作。确证未执行时才按回执判断是否重试。
- 只有任务 ID 的读取可能落在后续轮。补读完成或观察结束事件时，用 `wait(tasks=[原操作引用], seconds=0)` 固定原操作。补读正文时按原 `task_id` 和 `turn_id` 用 `result`，从 `offset=0` 开始。观察结束时核对 `observation_end_basis`，据原生终态和业务证据判定结果。
- 原生轮已终结但 `final=false` 或正文归属待证时，沿同轮补读。按 `next_offset` 和固定 `snapshot_sha256` 读到 `eof=true`，摘要变动时从首页重读。EOF 只表示当前快照读完。核对 `answer_attribution` 的完整性及最终段归属。正文冲突时带原轮到 `native_record_ref` 所指原件核对，仍缺证就保留原因。可归属的正文可按其证据范围引用。
- 用 `artifact` 读工件时同样固定快照。文件是工作区当前内容，须结合原轮证据核对归属，再按业务标准验收。诊断按原操作或已知 `turn_id` 读 `result(section="diagnostics")`，区分执行故障和读回降级。

## 实际配置

<!-- begin: configuration -->常规派发简报默认按所选配置直接写，无需为汇报专门回查。只在排查异常、审计取证或怀疑配置漂移时按首派和续轮分别核对。同轮提醒或用量已有字段证据或明确缺证原因时可直接引用。否则按原 task_id 与 turn_id 读 result(section="configuration", view="summary")。实际配置看 turn_configuration.effective.fields.<字段>，步骤值取 turn_configuration.effective.steps[] 中同一 step_ref 的 fields。逐字段核对原 task_id/operation_id/turn_id 及 level、value、source。缺证报 unknown 和原原因。请求值和线程设置各按原列报告。<!-- end: configuration -->

## 待答、续聊和停止

有效的 `needs_interaction` 先沿原操作核对原 `request_id`、问题或权限原件、可答选项和用户授权，提醒或状态附带 `request_read` 时可直接按该参数读原件，再按回执用 `respond`。权限需要审阅时按[权限原件](permission-transport.md)核对并提交 `review_sha256` 与 `source_snapshot_sha256`。答复后继续等原轮。答复送达待证时用 `result(section="actions")` 核对原动作。

原轮有匹配终态或确证未发，且没有待答或未决控制时，才用新键 `followup`。Codex 活动轮补指令用 `steer`。写资格冲突时沿原引用查诊断，等原持有者释放并确定写出状态后再决定是否续聊。前轮取消后出现正文归属提示时，检查是否混入迟到尾文。

`cancel` 后核对原轮的停止确认和原生终态。关闭会话后核对关闭与退役状态，并按原轮证据报告业务结果。验收并确认无需续聊后，按 `result` 的 `close_hint` 及时调用 `close(task_id=...)` 清理机枢院自建会话；重复关闭返回 `replayed`。外部纳管（`user_attached`）、用户自有（`user_owned`）或已被用户接管（`taken_over`）的会话只解除委托、不归档或删除原生会话。只需本地解绑而不触碰原生会话时，用 `chancery close --state-dir <STATE_ROOT> <TASK_ID> --local-only --json`（DSH 自建会话未加 `--local-only` 会返回 `native_close_required`；任务仍在执行返回 `task_in_flight`，被其他写者持有返回 `owner_conflict`）。关闭仅用于已终结且无待答、无发送待证的委托；停止执行仍用 `cancel`。

## Codex 回调答复

用 `status` 核对原轮和仍有效的请求。需要原件时按回执的 `request_read` 或 `result(task_id=..., request_id=..., offset=0)` 读取。按当前请求回执提供的答复字段处理：命令审批选原菜单项；无选项权限表单（`mcpServer/elicitation/request`）提交 `action`（`accept` 时附 `content`）且不传 `option_id`，并一并提交 `review_sha256` 与 `source_snapshot_sha256`。文件系统授权限于当前轮原请求中用户已批准的子集。原命令菜单若提供会话级、执行规则或网络策略选项，分别核对其授权。撤回或过期时回读当前状态。答复受理、写出和原生确认分别核查，回调不支持或绑定失败时沿原轮读诊断。

## 宿主提醒

按回执的 `host_action` 在原宿主上下文启动通道，`can_end_turn=true` 时可结束调用轮。收到提醒后沿 `read` 回查。提醒缺失、降级或绑定待证时按原派发回执等原操作。DSH 定时回查用原连接，只在回执允许时按给定时间续登。

- <!-- begin: agy -->Antigravity CLI 可作调用方和执行者。用 info(section="agents", provider="agy") 查首派前的认证与组合。CLI 和 ACP 菜单能唯一对应时用 combination_dispatch。Antigravity 收到 pending_binding 后，在原对话按 host_action 启动后台命令。宿主确认命令已在后台运行后即可结束本轮，等命令退出唤醒。后台命令使用原回执的状态根和票据，通过 ANTIGRAVITY_CONVERSATION_ID 绑定原对话。要核对监听是否存活，优先使用 status_read，回执未提供时用 read，看到 can_end_turn=true 即可结束本轮。到期后在原对话重挂原命令。醒来沿提醒的 read 读取，绑定待证时用派发回执的 read 查原轮。后台命令及读回参数请留在原对话。<!-- end: agy -->
- <!-- begin: codex_completion -->Codex 完成提醒保留 ref、read、prompt_terminal 和 final。正文待核时沿 read 回查原轮，正文核实后会补发同一原轮的后续修订。正文归属冲突时按最终提醒对照 final_reason。<!-- end: codex_completion -->
- Antigravity 若每次执行 `chancery hook watch` 都提示审批，可在原对话的 `/permissions` 允许列表加入 `unsandboxed(<install-dir>/bin/chancery hook watch)`（替换为实际受管安装根），再按回执重挂原命令；未获批准时遵循宿主原生审批。
- Codex 桌面在收到提醒的原线程回读通知，分批时沿 `next_read` 续读。疑似重叠时先查原通知 ID 的当前待办，按原操作和事件修订核对。回包裁剪时缩小批次或分页重读。分页或回读确认待证时，同一事件仍可能再次提醒。漏收时按原轮手动等待。

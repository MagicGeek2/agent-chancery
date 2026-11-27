# 操作细节

## 就绪与查找任务

- `info()` 查三家就绪信息，也可按 `provider` 筛选 `kimi`、`dsh` 或 `codex`。`section="installation"` 查安装和 Kimi、DSH 的权限策略。`"source"` 查已加载源码身份。`info()` 给当前候选，`section="agents"` 查服务路由和排除原因。安装探测只确认本地可见事实。`section="calls"` 可用 `cursor` / `limit` 查调用记录。
- `tasks(provider=..., cursor=..., limit=...)` 按 `next_cursor` 找回任务，默认查询整个状态根，省略 `provider` 查三家。`scope="mine"` 用已核实的会话或当前连接筛选，范围见 `scope_basis`。`next_cursor=null` 为末页。后续调用沿原 `task_id` 定位 Provider。
- 三家都可在 `dispatch` 中传 `context` 和 `model`。`constraints` 只用于 DSH，`reasoning_effort` 用于 DSH 和 Codex。显式覆盖使用原生实际支持的值。`result(task_id=..., section="configuration")` 对 Kimi 和 DSH 给原生协商菜单，对 Codex 给请求值和已取证设置。
- Codex 的 `permissions` 默认沿用原生设置。派发前查服务实际使用的 `--codex-allow-permission` 参数，另有始终可用的 `native/native`。`setup` 报告的 `permissions.codex_allowed` 列出这次传入的 `--allow-permission` 值，预检时也会列出。显式选择非 `native` 项后，从 `status` 或 `result(task_id=..., section="configuration")` 查请求值、已取证的生效值和诊断。沿用原生默认时，`status` 可省略 `permissions`。用配置节查已取证的 `sandbox` 和 `approval_policy`。
- Kimi 默认用 `yolo` 自动处理常规权限，敏感权限仍可能待答。`default` 使用交互审批，`auto` 关闭结构化提问。DSH 按配置用 `auto-approve`（默认）或 `reject` 处理原生权限。

## 等待、产物与诊断

- `status(task_id=...)` 查任务当前轮。单任务 `status` 或 `wait` 可附同任务的 `since_revision`。混合等待用 `wait(tasks=[{"task_id":"<TASK>","operation_id":"<OP>","turn_id":"<TURN>"}], seconds=25)`，按需要加入其他任务。每项必填 `task_id`，可加原 `operation_id` 或 `turn_id`，两者同时给时须绑定同一轮。没有原轮的项省略 `turn_id`。分别处理 `completed`、`in_flight`、`needs_interaction` 和 `unknown`。`seconds=0` 取一次快照。
- 用 `acceptance` 查受理，用 `write_status` 查写出。`written` 表示请求帧已完整写出。`native_prompt_send_unknown=true` 表示发送或原轮归属待证。用 `native_start_evidence` 核开工，保留原请求键和任务、操作及已取得的轮引用。
- 有 `prompt_terminal=true` 时，核 `terminal_kind` 与 `stop_reason` 判断原轮怎样结束。批量等待中 `unknown` 项的 `observation_ended=true` 指本地观察结束；单项 `wait` 和 `status` 直接查 `observation_end_basis`。单项 `wait` 可能因正文进展、修订或回调诊断提前返回，DSH 已有正文也可能反复触发返回。原生终态与正文完整分别判断：`final=false` 或归属待证时沿同一轮补读。`eof=true` 表示当前快照已读完。用 `final` 和原生终态一起判断结果。需要排查时用 `result(task_id=..., section="diagnostics")` 找原操作的错误，用 `section="actions"` 查动作送达。如需核原轮身份，读 `section="turns"`，它和 `answer` 支持按 `turn_id` 选历史轮。投影暂未追上时，沿原轮有界等待。
- Codex 正文证据有冲突时，按原 `task_id` 和 `turn_id` 用 `result(task_id=..., turn_id=..., offset=0)` 读正文首页。从 `answer_attribution` 取得 `reason` 和 `native_record_ref`，带上原轮引用去原生线程核对。
- `artifact(task_id=..., relative_path=..., offset=0)` 读工作区内当前普通 UTF-8 文件；路径须为相对路径，不接受绝对路径、父级跳转或越出工作区的链接。Kimi 整文件上限 8 MiB，缩小分页不能绕过。按 `next_offset` 和固定 `snapshot_sha256` 读到 `eof=true`。`result` 和 `artifact` 的 `limit` 以 Unicode 字符计，范围为 1–16,000。结合原轮结果判断产物归属和正确性。

## 提问与续聊

Kimi 表单支持封闭对象中的文本、单选和字符串多选，不支持任意 JSON Schema 或 URL 问答；不适用时按用户决定 `decline` 或 `cancel`。DSH 策略只选唯一合法的 `allow_once` 或 `reject_once`。找不到唯一合法选项时会取消权限回调。取消答复完整写出且同轮尚无原生终态时，`status` 的 `observation_end_basis.local_end.reason` 可能显示 `native_permission_policy`。用 `result(section="actions")` 按 `request_id` 核对答复的 `write_status`。

Kimi `pending_requests` 中 `method="session/request_permission"` 的 `kind="question"` 是原生选项式提问。用当前题的原 `option_id` 回 `respond`。`method="elicitation/create"` 时用 `action="accept"` 和符合 `params.requestedSchema` 的 JSON 对象 `content`，或按用户意思用 `decline` / `cancel` 且省略 `content`。问题答复省略权限摘要。答复后继续等原轮，送达未知时沿原答复查看凭据。

`followup` 需要原 prompt 有匹配终态或确证未发，且没有待答或未决控制。Kimi 和 DSH 跨进程时由服务核旧 owner、原会话身份和原日志，符合条件后恢复。每次 Kimi 续轮都检查可能出现的 `answer_attribution`：同连接、同会话的前轮终态尚不可见且片段缺有效 `messageId` 时，重叠正文保留原始记录、不计入新轮，标 `unknown/native_message_id_absent`；前轮已取消、按顺序归入的片段可能带迟到尾文，标 `limited/previous_prompt_cancelled`。

Codex 已有可写连接时，服务沿用该连接。需要重新取得写资格时，服务向原生 Codex 请求恢复并核对原线程。服务在确认线程空闲后才发新轮。收到 `native_owner_conflict` 或恢复回包无法核对时，沿原引用读取诊断。原持有者释放写资格后，可为确证未写出的操作用新键显式续聊。续轮沿用首次派发显式的模型、推理强度及任务权限。活动轮需要补充指令时，用 `steer`。遇到 `operation_unsettled` 或 `recovery_unavailable`，查看原轮及诊断。同键同输入只找回原操作，发送未知时保留原引用。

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

`cancel(task_id=...)` 请求停止原轮。后续用 `wait` 或 `status` 核对原 `operation_id` / `turn_id` 和 `native_stop_confirmed`。在尝试发送前就取消的任务可确证 `prompt_not_sent`。Codex 的取消以同轮原生 `interrupted` 终态确认，且不支持 `close`。`close(task_id=...)` 是 DSH 的独立操作，授权后调用并读 `native_session_closed`。原轮结局继续用原轮终态和结果判断。活 owner 冲突时沿原连接观察。动作用 `delivery` 判断受理、写出和原生确认，未知送达保留原凭据。

## 宿主提醒

- **Claude Code** 的交互式 hook 唤醒启用后，从 `claude_wakeup` 追踪登记。任务省略 `progress_interval_seconds` 时，审阅为 `ready`、原生日志尾部和已投影位置吻合且整行在上限内，提醒会带 `permission`。开启进展提醒时，凭请求引用用 `status(task_id=...)` 查当前待答和审阅。机枢院为 `asyncRewake` 设置的内联阈值为 65,536 B，计含换行的整条 UTF-8 stderr 行。按 `permission` 的范围核对授权后，用 `respond_args` 和选定的原 `option_id` 答复。权限待审、尾部无法核对或超限时，用 `status(task_id=...)` 读待答并核对原操作、轮和请求。已接收但尚未追加到日志的更新可能使内联过时，答复返回 `permission_changed` 时重新读原请求并核对授权。Codex 待答提醒带原请求引用，按[Codex 回调答复](#codex-回调答复)核查和处理，不套用 Kimi 的审阅参数。完成用 `result` 读原轮答案。观察结束用 `wait(tasks=[原轮引用], seconds=0)` 读 `observation_end_basis`。hook 超时、输出不确认或非交互宿主时继续 `wait`。
- **Codex 桌面** 在收到提醒的原线程调用 `wait(notification_id=..., seconds=0)`。忙时由 `Stop` 续写原轮，回包审计晚到时也在原轮提示。只有最近一轮由正常 `Stop` 放行且仍空闲时才入队。中断后停发新队列提醒，下一次对话结束时 `Stop` 会在该轮提示仍需处理的待办。中断期间尚未投递的待办给出 `hook_turn_interrupted` 和 `fallback=wait`，可主动按原任务 `wait`。`awaiting_turn_completion` 表示正在等本轮结束。三个 hook 须一起安装。缺 `Stop` 或 `Interrupt` 可能漏掉空闲唤醒。`pending` 是当前待办，`processed` 给处理凭据，`unknown` 给待证原因。`confirmation_pending` 的 `reply_basis` 给最新代的同线程完整答复回包和原生写出凭据，取得原生确认后进入 `processed`。经本线程写出答复的请求有未解决新代时，仍可从同线程通知读到。DSH 自动答复不产生交互提醒。待答用 `status` 核查原请求，完成用原 `turn_id` 读答案，观察结束用 `wait(tasks=[原轮引用], seconds=0)` 取依据。`queued` 表示 CLI 确认收件，`prompt_seen` 表示轮首见到标记。`stop_output` 表示指令已写出，宿主是否采纳始终为 `host_adoption=unknown`。读过通知仍有审计记录。轮首未见标记时，认领超过 5 秒且认领后已有一轮正常结束，也会释放名额。即使发送和 hook 都成功，或发送进程停顿超过 CLI 超时上限，每次按时间释放也可能多留一条提醒、多开一轮。旧通知带 `possible_overlap=true`、`release_reason` 和 `fallback=wait`，仍可读到当前待办。没有按时间释放时，每线程最多一条未取提醒。`queue_send_deadline_elapsed` 表示 CLI 未调用，这次没有唤醒，照常按原任务 `wait`。手动粘贴完整提醒正文不在保证范围内。
  普通 `wait` 的读前登记遇状态库写锁最多等 25 毫秒，跳过登记后仍照常读取，但消费记录尚未落库时可能多开一轮过时提醒。轮首未见标记且认领超过 5 秒、其后已有一轮正常结束时，名额按时间释放；发送进程停顿超过 CLI 的 4 秒超时也可能留下旧提醒。每次按时间释放最多多留一条提醒。缺可信轮边界或 hook 未受信时可能漏唤醒；按原轮 `wait`。关闭提醒后读取工具不写 Codex 提醒记录。
- **Codex 读取类消费** 要求回包含原轮终态或观察结束的判定字段、绑定同一线程、完整写出且不超过 32,768 B，按含换行的完整 stdout JSON-RPC 帧计。`tasks` 逐项核对，`cancel` 也按回包字段判断。`result` 的 `diagnostics`、`observation` 和 `turns` 可以分页读取；只有该次回包从 `offset=0` 到 `eof=true`、在单帧构成完整可解析 JSON 时才符合消费判据。分页读取不计这类消费，原事件可能再次提醒。在原线程补读时，只给 `task_id` 的 `status` 和 `wait` 读取当前轮。补读历史轮的完成事件，可用 `result(task_id="<TASK>", turn_id="<TURN>", offset=0)` 读答案。完成或观察结束事件也可用 `wait(tasks=[{"task_id":"<TASK>","operation_id":"<OP>","turn_id":"<TURN>"}], seconds=0)` 按原引用补读。观察结束的依据在 `unknown` 项的 `observation_end_basis`。原引用没有轮 ID 时省略 `turn_id`。宿主还可能按自己的正文预算裁剪回包。超限、写出不完整、回包报错或缺少原线程绑定时，原待办仍可通过提醒读回。回包裁剪时，按原引用用较小的 `wait(tasks=[...], seconds=0)` 批次或调小 `result` 的 `limit` 重读。提醒无确认时沿原任务继续等。

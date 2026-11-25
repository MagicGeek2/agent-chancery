# 机枢院使用说明

机枢院通过 MCP 把任务交给你已安装并登录的 Kimi Code、DeepSeek Harness（DSH）或 Codex。你可以在 Codex 或 Claude Code 里委派、等待、答复交互，再取回结果。同类委派使用调用方自带的 SubAgent；机枢院拒绝已识别的同类派发和续聊，同类任务仍可读取。调用方身份无法识别时会记录为未知；握手与显式身份冲突时拒绝写操作，读取仍可用。

## 安装与配置

准备 Python 3.11 或更高版本、`uv` 和要使用的 Provider。如果手头有 wheel，单独建一个环境安装。如果使用对应版本的源码，在源码根同步环境。

App 启动的服务可能不继承 shell 的 `PATH`。采集 DSH 压缩会话日志（`.zstd` 或 `.zst`）时，机枢院采集进程须能从自己的 `PATH` 找到 `zstd`，否则该笔用量记为 `unknown_missing_zstd`。采集进程能执行 `zstd` 后，可补采原轮用量，无需重派任务。

```sh
# 从 wheel 安装，在准备存放环境的目录运行
uv venv --python '>=3.11'
uv pip install --python .venv/bin/python "<WHEEL_PATH>"

# 从源码安装，在对应版本的源码根运行
uv sync --locked --no-dev
```

安装后用 `.venv/bin/chancery --help` 确认入口。下文的 `chancery` 指这份可执行文件。如果它还不在 `PATH`，执行命令时用实际路径。

从 v0.2.2 切换前，先处理旧任务里的在途操作和待答请求。为 v0.2.4 选择一个新的私有状态目录。保留旧安装和旧状态，需要回看历史时用旧版本连接原目录。两种宿主可以共用同一个状态目录。

从 v0.2.3 切换前，先按[切换与回滚](#切换与回滚)处理在途任务、备份和回退。状态根须是当前用户的实体私有目录，初装可选空目录。

用对应宿主的命令打印模板。`<CHANCERY_BIN>` 和 `<STATE_ROOT>` 分别填入已安装的可执行文件和私有状态目录的实际路径，使配置在其他项目中也能找到它们。

```sh
.venv/bin/chancery config --client codex --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
.venv/bin/chancery config --client claude --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
```

- Codex 将输出的 `[mcp_servers.agent_chancery]` 表合并到调用方的 MCP 配置；项目级入口为 `.codex/config.toml`。生成模板时可用 `--cwd` 指定服务工作目录。`--startup-timeout-sec` 和 `--tool-timeout-sec` 默认为 15 秒和 45 秒。调整工具超时时，为最长 25 秒的 `wait` 留出回包时间。默认允许并发工具调用，可用 `--no-supports-parallel-tool-calls` 关闭。
- Claude Code 可执行输出的用户级 `claude mcp add` 命令，或者把项目级片段合并到调用方项目的 `.mcp.json`。任选一种即可。

旧版手写配置可重新生成模板，或在 `serve` 参数中按实际调用方加 `--caller-family`。Codex 和 Claude 模板自动写入身份。MCP 客户端在 `initialize.params.clientInfo.name` 中自报名称，已识别的家族与名称逐对为：`claude` ↔ `claude-code`、`codex` ↔ `codex-mcp-client`、`kimi` ↔ `kimi-code`、`dsh` ↔ `dsh-mcp-client`。旧配置的客户端如果已自报可识别名称，可以继续沿用。首次有效 `initialize` 固定该连接身份。身份未知时仍可派发，但同类保护无法依未知身份生效；声明与已知握手冲突时，写操作返回 `caller_identity_conflict`，读取仍可用。修正声明后重新连接。已识别的同类派发与续聊在受理和原生写出前返回 `same_provider_delegation`，应使用原生子代理。

`config` 只打印模板。合并配置后重新加载调用方，在当前聊天调用 `info()` 核对机枢院版本和 Provider 是否可用。`info(section="installation")` 可查看安装探测和策略，账号登录与模型访问由实际委派确认。

| `config` 和 `serve` 的选项 | 何时使用 |
| --- | --- |
| `--kimi-binary`、`--dsh-binary` | 默认从 `PATH` 找 `kimi` 和 `dsh`。宿主找不到程序时，填用户已安装的程序路径。脚本安装的 DSH 若依赖 `node`，服务进程的 `PATH` 也要能找到它。 |
| `--codex-binary`、`--codex-home` | 指定被调用的 Codex 程序及其 home；前者默认从 `PATH` 找 `codex`，后者只为子进程设置 `CODEX_HOME`，省略时继承环境。工作目录由 `workspace` 指定。驱动运行 `codex app-server --listen stdio://`，需要原生支持 `experimentalApi` 和分页历史，不自动回退到 `exec`。 |
| `--codex-queue-binary` | 指定 Codex 桌面提醒的发送程序，与被调用程序选项分开。 |
| `--dsh-home` | 指定 DSH 使用的 home，默认取 `DSH_HOME` 或 `~/.dsh`。 |
| `--kimi-permission-mode` | 默认 `yolo`，自动处理常规权限，仍可能提出敏感权限或业务问题。`default` 使用交互审批，`auto` 用于无人值守并关闭结构化提问。 |
| `--dsh-permission-policy` | DSH 发出权限请求并提供选项，机枢院按配置选择并写回。默认 `auto-approve` 选唯一合法的 `allow_once`，`reject` 选唯一合法的 `reject_once`。没有唯一可用选项时，机枢院取消权限回调，原轮终态另查。答复完整写出可记录 `native_permission_policy`。 |

将对应版本源码中的 [agent-chancery skill](../.agents/skills/agent-chancery/SKILL.md) 整个目录带入调用方项目。Codex 放在 `.agents/skills/`，Claude Code 放在 `.claude/skills/`，也可放在个人的 `~/.claude/skills/`。目录要包含 `references/`，调用方会在需要时读取。

### Kimi Code 调用方

Kimi Code CLI 2.6.0 至 2.7.3 的首个会话即使在 `/mcp` 中显示机枢院已连接，模型也可能看不到它的工具。第二会话的操作步骤如下，实测权限模式和启动设置见[0.2.4 发布说明](releases/v0.2.4.md#已知缺陷和使用限制)第 2 条。

1. 在已信任工作区的 `.kimi-code/mcp.json` 中配置机枢院的 stdio 服务，设为 `deferred:false`。
2. 启动 `kimi acp`，在首个会话中用 `/mcp` 确认机枢院已连接，并保持这个会话打开。
3. 在同一 Kimi 进程和工作区创建第二个 ACP 会话，用这个会话发业务请求。

### Claude Code 唤醒

为交互式 Claude Code 生成配置时加 `--claude-hook-wake`。更新 MCP 配置，并将输出的两条 `PostToolUse` hook 一起合并到项目的 `.claude/settings.local.json` 或用户的 `~/.claude/settings.json`，任选一处。MCP 和 hook 使用同一个安装入口和状态目录。MCP 服务名不是 `agent_chancery` 时，两条 hook 的 matcher 中的服务名都要改成实际名称。

机枢院为 `asyncRewake` 设置的权限内联阈值为 65,536 B，按含换行的整条 UTF-8 stderr 行计。当前审阅为 `ready`、原生日志尾部和已投影位置吻合且整行在上限内时，hook 把待答项放进提醒的 `permission`。确认用户授权后，用其中的 `respond_args` 和原 `option_id` 直接答复。

当前代审阅还没发布时，hook 会短暂等待并重查。等到上限仍未发布、审阅需要复核或读原件、日志尾部无法核对或整行超限时，提醒带原引用。用 `status(task_id="<TASK>")` 读待答并核对原操作、轮和请求。收到完成提醒时，用原轮的 `turn_id` 读答案。观察结束用 `wait(tasks=[原轮引用], seconds=0)` 读 `observation_end_basis`。hook 超时、未收到提醒或使用非交互宿主时，继续 `wait`。

Codex 待答提醒带原请求引用，而非 Kimi 权限审阅。用 `status` 核对当前请求与原轮，必要时用 `result(task_id="<TASK>", request_id="<REQUEST>", offset=0)` 读详情，再按[Codex 回调答复](../.agents/skills/agent-chancery/references/operation-details.md#codex-回调答复)处理；非阻塞请求不会让轮停住。DSH 策略自动答复没有人工权限待答提醒。

独立 hook 依据已落盘的记录。MCP 已接收但尚未追加到日志的更新，可能使内联权限过时。若答复返回 `permission_changed`，回读原请求的当前审阅并重新核对授权。

hook 写完 stderr 整行后才请求唤醒。首字节写出前若等待过管道可写，hook 撤销本次认领，按当前状态重新挑选事件并生成整行。写入沿用 stderr 原有模式，显式等待可写使用 watch 的截止时间。首字节写出后继续补齐这行。写不完时，hook 撤销这次投递认领。后续 hook 可以重新提醒，也可以用 `wait` 读原事件。已经写出的残行可能留在 stderr。

关闭时移除机枢院的两条 hook 和 MCP 参数里的 `--claude-hook-wake`，然后重新加载宿主。

### Codex 桌面提醒

运行下面的命令生成配置。将 MCP 表和三个同步 hook 一起合并到受信项目的 `.codex/config.toml`，保留已有的 MCP 和 hook。必须一起安装 `UserPromptSubmit`、`Stop` 和 `Interrupt`，安装一处即可。在 Codex 的 Hooks 设置里审阅并信任三条命令，再重新加载项目。宿主找不到 `codex` 时，另加 `--codex-queue-binary "<CODEX_BIN>"`。

```sh
chancery config --client codex --codex-desktop-notify --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
```

收到提醒后，在原线程调用 `wait(notification_id="<NOTIFICATION_ID>", seconds=0)`。待答用 `status` 核对原操作、轮和请求；完成用原 `turn_id` 调 `result`。观察结束时，按原轮引用用 `wait(tasks=[原轮引用], seconds=0)` 读依据。

没有提醒时，按原任务或原轮引用继续 `wait`。中断后暂不发送新队列提醒，下一轮正常结束时再提示待办；缺少可信轮首、轮末或 hook 未受信时可能无法自动唤醒。

在 Codex 桌面点“停止”后，如果已排队的消息还没开始，请在原线程点一次“继续”，无需重新发送。

排查重复提醒时，先按原通知 ID 读当前待办；`possible_overlap=true` 表示旧提醒可能与新轮重叠。队列状态、消费条件与常见降级见[操作细节](../.agents/skills/agent-chancery/references/operation-details.md#宿主提醒)，待办仍可按原轮读取。

关闭时移除这三个机枢院 hook 和 MCP 的 `--codex-desktop-notify`，再重新加载宿主。

#### 已知限制

Codex CLI 0.170.0 的 Code Mode 单块纯文本实测和桌面核心 0.169.1 的默认设置分别支持 40,000 B 正文（10,000 个估算 token）的预算。它是宿主给模型的正文预算，与机枢院按含换行完整帧计的 32,768 B 提醒消费阈值不同。`max_output_tokens` 更小时，较小回包也可能被截断。

### Codex 被调用线程

被调用的 Codex 使用用户环境及受信项目设置，可能加载已有 MCP 和 hook。一次测试中，被调用线程可在 Codex 桌面搜索找到，没有自动出现在“最近”或项目组；从搜索打开后可在“最近”找到。被调用线程再连机枢院时，已识别的 Codex → Codex 被拒，对 Kimi 或 DSH 的异类委派走普通路径。机枢院的三个桌面 hook 不为已登记的被调用线程产生调用方提醒。

## 委派与读取结果

可以直接对调用方说「用机枢院把这个项目的测试失败交给 Kimi Code 排查，给我原因和验证方法」。调用方会先派发，等原轮结束后读取结果。

```text
dispatch(provider="kimi", workspace="<PROJECT_DIR>", instruction="排查失败的测试并说明原因", request_key="<STABLE_REQUEST_KEY>")
wait(tasks=[{"task_id":"<TASK_ID>","operation_id":"<OPERATION_ID>"}], seconds=25)
result(task_id="<TASK_ID>", turn_id="<TURN_ID>", offset=0)
```

`provider` 可用 `kimi`、`dsh` 或 `codex`。工作区必须已存在；相对路径按 MCP 服务的工作目录解析。`constraints` 只用于 DSH；`reasoning_effort` 可用于 DSH 和 Codex。Kimi、DSH 的 `result(section="configuration")` 可查看原生返回的协商菜单。Codex 派发可指定 `model` 和 `reasoning_effort`；该节给请求值及已取证设置，不提供可选值菜单。Codex 的审批、审批路由和沙箱在原生配置中设置。

用 `status`、`wait` 或 `result` 的命名 `section`（如 `diagnostics`）核对同一 Codex 操作的 `acceptance`、`write_status` 和 `native_prompt_send_unknown`，以回包的 `operation_id` 为准。用 `result(task_id=…, request_id=…)` 读权限详情时，详情引用和分页回包均不包含这三个字段。

| 字段 | 读法 |
| --- | --- |
| `acceptance` | 操作的受理状态。`recorded_before_native_start` 表示新任务在原生启动前已受理，`followup_recorded_before_native_send` 表示续聊在原生发送前已受理。`native_prompt_send_unknown` 表示发送或原轮归属尚未确认。 |
| `write_status` | 开轮请求的写回执。`not_started` 表示尚未尝试，`not_written` 表示确证未写，`written` 表示整帧已写出，`unknown` 表示写出情况待证。动作明细见 `result(section="actions")`。`result(section="diagnostics")` 中同一操作条目的写回执在 `delivery.write_status`。 |
| `native_start_evidence` | 已绑定原轮的开工原生证据；查看 `kind` 和 `native_record_ref`。为空表示尚未证实，不能据此断言开工。 |
| `native_prompt_send_unknown` | 布尔值，与 `acceptance=native_prompt_send_unknown` 对应。若同时为 `write_status=written`，整帧已写出，原轮归属仍待证。保留原 `request_key`、`task_id` 和 `operation_id`，用批量 `wait` 查同一操作，并核对诊断和 `native_start_evidence`。有 `turn_id` 后沿原轮读取。查证期间不要重发业务。 |
| `pending_requests`、`pending_requests_limitation` | 当前可操作待答及不可观察或投影未追上的限制；DSH 的策略自动答复看动作和原始事实，不显示人工权限待答。 |
| `prompt_terminal`、`terminal_kind`、`stop_reason` | 原轮是否达到原生终态及原因；用 `result(section="turns")` 核轮身份。 |
| `observation_end_basis` | 本地观察结束的依据，单项查询及 `status` 直接读取；批量等待在 `unknown` 项中读取。诊断见 `result(section="diagnostics")`。 |

保存受理回包里的 `task_id`、`operation_id` 和可得的 `turn_id`。后续工具按任务 ID 找到 Provider。重复提交同一请求时，使用原参数和原 `request_key` 取回原操作。每次新指令用新键。

`wait` 最多等 25 秒，超时只结束本次等待。上例用派发回包的 `task_id` 和 `operation_id` 固定原轮；还可加已绑定的 `turn_id` 或其他任务。`in_flight` 继续观察；`needs_interaction` 先处理待答再等原轮；`unknown` 查原引用及诊断，保留未知；从匹配原 `operation_id` 的 `completed` 项取得 `turn_id`，核 `prompt_terminal`、`terminal_kind` 和 `stop_reason`，再用该轮读取正文。单项 `wait(task_id=...)` 读取当前轮，正文进展、新修订或回调诊断都可能使它提前返回，DSH 已有正文也可能反复触发返回。原生终态不证明正文完整；`final=false` 或归属待证时沿原轮继续补读，仍无法确认就保留未知。`eof=true` 只表示读到当前快照末尾，`final=true` 也要结合终态判断业务是否成功。

长答案按 `next_offset` 读至 `eof=true`，每次续页带首页的 `turn_id`，并核对 `snapshot_sha256`。摘要变化时从 `offset=0` 重读。宿主裁剪回包时调小 `limit` 补读。历史轮次先用 `result(task_id="<TASK_ID>", section="turns")` 找到对应 `turn_id`。工作区里的当前文件用 `artifact(task_id="<TASK_ID>", relative_path="<FILE>")` 读取，同样按分页读到末尾。路径须是工作区内的相对路径，并解析为普通 UTF-8 文件；绝对路径、父级跳转和越出工作区的链接被拒。Kimi 的整文件上限为 8 MiB，调小页长不能绕过这个上限。

## 权限和提问

从 Claude 的内联提醒、`status` 或 `wait` 取得 Kimi 当前待答项。先核对原请求范围与用户授权，再选审阅给出的原选项。

- `ready` 给出完整操作范围和 `respond_args`。已有授权覆盖该范围时，加上原 `option_id` 直接 `respond`。这条路径用当前审阅摘要，无需额外读取原件。
- `full_read_required` 要先读完固定的原权限请求及有序更新。核对授权后，用原 `option_id`、`review_sha256` 和 `source_snapshot_sha256` 答复。
- `review_required` 表示当前范围仍待查。需要查明原因时读取原件，等当前请求重新具备允许条件前，可选择有效的原拒绝项或保留待审。

允许答复会先核对审阅，并在写出首字节前复核已接收的更新。任何答复都可能因前沿推进返回 `permission_changed`，包括拒绝项。此时本次答复确证未发，用 `status` 或 `wait` 回读同一请求并核对授权，再按当前参数答复。原生协议按原回调的请求 ID 绑定答复，尚在管道中或还未发出的更新可能在这次复核后才到达。

需要原件时用 `result(task_id="<TASK_ID>", request_id="<REQUEST_ID>")` 取 `snapshot_ref`。原样执行返回的 `reader.argv`，在末尾加 `reader.output_argument` 和工作区内尚不存在的新输出文件路径，避免覆盖已有文件。返回的命令以隔离模式使用当前安装的解释器，无需激活环境。没有本地 reader 时，用同样的 `result` 参数加 `offset=0` 读取原文分页，固定同一 `snapshot_sha256` 读至 `eof=true`。按原绑定核对请求与全部有序更新。完整参数见[权限原件读法](../.agents/skills/agent-chancery/references/permission-transport.md)。

Kimi 的结构化表单支持封闭对象中的文本、单选和字符串多选，`content` 还须满足原 `requestedSchema`；不支持任意 JSON Schema 或 URL 问答。明确拒答或取消表单时，用 `action="decline"` 或 `action="cancel"`，省略 `content`。选项式提问用原 `option_id`，省略权限摘要。答完后继续等同一轮。DSH 把业务问题放在普通答案里，原轮结束后用 `followup` 回复。

Codex 的五类回调使用各自的答复形状，不提供 Kimi 的 `respond_args`；只有命令审批使用原 `option_id`。先核原轮、原请求和授权，再按[Codex 回调答复](../.agents/skills/agent-chancery/references/operation-details.md#codex-回调答复)操作。`item/permissions/requestApproval` 只授予当前轮原文件系统请求的子集，不支持网络授予或会话授权；命令审批若原菜单提供经核验的会话、执行规则或网络策略选项，按该选项的授权范围判断。URL/challenge、动态工具及旧协议或账户类回调不支持。

## 续聊、取消与找回

原轮结束或已确证未发送，又没有待答请求或未决控制动作时，用 `followup(task_id="<TASK_ID>", instruction="<NEXT_INSTRUCTION>", request_key="<NEW_KEY>")` 在原会话继续。Kimi 和 DSH 连接断开后，服务会在可核实旧连接已释放且原会话可恢复时续用。发送状态未知时，保留原任务和请求键，先读 `status` 与 `result(section="diagnostics")`。每次 Kimi 续轮都检查可能出现的 `answer_attribution`：若同连接、同会话的新轮开始时上一轮终态尚不可见，无有效 `messageId` 的重叠正文保留在原始记录、不计入新轮，归属为 `unknown/native_message_id_absent`；上一轮已取消而按顺序归属的片段可能夹带迟到尾文，标为 `limited/previous_prompt_cancelled`。

Codex 断开后，服务会向原生 Codex 申请恢复原线程的写资格，并在发送前确认线程空闲。原线程已有活跃写者时，本次操作显示 `native_owner_conflict` 和 `not_written`。用原键可以查回这次操作。原持有者释放写资格后，可以用新键发起一次显式续聊。恢复应答无法核对时仍可读原轮及诊断。本地退出记录用于排查进程和资源。没有同轮终态证据的原操作仍为未知。续轮沿用首次派发时显式指定的模型和推理强度。

Codex 原轮已有终态但正文仍显示 `final=false` 时，可以用按原轮的 `wait` 或正文 `result` 首页触发后台只读补查，再用同一 `turn_id` 回读。补查沿用已有的重试间隔，第一次查询可能读到补查前的快照。查权限详情及其续页时，旧答仍按后台计划补查。若同一轮的实时与历史最终正文不一致，到 Codex 原生线程核对。

停止当前轮用 `cancel(task_id="<TASK_ID>")`。继续查看原轮，区分指令明确未发送、原轮结束和结局未知。Kimi 或 DSH 原轮的停止原因是 `cancelled` 且 `native_stop_confirmed=true` 时，可以确认原生取消。Codex 的取消须以同轮原生 `interrupted` 终态确认，取消回包本身不证明中断成功；Codex 不支持 `close`。DSH 会话用 `close(task_id="<TASK_ID>")` 关闭，回读 `native_session_closed` 确认结果。关闭后仍可读旧答案。若另一 MCP 进程仍持有任务，用原进程所在的连接执行控制。

在 Codex 桌面取消 DSH 任务时，如果 App 拒绝取消，本次 `cancel` 未送达机枢院。用 `status` 查原任务，或用 `wait` 按原轮引用查询。原轮已结束时，核对原生停止原因。

忘记任务 ID 时，可用 `tasks()` 列任务，或按 `provider` 筛选。需要续页时将 `next_cursor` 传作下一页的 `cursor`。

## 切换与回滚

1. 切换前核对在途任务和待答，保留发送未知的原引用；停止所有共用该根的 MCP、hook 和其他访问进程。用旧版 `state backup` 备份并用 `state verify` 验证切前归档，保存在状态根外。
2. 需要回滚时，先停止新版同根进程，用新版 `state backup` 保存切后**完整归档**并用新版 `state verify` 验证，保存在状态根外。它包含新任务，也包含旧任务续轮、迟到用量和回执。
3. 用旧版 `state restore` 把已验切前归档恢复到独立空状态根，将 MCP 与 hook 都改用旧版入口和恢复出的状态根，再抽查原任务。旧版不识别现用根时不要覆盖它。旧版只能读取切前截点；如需查切后记录，先用新版把切后归档恢复到另一个空根，再从该根读取。[恢复命令示例](#状态维护)

同库串行切换曾在隔离夹具中验证；使用现有状态根前需结合实际状态另行确认。

## 状态维护

维护命令处理整个状态目录。服务在线时外部 SQLite `locking_mode=EXCLUSIVE` 会得到 `SQLITE_BUSY`；做此类诊断前先停止同根服务。备份、整理、恢复和中断处理前，先结束正在使用该目录的 MCP 服务、hook 和其他状态访问进程。按所在卷预留备份、暂存和恢复时新旧数据并存的空间。备份包含机枢院保存的任务、权限原件、用量和提醒回执。Provider home 和调用方原始日志仍在各自的位置。

```sh
chancery state backup --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
chancery state verify --backup '<BACKUP_FILE>'
chancery state compact --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
chancery state restore --state-dir '<STATE_ROOT>' --backup '<BACKUP_FILE>' --backup-dir '<BACKUP_DIR>'
chancery state recover --state-dir '<STATE_ROOT>'
```

`backup` 生成并校验备份，`verify` 可以单独验包。`compact` 整理空间并保留整理前备份。`restore` 用已验证备份恢复到指定截点，目标已有状态时会先备份它。`--backup-dir` 必须指向状态目录之外，省略时使用状态目录外的同级位置。维护中断时用 `recover` 按已保存的阶段记录处理。恢复后重新打开宿主，抽查所需任务和原结果。

`restore` 接受不存在的路径、空目录或可识别的状态根，目标里只有备份文件时，可把备份移到目标目录外以腾空目标，或改用另一个空目录。

## 用量报告

原生结算随任务自动采集，迟到的记录可补入。Codex 被调用账目与调用方的 Codex rollout 分开。被调用方 token 按已绑定原生线程和轮的累计快照差分。缺可信基线或无法归属时保留未知，重复快照不重复计数。目前这类账目缺少匹配费率所需的计费方式、路由和档位，即使传入 `--price-table`，金额仍为未知。其他来源按各自可核的计费维度匹配费率。需要纳入调用方会话时，给出日志或证据清单。同一个会话的记录按原生身份去重。每次 `import` 选择一种来源。

```sh
chancery usage import --state-dir '<STATE_ROOT>' --codex-rollout '<ROLLOUT_FILE>'
chancery usage import --state-dir '<STATE_ROOT>' --claude-session '<SESSION_FILE>'
chancery usage import --state-dir '<STATE_ROOT>' --evidence-root '<EVIDENCE_DIR>' --manifest input.json
chancery usage report --state-dir '<STATE_ROOT>' --provider kimi --output report.json
```

按 Codex 委派任务对账：

```sh
chancery usage report --state-dir '<STATE_ROOT>' --provider codex --task-id '<TASK_ID>'
```

`source_kind=codex-app-server` 是被调用账目，`codex-rollout` 是显式导入的调用方记录。仅按 `--provider codex` 会选中两类。误导入同一被调用线程的 rollout 时导入行标为 `conflict`，不重复计数，范围总量可能未知。

Codex 被调用轮按导出时已留存的证据结算，用量可完整核对时标为 `settled`。结算要求同一原生轮在原连接上有可核实的 `turn/completed`，终态前没有观察中断记录，且原连接上的累计快照差分可确认覆盖该轮用量。最后一笔已入账快照与终态之间留存的用量帧也要核对，已计过的重复快照只算一次。有用量快照记录但总量无法确认时，行标为 `partial`。尚无绑定的用量快照时，列入 `pending`。

如果同一连接在实时终态之后又收到同一轮不同的累计计数，紧接终态导出可能先看到 `settled`。该笔计数写入记录后再次导出，行会改为 `partial`，总量为 `null`。真机样本未出现这种到达顺序。

`total_tokens=null` 表示该行或汇总范围的总量尚无法确认。`reported_settled_tokens` 保留已核实差分的小计，包含 `partial` 行中可核实的部分。含 `partial` 行的汇总也保留小计，总量仍为 `null`。在 `unknown_limits` 中可查看缺原轮终态、缺可信基线或计数回退等原因，以及以下四种终态和用量证据的缺口。

| `unknown_limits` 原因 | 含义 |
| --- | --- |
| `usage_history_missing_final_snapshot` | 只从历史确认原轮已结束，缺少最终用量证据。 |
| `usage_terminal_evidence_unverified` | 无法核实原连接上同一轮的实时终态帧或其引用。 |
| `usage_observation_interrupted` | 同一轮在实时终态帧之前已有观察结束记录。 |
| `usage_final_snapshot_unconfirmed` | 计数来源、到达顺序或终态前留存的用量帧不足以确认已入账的计数完整。 |

Codex 被调用用量行的 `model` 取自该轮可核实的原生模型证据。实测的原生流程没有返回每轮实际执行模型的回执，因此这些行的 `model` 均为 `null`，包括调用方显式指定模型的样本。token 仍按该轮的用量证据结算。用 `result(section="configuration")` 查看请求的模型及线程当前已取证的设置。

账本报告可用 `--since`、`--until`、`--project`、`--provider` 或 `--task-id` 缩小范围。时间参数使用带时区的时间戳，报表的日期分组按 UTC。指定任务时，报告不会分摊整个调用方会话的用量。

离线重算时，可用 `chancery usage report --evidence-root '<EVIDENCE_DIR>' --manifest input.json`，或用 `chancery usage report --claude-session '<SESSION_FILE>'` 直接读取具名的 Claude 日志。具名 Claude 模式可重复传文件，可加 `--include-subagents`，也可用 `--since`、`--until` 选择时间区间。按需传 `--price-table` 和 `--calendar` 指定复算使用的版本。

省略 `--output` 时，完整 JSON 写到 stdout。指定 `--output` 时，在证据根内或当前目录下新建文件。缺少来源或有效费率时，相应总量或金额为未知。用量报告不查询账户额度。导入范围和报告字段见[用量报告参考](../.agents/skills/agent-chancery/references/usage-reports.md)。

## 运行限制

审计满载时，`query` 或 `page` 读通道占到最后一格的请求有单次 200 毫秒的排队宽限，预算从预留时起算；零秒等待和通知回读可能受影响。整次回包还包括调度、处理和写出，超额请求可能收到 `server_busy / audit_backpressure`。强制退出时未提交的审计发布批次最多 8 条一起回滚，已保存的受理记录和此前提交的审计仍可读。

Codex 已核实存活的脱组观察成员会占槽；两个槽都被占住时，补读等任一成员退出后自动接续。`result(task_id="<TASK_ID>", section="resource")` 中的 `observation_slot_diagnostic` 可显示 `native_observation_cleanup_incomplete` 和 `slot_retained=true`。没有已核占用者但退出未证时，三秒隔离后可见 `native_observation_exit_unverified`。

接收序号标识连接内每一次 Codex 帧到达。连接、所有权代次和接收序号共同定位留存记录。受支持的正文增量逐次保存，即使两次到达的内容相同。按路由规则过滤的通知可能只留诊断。部分命令条目只保存身份字段和 `payloadOmitted` 标记，完整输出请按原轮和条目到原生 Codex 线程核对。原件已保存时，轮归属仍可能待证。

强退前尚未提交的帧可能缺失。关停时如果数据库写锁持续超过收尾预算，保留 stderr，其中可能有 `native_receive_drain_incomplete` 诊断。再按原操作核对已保存的记录和同轮终态。外部命令可能在 `app-server` 退出后继续运行，强退后请核对相关进程、文件或其他副作用。

# 机枢院使用说明

机枢院通过 MCP 把任务交给你已安装并登录的 Kimi Code、DeepSeek Harness（DSH）、Codex 或 Antigravity CLI（`agy`）。这四家与 Claude Code 都可作为调用方接入。用 MCP 跟踪原轮、答复可用的原生交互并取回结果。同类委派使用调用方自带的原生子代理。机枢院拒绝已识别的同类派发、续聊和插话，已有同类任务仍可读。

在终端运行 `chancery guide` 可以读当前安装的委派流程和工具说明。已连接的调用方从 MCP 握手和工具列表取得同一版说明，再查当前连接的候选、权限策略和派发回执。

## 安装与配置

准备 Python 3.11 或更高版本、`uv` 和要使用的 Provider。如果手头有 wheel，单独建一个环境安装。如果使用对应版本的源码，在源码根同步环境。

受管安装用 [用户级 setup](agent-setup.md#用户级-setup) 配置五种宿主。只给一个项目接入时，可以沿用 Codex 或 Claude Code 的[项目配置流程](agent-setup.md#安装并检查)。本节的 `config` 命令提供手动合并的模板。[Kimi Code](#kimi-code-调用方) · [DeepSeek Harness](#deepseek-harness-调用方)

App 启动的服务可能不继承 shell 的 `PATH`。采集 DSH 压缩会话日志（`.zstd` 或 `.zst`）时，机枢院采集进程须能从自己的 `PATH` 找到 `zstd`，否则该笔用量记为 `unknown_missing_zstd`。采集进程能执行 `zstd` 后，可补采原轮用量，无需重派任务。

```sh
# 从 wheel 安装，在准备存放环境的目录运行
uv venv --python '>=3.11'
uv pip install --python .venv/bin/python "<WHEEL_PATH>"

# 从源码安装，在对应版本的源码根运行
uv sync --locked --no-dev
```

离线安装 wheel 时，先备齐适用的 Python、项目 wheel 和依赖 wheel。在已建的虚拟环境中执行 `uv pip install --offline --no-index --find-links '<WHEELHOUSE>' --python .venv/bin/python '<WHEEL_PATH>'`。

安装后用 `.venv/bin/chancery --help` 确认入口。受管安装用 `<INSTALL>/bin/chancery`。如果入口还不在 `PATH`，执行命令时用实际路径。

初装可选一个当前用户拥有的空私有目录作为状态根。两个宿主可以共用同一个状态根。健康的 v0.2.4 状态根按[切换与回滚](#切换与回滚)升级。从更早版本切换时，先按 [v0.2.4 标签下的安装与配置](https://github.com/MagicGeek2/agent-chancery/blob/v0.2.4/docs/usage.md#安装与配置)处理。

用对应宿主的命令打印模板。`<CHANCERY_BIN>` 和 `<STATE_ROOT>` 分别填入已安装的可执行文件和私有状态目录的实际路径，使配置在其他项目中也能找到它们。

```sh
.venv/bin/chancery config --client codex --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
.venv/bin/chancery config --client claude --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
```

- Codex 将输出的 `[mcp_servers.agent_chancery]` 表合并到调用方的 MCP 配置，项目级入口是 `.codex/config.toml`。在 Codex CLI 打开项目时，按 CLI 提示确认项目信任，再检查项目 MCP。CLI 启用项目 hook 时，在项目信任后审阅 hook。
  - 用 `codex app "<PROJECT_DIR>"` 或从 Codex App 打开未受信目录时，会出现“信任此文件夹吗？”。要在 App 里使用这个项目，用户核对目录后点“信任文件夹”。点“取消”时，App 不登记项目，侧栏也不会出现它。
  - 生成模板可用 `--cwd` 指定服务工作目录。`--startup-timeout-sec` 和 `--tool-timeout-sec` 默认为 15 秒和 45 秒。调整工具超时时，为最长 25 秒的 `wait` 留出回包时间。默认允许并发工具调用，可用 `--no-supports-parallel-tool-calls` 关闭。
- Claude Code 可执行输出的用户级 `claude mcp add` 命令，或者把项目级片段合并到调用方项目的 `.mcp.json`。任选一种即可。

旧版手写配置可重新生成模板，或在 `serve` 参数中按实际调用方加 `--caller-family`。Codex 和 Claude 模板自动写入身份。MCP 客户端在 `initialize.params.clientInfo.name` 中自报名称，已识别的家族与名称逐对为：`claude` ↔ `claude-code`、`codex` ↔ `codex-mcp-client`、`kimi` ↔ `kimi-code`、`dsh` ↔ `dsh-mcp-client`、`agy` ↔ `antigravity-client`。旧配置的客户端如果已自报可识别名称，可以继续沿用。首次有效 `initialize` 固定该连接身份。身份未知时仍可派发，同类保护依赖可识别的身份。声明与已知握手冲突时，写操作返回 `caller_identity_conflict`，读取仍可用。修正声明后重新连接。已识别的同类派发、续聊和 Codex 插话在受理和原生写出前返回 `same_provider_delegation`，应使用原生子代理。

`config` 只打印模板。合并配置后重新加载调用方，在当前聊天调用 `info()` 核对服务与状态根，并用 `info(section="source")` 核对安装来源。已加载的模块可随任务变化，Codex 原生模块在首次需要时才加载。`info(section="installation")` 查看安装探测、默认位置的文件存在性，以及 Kimi 和 DSH 的权限策略。清单建立后，用 `info()` 查看当前连接的候选。原生认证观察和实际委派分别提供登录状态与本次模型访问的证据。

用 `info(section="policy")` 查看当前连接的生效权限、默认项和来源。用户批准的组合保存在状态根的 `policy.toml`。导入后的旧注册还受各自的路由和保留旗标约束。

| `config` 和 `serve` 的选项 | 何时使用 |
| --- | --- |
| `--kimi-binary`、`--dsh-binary`、`--agy-binary` | 默认从 `PATH` 找 `kimi`、`dsh` 和 `agy`。宿主找不到程序时，填用户已安装的程序路径。脚本安装的 DSH 若依赖 `node`，服务进程的 `PATH` 也要能找到它。 |
| `--codex-binary`、`--codex-home` | 指定 Codex CLI 和被调用线程的 home。默认从 `PATH` 找 `codex`，通过 `codex app-server --listen stdio://` 连接，需要原生支持 `experimentalApi` 和分页历史。`--codex-home` 为子进程设置 `CODEX_HOME`，省略时继承环境。任务工作目录由 `workspace` 指定。 |
| `--codex-queue-binary` | 指定 Codex 桌面提醒的发送程序，与被调用程序选项分开。 |
| `--route-id` | 仅用于 `serve`。将当前注册绑定到状态根 `policy.toml` 中已批准的特定路由。 |
| `--dsh-home` | 指定 DSH 使用的 home，默认取 `DSH_HOME` 或 `~/.dsh`。 |
| `--kimi-permission-mode` | 默认 `yolo`，自动处理常规权限，仍可能提出敏感权限或业务问题。`default` 使用交互审批，`auto` 用于无人值守并关闭结构化提问。 |
| `--dsh-permission-policy` | DSH 发出权限请求并提供选项，机枢院按配置选择并写回。默认 `auto-approve` 选唯一合法的 `allow_once`，`reject` 选唯一合法的 `reject_once`。没有唯一可用选项时，机枢院取消权限回调。取消答复完整写出且同轮尚无原生终态时，`status` 的 `observation_end_basis.local_end.reason` 可能显示 `native_permission_policy`。用 `result(section="actions")` 按 `request_id` 核对答复的 `write_status`。 |

`serve --claude-binary` 指定用于清单观察的 Claude Code 程序，默认从 `PATH` 找 `claude`。Claude Code 只作调用方。新 Kimi 任务的 home 取非空的 `KIMI_CODE_HOME`，否则使用 `~/.kimi-code`。只设置与该目录不同的 `KIMI_HOME` 时，清单和 `info` 会提示改用 `KIMI_CODE_HOME`。旧 Kimi 任务的冷续聊和用量归集沿用该任务已保存的 home。

固定源码安装可将对应版本的 [agent-chancery skill](../resources/skills/agent-chancery/SKILL.md) 与 [chancery-review skill](../resources/skills/chancery-review/SKILL.md) 目录带入调用方项目。Codex 放在 `.agents/skills/`，Claude Code 放在 `.claude/skills/`，也可放在个人的 `~/.claude/skills/`。目录要包含 `references/`，调用方会在需要时读取。受管安装的用户级 setup 会将两个 skill 分别链接到 `current/share/skills/agent-chancery` 与 `current/share/skills/chancery-review`，并让 MCP 和适用的 hook 使用稳定入口。

派发 Codex 任务后，用 `result(section="resource")` 查看线程创建时的来源 `native_thread_source` 和程序 `thread_creation_program`。各次连接实际使用的程序和握手版本见 `connection_programs`，最近一次读取或续聊的来源见 `latest_thread_observation`。

### Kimi Code 调用方

在已信任项目的 `.kimi-code/mcp.json` 中加入机枢院。已有 `mcpServers` 时，只合并 `agent_chancery` 条目。把 `<CHANCERY_BIN>` 和 `<STATE_ROOT>` 换成安装入口和私有状态根的实际路径。

```json
{
  "mcpServers": {
    "agent_chancery": {
      "command": "<CHANCERY_BIN>",
      "args": ["serve", "--state-dir", "<STATE_ROOT>", "--caller-family", "kimi"],
      "deferred": false
    }
  }
}
```

要在终端检查连接，在项目目录打开 `kimi`，输入 `/mcp` 确认 `agent_chancery` 已连接。[Kimi 的 MCP 配置](https://www.kimi.com/code/docs/kimi-code-cli/customization/mcp.html)

通过 ACP 使用时，让 ACP 客户端启动并初始化 `kimi acp`，以项目目录为 `cwd` 发送 `session/new`。v0.2.4 的实测样本中，首个 ACP 会话可能看不到已连接的机枢院工具。遇到这种情况，保持首会话打开，让客户端在同一进程以相同的 `cwd` 再发一次 `session/new`。从第二个会话派任务。[Kimi ACP 入口](https://www.kimi.com/code/docs/kimi-code-cli/reference/kimi-acp.html) · [实测版本与设置](releases/v0.2.4.md#已知缺陷和使用限制)

### DeepSeek Harness 调用方

在装有 `@deepseek-ai/dsh-mcp-client` 的 DSH profile 中，用一个 patch 加入机枢院。以下以 Web profile 为例，把配置存为 `agent-chancery.cordis.yml`。填写安装入口和状态根的实际路径。

```yaml
- insert:
    - id: agent-chancery
      name: '@deepseek-ai/dsh-mcp-client'
      config:
        serverName: agent_chancery
        transport: stdio
        command: '<CHANCERY_BIN>'
        args: ['serve', '--state-dir', '<STATE_ROOT>', '--caller-family', 'dsh']
```

```sh
dsh web --patch ./agent-chancery.cordis.yml
```

从 Web 会话查 `mcp__agent_chancery__info`，确认服务及状态根。要让配置在下次启动时继续生效，可把这条 `insert` 合并到 `<DSH_HOME>/profiles/<PROFILE>/cordis.patch.yml`。保留已有条目。[DSH 的 stdio MCP 配置](https://deepseek-harness.github.io/deepseek-harness/guide/mcp-memory#接入其他-mcp-服务器)

默认用后台 job 和 watch。确认这个 Web 入口的后台 job 无法唤醒原会话时，可在该 Web 注册的 `serve` 参数中加 `--dsh-web-scheduled-check`。派发的正间隔优先，其次是 policy 里的提醒默认间隔。两者都没启用时，按原操作的 `wait` 入口读取。

收到 `scheduled_check` 回执后，在原会话用 `host_action` 的时间和固定来源消息创建一次性 Schedule。成功登记后可以结束本轮。定时轮从原 MCP 连接用 `wait(notification_id=..., seconds=0)` 读取一次，只有 `scheduled_check.allow_reschedule=true` 时才创建下一次，时间见 `next_at`。无新事件会明确回报。暂停、停止或登记失败时停止续登，原操作仍可从 `fallback_read` 查询。结束后可能多出一个已经登记的回查轮，每次回查会启动一个模型轮。

### Antigravity CLI 调用方

用[用户级 setup](agent-setup.md#用户级-setup)和 `--client agy` 注册。Antigravity 通过 stdio 连接 `chancery serve --caller-family agy`。若现有 schema 4 状态根需要扩展订阅结构，按[升级步骤](agent-setup.md#为已有-schema-4-状态根启用-antigravity-提醒)操作。

收到 `pending_binding` 时，在原对话按 `host_action` 原样启动后台命令。固定命令前缀为 `<INSTALL>/bin/chancery hook watch`，参数为 `--state-dir <STATE_ROOT> --ticket <TICKET>`。机枢院用原连接及 `ANTIGRAVITY_CONVERSATION_ID` 核对绑定。沿回执的 `read` 核对订阅和 `can_end_turn`。监听到期，在同一对话沿原票重挂。绑定待证时，沿原回执的 `read` 查任务。

定向调用 `info(section="agents", provider="agy")` 可在首次派发前查询原生菜单和认证。只有菜单能与 ACP 会话设置唯一对应时，该项才提供 `combination_dispatch`。普通候选查询复用已有观察。

### Claude Code 唤醒

交互式 Claude Code 可用[用户级 setup](agent-setup.md#用户级-setup)安装 hook。派发或续聊匹配到本次 `PreToolUse` 的会话证明时，机枢院随回执登记监听。回执完整写出后，同一会话的 `Stop` 也能启动监听。`PostToolUse` 可核对原回执并补登记。`setup` 会迁移可识别的同根项目 hook。MCP 和 hook 要指向同一安装和状态根。

派发和续聊回执中的 `notification.can_end_turn=true` 表示已核对调用会话和 hook 绑定，可以结束本轮。静止期间的异步唤醒以 Claude Code 保留监听 hook 为前提。收到 `start_failed` 时，用原操作的 `wait` 核对零写和启动失败。收到 `failed` 时，按 `prompt_terminal` 和 `terminal_kind` 核对原轮终态，再读原操作上的错误。观察结束或开工待证时，沿原引用读取，保留原请求键。

新版 watcher 每次的宿主时限为 7200 秒，内部监听窗口提前 10 秒结束。有效窗口内遇到 SQLite 锁争用时，watch 会重查原事件再认领。多个任务各有截止时间。同会话后续的 `PostToolUse` 或 `Stop` 可接续有效监听，活动轮收到自己的进展或静默提醒后也可续挂。观察结束时，如果原输入已写出或写出结果未知，有效监听会继续等原操作的恢复结论。窗口结束或错过提醒时，用回执或最后一条提醒的原操作入口回读。

同一会话的监听全退后，下一次 `UserPromptSubmit`、`PreToolUse`、`PostToolUse` 或 `Stop` 会补交积压提醒，或给出原操作的 `wait` 入口。工具无需属于机枢院。该操作的 `status` 可返回 `claude_watch.loss_count` 和 `last_loss`，其中 `detected_at` 记录查到监听丢失的时间。已有受管安装可重跑 `setup` 并重新加载宿主，启用这四种入口。

终态、待答和静默都可触发提醒。已受理但开工待证的操作静默 5 分钟后也会提醒。回执给出当前写出状态，发送未知时沿原请求键查证。订了周期进展的操作连续 7200 秒无活动后，暂停周期进展。原轮有新活动后可继续按间隔提醒。

手动接入时，`config --client claude --claude-hook-wake` 仍打印旧版的两条 `PostToolUse` hook。将两条合并到项目 `.claude/settings.local.json` 或用户 `~/.claude/settings.json` 其中一处。若使用自定义 MCP 服务名，两条 matcher 都应对应实际名称。需要新版的进展接续或会话级任务查找时，用项目配置流程。

Claude 的待答提醒携带原操作和请求引用。用 `status(task_id="<TASK>")` 核对原操作、轮和当前请求，再按[处理原生待答](#处理原生待答)读审阅或原件。收到完成提醒时，用原轮的 `turn_id` 读答案。观察结束用 `wait(tasks=[原轮引用], seconds=0)` 读 `observation_end_basis`。hook 超时、未收到提醒或使用非交互宿主时，继续按原操作使用 `wait`。

Codex 待答提醒带原请求引用，而非 Kimi 权限审阅。用 `status` 核对当前请求与原轮，必要时用 `result(task_id="<TASK>", request_id="<REQUEST>", offset=0)` 读详情，再按[Codex 回调答复](../resources/skills/agent-chancery/references/operation-details.md#codex-回调答复)处理；非阻塞请求不会让轮停住。DSH 策略自动答复没有人工权限待答提醒。

独立 hook 依据已落盘的记录。若答复返回 `permission_changed`，回读原请求的当前审阅并重新核对授权。

异步 hook 写完 stderr 整行后才请求唤醒。同步补交通过 Claude Code 的 `additionalContext` 送入当前轮。写出零字节时可重新选择提醒。若只写出部分，后续 hook 会报告送达待证，并给出原操作的 `wait` 入口。

关闭时移除当前生效的机枢院 hook 和 MCP 参数里的 `--claude-hook-wake`，然后重新加载宿主。用 `setup` 配置过的项目需检查 `UserPromptSubmit`、`PreToolUse`、`PostToolUse` 和 `Stop`。

### Codex 桌面提醒

运行下面的命令生成配置。将 MCP 表和三个同步 hook 一起合并到受信项目的 `.codex/config.toml`，保留已有的 MCP 和 hook。必须一起安装 `UserPromptSubmit`、`Stop` 和 `Interrupt`，安装一处即可。在 Codex 的 Hooks 设置里审阅并信任三条命令，再重新加载项目。macOS 上用 `setup --client codex` 配置时，可按[配置指南](agent-setup.md#确认读卡并写入配置)迁移已识别的项目 hook。宿主找不到 `codex` 时，另加 `--codex-queue-binary "<CODEX_BIN>"`。

```sh
chancery config --client codex --codex-desktop-notify --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
```

Codex 的派发和续聊回执允许提前结束本轮前，机枢院须在同一 Codex home 和安装下收到过至少一次 `Stop`。任意线程的 `Stop` 都可作为该安装的依据。只见过 `UserPromptSubmit` 时，订阅照常登记，回执给出 `can_end_turn=false` 和 `reason="hook_stop_unobserved"`。本轮按回执中的 `notification.read` 等待原操作。

空闲唤醒的短标记对应原线程、宿主上下文和已登记的事件。轮首 hook 核对完整标记，写出完整详情后记录相应修订的消费。需要补读时，在同一线程和宿主上下文调用 `wait(notification_id="<NOTIFICATION_ID>", seconds=0)`。返回 `next_read` 时按所给参数继续。待答用 `status` 核对原操作、轮和请求，完成时用原 `turn_id` 调 `result`。观察结束时按原轮引用用 `wait(tasks=[原轮引用], seconds=0)` 读依据。

没有提醒时，按原任务或原轮引用继续 `wait`。中断后暂不发送新队列提醒，下一轮正常结束时再提示待办；缺少可信轮首、轮末或 hook 未受信时可能无法自动唤醒。

如果你在 Codex 桌面点了“停止”，而原线程还显示“继续”，可以用它接回排队消息。也可以用 `wait` 按原引用查看待办。

排查重复提醒时，先按原通知 ID 读当前待办；`possible_overlap=true` 表示旧提醒可能与新轮重叠。队列状态、消费条件与常见降级见[操作细节](../resources/skills/agent-chancery/references/operation-details.md#宿主提醒)，待办仍可按原轮读取。

关闭时移除这三个机枢院 hook 和 MCP 的 `--codex-desktop-notify`，再重新加载宿主。

#### 已知限制

提醒消费按含换行的完整 JSON-RPC 帧计算，上限是 32,768 B。回包还受宿主的正文预算约束，裁剪时调小读取页长。历史版本实测见 [v0.2.4 的已知限制](releases/v0.2.4.md#已知缺陷和使用限制)。

### Codex 被调用线程

被调用的 Codex 使用原生环境及受信项目设置，可能加载已有 MCP 和 hook。用机枢院的任务和轮次引用找回被调用线程的结果。被调用线程再连机枢院时，已识别的 Codex → Codex 被拒，对 Kimi 或 DSH 的异类委派走普通路径。机枢院的桌面提醒只面向调用方线程。

## 本机 Agent 清单

用 `setup` 或 `agents probe` 建立状态根的清单。

```sh
chancery agents probe --state-dir '<STATE_ROOT>' --project '<PROJECT_DIR>'
chancery agents list --state-dir '<STATE_ROOT>' --json
chancery agents alias --state-dir '<STATE_ROOT>' --entry '<ENTRY_ID>' --set '<ALIAS>'
chancery agents note --state-dir '<STATE_ROOT>' --entry '<ENTRY_ID>' --set '<NOTE>'
```

项目有两份不同的宿主路由时，探测命令加 `--client claude` 或 `--client codex`。省略 `--project` 时可以使用终端环境或显式指定程序和 home。清单条目按家族、home 和 profile 区分。同一条目可保留多个程序路径的观察。终端可显示路径、版本、home、卡片和别名。别名可用 `--stale` 标待确认，也可用 `--clear` 清除。程序、认证状态或已知的当前卡线索变化时，别名可能需要重新确认。同一认证方式下是否换了账号，请在原生入口核对。

`agents probe` 省略 `--cc-switch` 时沿用记录的选择，从未选择时跳过读取。用户可明确同意 `--cc-switch yes`，或以 `--cc-switch no` 撤回同意并清除当前卡片和版本观察。CC Switch 卡片是本机配置线索。卡片线索、程序版本、原生认证和 `last_success_at` 分别留存。最后一项取同一路由能核实的成功原轮。读卡遇到数据库锁定、结构或取值不符时，卡片状态保留未知，原生程序探测继续进行。

终端清单、配置报告和 `info(section="agents")` 显示已保存、可展示的应用版本、构建版本和 `user_version`。在 MCP 的 `cc_switch` 对象中，`source` 和 `observed_at` 指用户的同意选择及时间，`read_source` 和 `read_observed_at` 指读卡观察的来源和时间。MCP 同时显示读卡状态和已知原因。卡片数据留在本机清单。[读卡范围](agent-setup.md#确认读卡并写入配置)

终端完整探测的窗口为 20 秒。服务启动检查程序路径并用 2 秒探测版本。认证观察来自终端探测，记录状态和已识别的方式。Kimi 只确认可辨认的托管登录，DSH 的认证状态保留为未知，可用原生入口核对。超过 24 小时的观察显示为过期。探测超时会单独标出，保留可沿用的结论及其原观察时间。版本探测结果供查看和排障。候选按程序是否可执行、已观察的认证状态和调用方身份判断，实际派发还要核对原生握手。`configured` 表示检测到配置，`unknown` 表示缺少可用认证结论，过期观察会标作待刷新。对这三种情况均可用小任务核实当前连接的实际访问。

新派发和需要另起进程的续聊会先向系统确认程序能启动。系统确认失败时，新请求被拒绝，已受理的原键仍可回放。程序装好或恢复后，可以在同一 MCP 连接用刚才被拒的请求键重试。原生进程还在运行并能处理续聊时，沿用该进程。

`note` 是对当前状态根可见的 Agent 通用介绍，最多 200 字符，可以用 `--clear` 清除。通过检查的介绍可能出现在 MCP 握手和 `info` 中。只写可分享的内容，避开私有卡名、别名、账号、路径和凭据。新介绍若命中已知私有标识或邮箱会被拒绝。已保存的介绍若后来命中，MCP 会省略它，终端列表会提示省略的原因。

## 让调用方主动分工

有清单时，MCP 握手说明会介绍当前服务路由的候选及主要限制，重连时重新生成。要选人或解释点名对象为何不可用时，用 `info()` 读最新候选，用 `info(section="agents")` 查排除原因。该节只返回当前服务的路由，路径、别名和卡片详情留在本机清单。还没建立清单时它返回 `inventory_present=false`，旧的手动配置仍可派发。

用 `info(section="agents", provider="codex")` 在首派前读取该服务路由的 `model/list`。这次读取只协商和查询目录。目录里的 `selectable` 表示原生菜单及当前策略允许选择，实际执行证据见 `availability`。ACP 目录取该连接已协商的会话菜单。目录待取证或原生明确不支持时，查 `reason` 和 `next_step`。

派发或续聊因模型与强度组合不兼容而被拒时，`available_efforts` 给出该模型在同连接同路由上已观察到的强度。缺少对应菜单时，查 `available_efforts_reason`。如果原生协商在受理后拒绝了组合，用原操作的 `status` 或 `result(section="diagnostics")` 查看同一字段及 `write_status`。

候选来自当前连接。用 `info(section="agents")` 查看 Codex、Kimi、DSH 和 Antigravity CLI 的候选、可用组合与排除原因。原生目录或认证缺证时按连接保留未知。调用方身份未知时，可用 `serve --caller-family` 补齐，再重新连接。固定程序失效后，先用 `setup --dry-run` 核对新路径，再更新项目配置并重载。派发前同步拒绝不可用目标时，可从错误及附带的候选查原因。

把实际分工写进调用方会加载的项目约定，例如 Claude Code 项目的 `CLAUDE.md` 或 Codex 项目的 `AGENTS.md`。约定要说明哪些材料可以分享、哪类交付适合分工，以及谁核对哪一部分。给任务时仍可只说要什么交付物，由调用方判断如何分组。用户点名优先。同类用原生子代理，指定的外部 Agent 不可用时，调用方说明原因和可选人选，由用户决定是否替换。

项目约定示例

> 汇总多份可独立核对的发布说明，而且每处更正都要附原文时，由主编分组。请清单里能承担独立校对的外部 Agent 核其中一组已公开的说明，主编核其余材料并合并依据。一句话的改写由主编完成。要求在当前宿主内独立复核时，请宿主的原生子代理处理。

## 委派与读取结果

可以直接对调用方说「用机枢院把这个项目的测试失败交给 Kimi Code 排查，给我原因和验证方法」。调用方会先派发，等原轮结束后读取结果。

```text
dispatch(provider="kimi", workspace="<PROJECT_DIR>", instruction="排查失败的测试并说明原因", request_key="<STABLE_REQUEST_KEY>")
wait(tasks=[{"task_id":"<TASK_ID>","operation_id":"<OPERATION_ID>"}], seconds=25)
result(task_id="<TASK_ID>", turn_id="<TURN_ID>", offset=0)
```

`provider` 可用 `kimi`、`dsh`、`codex` 或 `agy`。工作区必须已存在，相对路径按 MCP 服务的工作目录解析。`constraints` 只用于 DSH。`model` 和 `reasoning_effort` 使用本连接候选的原生取值。若同一工作区已有其他占用名额的在途操作，派发回执会附带最多三条只读的 `workspace_in_flight` 提示，不阻断并行派发。用 `result(task_id="<TASK_ID>", section="configuration", turn_id="<TURN_ID>")` 回读原轮请求值、会话设置和实际配置。

用 `status`、`wait` 或 `result` 核对同一 Codex 操作的 `acceptance`、`write_status` 和 `native_prompt_send_unknown`，以回包的 `operation_id` 为准。用 `result(task_id=…, request_id=…)` 读 Codex 权限详情时，引用、首页和续页也给出原 prompt 的这三个字段。权限答复本身的写回执见 `respond` 回包及动作明细。

`write_status_scope` 指出写回执的对象。`business_action` 对应原业务动作，`native_rpc` 对应诊断的 `method` 所指的 RPC。需要判断开轮请求是否发出时，按原 `operation_id` 读业务回执。`info(section="calls")` 的 `output.write_status_scope=mcp_response` 指 MCP 响应的写出，查询看到的业务回执见 `output.operation_delivery`。合法的线程字段扩展以 `info` 显示在诊断摘要里，可以随完成或进度提醒一起出现。

| 字段 | 读法 |
| --- | --- |
| `acceptance` | 操作的受理状态。`recorded_before_native_start` 表示新任务在原生启动前已受理，`followup_recorded_before_native_send` 表示续聊在原生发送前已受理。`native_prompt_send_unknown` 表示发送或原轮归属尚未确认。 |
| `write_status` | 开轮请求的写回执。`not_started` 表示尚未尝试，`not_written` 表示确证未写，`written` 表示整帧已写出，`unknown` 表示写出情况待证。动作明细见 `result(section="actions")`。`result(section="diagnostics")` 中同一操作条目的写回执在 `delivery.write_status`。 |
| `native_start_evidence` | 已绑定原轮的开工原生证据；查看 `kind` 和 `native_record_ref`。为空表示尚未证实，不能据此断言开工。 |
| `native_prompt_send_unknown` | 布尔值，与 `acceptance=native_prompt_send_unknown` 对应。若同时为 `write_status=written`，整帧已写出，原轮归属仍待证。保留原 `request_key`、`task_id` 和 `operation_id`，用批量 `wait` 查同一操作，并核对诊断和 `native_start_evidence`。有 `turn_id` 后沿原轮读取。查证期间不要重发业务。 |
| `pending_requests`、`pending_requests_limitation` | 当前可操作待答及不可观察或投影未追上的限制；DSH 的策略自动答复看动作和原始事实，不显示人工权限待答。 |
| `prompt_terminal`、`terminal_kind`、`stop_reason` | 原轮是否达到原生终态及原因；用 `result(section="turns")` 核轮身份。 |
| `observation_end_basis` | 本地观察结束的依据，单项查询及 `status` 直接读取；批量等待在 `unknown` 项中读取。诊断见 `result(section="diagnostics")`。 |

原操作失败时，`status` 和 `wait` 随状态返回 `diagnostic`。`result` 的回执及失败的历史轮条目提供诊断代码和可用的原件引用。完整诊断可在 `result(section="diagnostics")` 分页读取，提醒只显示可公开的诊断摘要。

保存受理回包里的 `task_id`、`operation_id` 和可得的 `turn_id`。后续工具按任务 ID 找到 Provider。重复提交同一请求时，使用原参数和原 `request_key` 取回原操作。每次新指令用新键。查看当前仍占用名额的任务时，可用 `tasks(state_filter="active")` 只列出在途、待答、待批与发送待证操作，并借助每条记录附带的 `attention`（`category` 与 `reason`）快速识别需要人工处理的原轮。

`wait` 最多等 25 秒，超时只结束本次等待。上例用派发回包的 `task_id` 和 `operation_id` 固定原轮，还可加已绑定的 `turn_id` 或其他任务。`in_flight` 继续观察。`needs_interaction` 先处理待答再等原轮。`unknown` 查原引用及诊断，保留未知。从匹配原 `operation_id` 的 `completed` 项取得 `turn_id`，核 `prompt_terminal`、`terminal_kind` 和 `stop_reason`，再用该轮读取正文。单项 `wait(task_id=...)` 读取当前轮，待答、回调诊断或 DSH 已有正文都可能提前结束等待，传 `since_revision` 还可等待修订变化。`final=false` 或归属待证时沿原轮继续补读，仍无法确认就保留未知。`eof=true` 表示读到当前快照末尾，`final=true` 也要结合终态判断业务是否成功。

长答案按 `next_offset` 读至 `eof=true`，每次续页带首页的 `turn_id`，并核对 `snapshot_sha256`。摘要变化时从 `offset=0` 重读。宿主裁剪回包时调小 `limit` 补读。历史轮次先用 `result(task_id="<TASK_ID>", section="turns")` 找到对应 `turn_id`。工作区里的当前文件用 `artifact(task_id="<TASK_ID>", relative_path="<FILE>")` 读取，同样按分页读到末尾。路径须是工作区内的相对路径，并解析为普通 UTF-8 文件；绝对路径、父级跳转和越出工作区的链接被拒。Kimi 的整文件上限为 8 MiB，调小页长不能绕过这个上限。

`business_outcome` 记录业务结局及其依据。`answer_attribution.complete` 说明已归属原轮的正文是否完整，`final_separated` 说明最终段能否可靠辨认。Kimi、DSH 和 Antigravity CLI 缺少最终段标记时，答案保留可归属的全文，`final_separated=false` 并附 `reason`。空白正文保留原文，标为 `final=false` 和 `native_final_answer_blank`。用 `result(section="transcript", turn_id=…)` 按原轮顺序查看可公开的过程。终态提醒及封存根的 `state read --section answer` 也可回读归属说明。

Codex 完成提醒带原轮的 `ref`、`read`、`prompt_terminal` 和 `final`。原生终态成立后，正文核验可能仍在进行。若提醒带 `final=false`，沿原引用回读，正文随后核实也会按原轮补发。定向目录中，`no_success_on_this_route` 表示该观察范围还没有业务成功，`service_tier_unverified` 表示业务已成功且服务档位仍缺证，`available` 表示该组合的执行维度已核实。

### 看进展和用量

派发任一 Provider 时，可用 `label` 给任务起一个 1 至 40 字符的短名，在 `tasks`、`status` 和 Claude 唤醒提醒里查看。使用新版 Claude hook 时，在派发中传入至少 300 的整数作为 `progress_interval_seconds`，为任务开启周期进展和静默提醒。静默判断用原生活动证据。已写出但尚未观察到开工，以及其他活动，阈值都是 5 分钟。模型和工具活动分别用 15 分钟和 30 分钟。收到静默提醒后，用 `status` 或 `wait` 核对原轮。

Codex 当前在途轮用 `status` 看 `progress`。已写出且还没有开工证据时可见 `waiting_start_seconds`。开工后根据留存的原生活动可见 `running_seconds`、`last_activity_at`、按条目去重的 `tool_calls` 和最多三条 `recent_tools`。命令只显示可安全展示的程序名。可展示的 `latest_commentary` 最多 300 字符。`progress.tokens` 带 `provisional=true`。时间流逝本身不推进 `revision`，可以继续用 `since_revision` 等待新的证据。

`status`、`wait` 和进展提醒共享同轮已取得的进展摘要，含计划、近期工具、正文摘录和文件变更计数。ACP 在途轮上报上下文时，`progress.context_usage` 显示原生 `used` 和 `size`。诊断中的 `affects_execution=false` 表示执行可以继续，具体缺证看配置或原操作诊断。

用 `result(task_id="<TASK_ID>", section="usage")` 分页读各轮用量，也可指定 `turn_id`。该视图与 `chancery usage report` 共用账本。每轮将模型和推理强度分成三组字段。

| 字段 | 数据来源 |
| --- | --- |
| `requested` | 本轮解析出的模型和强度，含显式请求、继承和默认。 |
| `thread_settings` | 本轮确认的原生线程或会话设置。Codex 开轮后若遇到可恢复的读回错误，会在原绑定仍有效的窗口内补读。配置节原有的平铺 `effective_model` 和 `effective_reasoning_effort` 也表示这一栏。 |
| `effective` | 与原轮绑定的实际执行证据，例如 Codex rollout 的 `turn_context`、ACP 原生逐步配置或服务端报告的重路由。未观察到的字段保留 `unknown` 及原因。 |

收到同轮的模型重路由通知时，可从 `model_reroutes` 核对变化。轮次引用在 `turn_id` 和 `native_turn_id`。读 `token_components` 查看输入、缓存输入、输出、推理和合计，`reported_settled_tokens` 保留可核实的小计。`settlement` 和 `unknown_limits` 说明状态与缺证原因。同轮有多条账目时查该轮的 `records`。任务用量视图将没有轮绑定的记录列在 `unbound`。MCP 的未知 token 项或总量为 `unknown`，CLI 账本的未知总量为 `null`。

## 权限和提问

### 按任务选择 Codex 权限

在 `info(section="policy")` 核对当前连接的权限默认项、可选组合和证据。用 `chancery policy show --state-dir '<STATE_ROOT>'` 查看根策略。需要调整已批准范围时，用 `chancery policy edit --state-dir '<STATE_ROOT>'` 预览并写入，或用 `chancery policy default` 切换默认权限；产能姿态、滚动预算与并发池分别由 `chancery policy posture`、`chancery policy budget` 和 `chancery policy concurrency` 管理。导入后的旧注册仍受各自的路由限制，保留的 `--codex-allow-permission`、`--kimi-permission-mode` 和 `--dsh-permission-policy` 只能继续收窄。

默认项满足任务时省略 `permissions`。Codex 使用 `permissions={"sandbox":"read-only","approval_policy":"on-request"}` 这类对象。非空对象中省略的维度取 `native`，空对象与省略等效。Kimi、DSH 和 Antigravity CLI 使用 `permissions={"mode":"<APPROVED_MODE>"}`，从该 Provider 的策略视图取有效值。显式权限超出当前生效范围时，`dispatch` 在发送前拒绝。

服务在首轮和续轮写 prompt 前核对指定项。未能确认生效时，已受理的操作以 `permission_not_applied` 结束，prompt 尚未发送。写出后查到明确不符时记录 `permission_mismatch`，后续新键的续聊和插话会被拦住。配置收紧后，新键也可能返回 `permission_not_allowed`。在身份检查通过时，已受理的同键同参数请求仍回原记录，改参会报 `request_key_conflict`。原生回调继续按当前请求逐项处理。

显式选择至少一项非 `native` 权限时，用 `status` 或 `result(task_id="<TASK_ID>", section="configuration")` 查请求值、已取证的生效值和相关诊断。沿用原生默认时，`status` 可省略 `permissions`。用 `result(task_id="<TASK_ID>", section="configuration")` 查已从原生取得的 `sandbox` 和 `approval_policy`。

### Antigravity CLI 权限

在 `agy 1.5.23` 探针中，`native` 对应 `default`，工作区内外试写均触发审批。`auto-approve` 对应 `accept-edits`，区内试写直接通过，区外仍触发审批。`skip` 对应 `--dangerously-skip-permissions`，两项试写均无审批回调。网络权限仍为 `unknown`。当前连接的可用档位和证据以 `info(section="policy", provider="agy")` 为准。

### 处理原生待答

收到待答提醒后，沿原操作用 `status` 或原回执的 `wait` 入口取得当前待答项。核对原请求范围和用户授权，再选审阅给出的原选项。以下审阅适用于 Kimi 的权限请求。

- `ready` 给出完整操作范围和 `respond_args`。已有授权覆盖该范围时，加上原 `option_id` 直接 `respond`。这条路径用当前审阅摘要，无需额外读取原件。
- `full_read_required` 要先读完固定的原权限请求及有序更新。核对授权后，用原 `option_id`、`review_sha256` 和 `source_snapshot_sha256` 答复。
- `review_required` 表示当前范围仍待查。需要查明原因时读取原件，等当前请求重新具备允许条件前，可选择有效的原拒绝项或保留待审。

允许答复会先核对审阅，并在写出首字节前复核已接收的更新。任何答复都可能因前沿推进返回 `permission_changed`，包括拒绝项。此时本次答复确证未发，用 `status` 或 `wait` 回读同一请求并核对授权，再按当前参数答复。原生协议按原回调的请求 ID 绑定答复，尚在管道中或还未发出的更新可能在这次复核后才到达。

需要原件时用 `result(task_id="<TASK_ID>", request_id="<REQUEST_ID>")` 取 `snapshot_ref`。原样执行返回的 `reader.argv`，在末尾加 `reader.output_argument` 和工作区内尚不存在的新输出文件路径，避免覆盖已有文件。返回的命令以隔离模式使用当前安装的解释器，无需激活环境。没有本地 reader 时，用同样的 `result` 参数加 `offset=0` 读取原文分页，固定同一 `snapshot_sha256` 读至 `eof=true`。按原绑定核对请求与全部有序更新。完整参数见[权限原件读法](../resources/skills/agent-chancery/references/permission-transport.md)。

Kimi 的结构化表单支持封闭对象中的文本、单选和字符串多选，`content` 还须满足原 `requestedSchema`；不支持任意 JSON Schema 或 URL 问答。明确拒答或取消表单时，用 `action="decline"` 或 `action="cancel"`，省略 `content`。选项式提问用原 `option_id`，省略权限摘要。答完后继续等同一轮。DSH 把业务问题放在普通答案里，原轮结束后用 `followup` 回复。

Codex 的五类回调使用各自的答复形状，不提供 Kimi 的 `respond_args`；只有命令审批使用原 `option_id`。先核原轮、原请求和授权，再按[Codex 回调答复](../resources/skills/agent-chancery/references/operation-details.md#codex-回调答复)操作。`item/permissions/requestApproval` 只授予当前轮原文件系统请求的子集，不支持网络授予或会话授权；命令审批若原菜单提供经核验的会话、执行规则或网络策略选项，按该选项的授权范围判断。URL/challenge、动态工具及旧协议或账户类回调不支持。

## 续聊、取消与找回

要给当前活动的 Codex 原生轮补充指令，用 `steer(task_id="<TASK_ID>", instruction="<UPDATE>", request_key="<STABLE_KEY>")`。插话需要机枢院仍持有该轮的写连接，原轮权限也须符合现行策略、路由和仍在使用的旧旗标。回包包括 `steer_id`、`task_id`、`turn_id`、`state`、`request_key` 和 `replayed`。用 `status` 查当前轮的插话，或从 `result(section="actions")` 分页查动作和证据。

| `state` | 怎么读 |
| --- | --- |
| `not_written` | 有证据确认未写出。 |
| `send_unknown` | 送达待证。一般 RPC 错误也可能进入这一状态，沿原键和原轮继续核对。 |
| `rejected` | 有明确的原生拒绝证据。 |
| `accepted` | 收到与原轮匹配的原生确认，继续核对入轮。 |
| `in_turn` | 在同一原轮找到匹配的用户消息，从最终答复或产物核对是否采纳。 |

同一键及输入只取回原插话，`replayed=true`。证据冲突时可见 `evidence_conflict=true`，仍沿原轮查证。Kimi、DSH 和 Antigravity CLI 不支持插话。收到 `turn_not_active` 时先查原轮，确认终态后用新键 `followup` 开下一轮。

插话后继续按原 `turn_id` 读正文。当原轮终态、入轮插话和各段答复顺序都有可核证据时，交付最后一条插话后的唯一最终答复。先前答复的证据可在 `result(section="actions")` 的 `earlier_final_answers` 中查看。证据冲突时重新按整轮判定最终答复。若当前快照变化，续页携旧摘要会收到 `snapshot_changed`，从同轮首页重新读取。

原轮结束或已确证未发送，又没有待答请求或未决控制动作时，用 `followup(task_id="<TASK_ID>", instruction="<NEXT_INSTRUCTION>", request_key="<NEW_KEY>")` 在原会话继续。Kimi 和 DSH 连接断开后，服务会在可核实旧连接已释放且原会话可恢复时续用。发送状态未知时，保留原任务和请求键，先读 `status` 与 `result(section="diagnostics")`。每次 Kimi 续轮都检查可能出现的 `answer_attribution`：若同连接、同会话的新轮开始时上一轮终态尚不可见，无有效 `messageId` 的重叠正文保留在原始记录、不计入新轮，归属为 `unknown/native_message_id_absent`；上一轮已取消而按顺序归属的片段可能夹带迟到尾文，标为 `limited/previous_prompt_cancelled`。

Codex 断开后，服务会向原生 Codex 申请恢复原线程的写资格，并在发送前确认线程空闲。原线程已有活跃写者时，本次操作显示 `native_owner_conflict` 和 `not_written`。用原键可以查回这次操作。原持有者释放写资格后，可以用新键发起一次显式续聊。恢复应答无法核对时仍可读原轮及诊断。本地退出记录用于排查进程和资源。没有同轮终态证据的原操作仍为未知。续聊可带 `model` 或 `reasoning_effort`。省略的字段继承同一原生会话最近一次确认的设置。没有已确认值时按当前策略或原生默认解析。任务权限仍需满足当前策略和原路由。用 `result(section="configuration", turn_id="<TURN_ID>")` 回读实际配置。

Codex 原轮已有原生终态、正文仍待补证时，按原轮调用 `wait` 或读正文首页可触发后台只读补查。第一次查询可能读到补查前的快照，随后沿同一 `turn_id` 回读。

用 `result(task_id="<TASK_ID>", turn_id="<TURN_ID>", offset=0)` 查原轮正文首页的 `answer_attribution`。若 `reason` 报正文证据冲突，如 `native_answer_source_conflict`，带着原轮引用、归属原因和 `native_record_ref` 去原生线程核对。

停止当前轮用 `cancel(task_id="<TASK_ID>")`。继续查看原轮，区分指令明确未发送、原轮结束和结局未知。ACP 的停止原因是 `cancelled` 且 `native_stop_confirmed=true` 时，可以确认原生取消。Codex 的取消须以同轮原生 `interrupted` 终态确认。Kimi 和 DSH 的已绑定原会话可用 `close(task_id="<TASK_ID>")` 关闭，回读 `native_close` 和 `native_session_closed` 确认结果。关闭后仍可读旧答案。用 `result(section="resource")` 查看进程退役及原生接收排空。Codex 的 `close` 记录本地关闭，原生关闭状态为 `unconfirmed`。若另一 MCP 进程仍持有任务，用原进程所在的连接执行控制。

在 Codex 桌面取消 DSH 任务时，如果 App 拒绝取消，本次 `cancel` 未送达机枢院。用 `status` 查原任务，或用 `wait` 按原轮引用查询。原轮已结束时，核对原生停止原因。

忘记任务 ID 时，可用 `tasks()` 分页查整个状态根，默认 `scope="all"`、每页 20 项，可用 `provider` 筛选。`tasks(scope="mine")` 在 Claude 进程和 hook 的会话身份吻合时按会话查找，同一会话重连后仍可查到已有归属。缺少这类证据时按当前连接查找，换连接后范围也会变化。`scope_basis` 给出 `session` 或 `connection`，按连接时另有 `scope_reason`。需要续页时将 `next_cursor` 传作下一页的 `cursor`，保持范围和筛选条件。

Provider 停用或程序缺失时，可以按原引用读取历史状态、结果和用量。需要关闭这类任务时，`close` 可登记本地关闭，原生关闭确认状态见 `native_close`。

### 写前核对、满额与写锁竞争

Kimi 和 DSH 发送首轮或续轮前，会把已收到的原会话配置更新和该轮准备采用的设置核对到首字节写入。设置冲突时，沿同一操作查 `write_status="not_written"` 和 `result(section="diagnostics")`。已发生的设置动作留在原操作证据里，后续续聊仍从上一次确认的配置解析。

未启用并发池时，`capacity_reached` 返回根级计数。启用 `[delegation.concurrency]` 并发池后，`capacity_reached` 会附带 `limit_scope`（`open` 表示未结束操作达到 `max_open`，`global_execution` 表示全根执行满额，`provider_execution` 表示目标 Provider 池满额）、`blocked_by`、`pool` 和 `global`；常规池满时，如果当前调用方在该池还没有执行占用且仍有 `first_session_burst` 突发名额，仍可派发首单。已确认的阻塞交互会释放执行槽（`interaction_wait`）并只保留未结束名额，满池时按原请求 `respond` 仍可直接回占执行槽。无论哪种模式，按 `read` 查列出的原操作，`occupants_truncated=true` 表示还有占用者；回执按最终 MCP 消息的 UTF-8 字节数裁剪。

跨服务请求续聊或关闭时，`owner_conflict` 可带与资源页同源的 `retirement`。`reason="retirement_in_progress"` 表示原持有者在退役。`task_lock_held_after_retirement` 表示回执所属的写者已经交锁，此次请求遇到了仍被占用的任务锁。先前的 `write_released_at` 不能作为当前取得写资格的依据。需要核对时用 `result(section="resource")` 读取最新回执。关闭记录一旦建立，再次调用 `close` 会回读同一记录，ACP 的 `native_close` 给出 `pending`、`closed` 或 `unconfirmed`。

退役回执的 `state` 描述回收结果，`write_released_at` 记录同一代任务锁的交还时间。资源退出或取证未确认时，回执仍可有交锁时间。

## 切换与回滚

从 v0.2.5 切到 v0.2.6，请按[受管安装切换与恢复](agent-setup.md#v025-到-v026-切换与恢复)操作。下文适用于 v0.2.4 和 v0.2.5。从 v0.2.3 切到 v0.2.4 时，用 [v0.2.4 标签下的切换步骤](https://github.com/MagicGeek2/agent-chancery/blob/v0.2.4/docs/usage.md#切换与回滚)。

### 从健康的 v0.2.4 状态根升级

保留两个版本的安装入口。先把项目里的机枢院 MCP 条目、hook 和 skill 保存到状态根之外的私有位置，记下它们原来的位置和原先获准的全部选项及其值。用旧 MCP 的 `info(section="installation")` 记录 Kimi 的 `permission_mode` 和 DSH 的 `permission_policy`。

Codex 检查 `.codex/config.toml`、`.codex/hooks.json` 和 `.agents/skills/agent-chancery/`。Claude Code 检查 `.mcp.json`、`.claude/settings.json`、`.claude/settings.local.json` 和 `.claude/skills/agent-chancery/`。保存了哪些条目，回滚时就按这些位置恢复。

核对在途任务和待答，保留发送未知的原引用，停止所有共用状态根的 MCP、hook 和其他访问进程。用 v0.2.4 备份，并用该版验证回包中 `backup` 字段指向的归档文件。备份目录应放在状态根外。

```sh
'<CHANCERY_V024>' state backup --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
'<CHANCERY_V024>' state verify --backup '<PRE_UPGRADE_ARCHIVE>'
```

用 v0.2.5 服务首次打开同一个根。它会在独占锁下补装状态扩展。若提示状态根仍在使用，确认同根进程退出后再试。`setup` 对健康 v0.2.4 根会报告 `upgrade_required`，应先通过新版服务打开。可以在终端打开后正常退出，再改宿主配置。

```sh
'<CHANCERY_V025>' serve --state-dir '<STATE_ROOT>' < /dev/null
```

让新版 MCP 和 hook 指向同一新版入口和状态根，按需运行 `setup` 更新项目配置。重开宿主核对来源和根标识，抽查旧原轮、已有用量和可续聊任务。发送未知的操作继续按原任务、原轮及原键查证。

### 恢复到切换前

停止新版同根进程后，先用新版做切后完整归档并验包。它包含新任务，也包含旧任务的续轮、迟到用量和回执。随后用旧版把已验的切前归档恢复到另一个空根。

```sh
'<CHANCERY_V025>' state backup --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
'<CHANCERY_V025>' state verify --backup '<POST_UPGRADE_ARCHIVE>'
'<CHANCERY_V024>' state restore --state-dir '<ROLLBACK_ROOT>' --backup '<PRE_UPGRADE_ARCHIVE>'
```

把已保存的机枢院 MCP 条目、hook 和旧 skill 放回项目。检查升级前列出的各处项目文件，移除替换后仍存在的新版机枢院 hook。保留其他项目配置。将旧版条目和 hook 的启动命令都指向 `<CHANCERY_V024>`，把它们的状态目录统一设为 `<ROLLBACK_ROOT>`。直接改新版配置的路径会留下 0.2.4 无法识别的启动参数或 hook。

没有保存的项目配置时，用旧版的 `config` 重建，带上原先获准的全部选项。选对应宿主的一条命令，填入原来的 Kimi 和 DSH 权限策略，再加上原先配置的程序路径、home、宿主超时和提醒等选项。

```sh
'<CHANCERY_V024>' config --client codex --command '<CHANCERY_V024>' --state-dir '<ROLLBACK_ROOT>' \
  --kimi-permission-mode '<KIMI_PERMISSION_MODE>' --dsh-permission-policy '<DSH_PERMISSION_POLICY>'
'<CHANCERY_V024>' config --client claude --command '<CHANCERY_V024>' --state-dir '<ROLLBACK_ROOT>' \
  --kimi-permission-mode '<KIMI_PERMISSION_MODE>' --dsh-permission-policy '<DSH_PERMISSION_POLICY>'
```

Codex 提醒加 `--codex-desktop-notify`，用输出替换项目里的机枢院 MCP 表和 hook。Claude Code 提醒加 `--claude-hook-wake`，用输出的项目级 `.mcp.json` 条目和项目 hook 片段替换。两种宿主都要检查项目里的新版机枢院 hook 是否已移除。Claude 有自定义服务名时，两条旧 hook 的 matcher 用该名称。把项目 skill 换成 v0.2.4 源码中的版本。

重开宿主后，派任务前用旧 MCP 的 `info(section="installation")` 核对 `providers.kimi.permission_mode` 和 `providers.dsh.permission_policy` 与升级前一致。检查其余选项和旧 hook 的命令与状态根，按宿主提示重新审阅。用旧 MCP 按原引用抽查切前的任务、答案和用量。要查切换后记录，用 v0.2.5 将切后归档恢复到另一个空根。

## 状态维护

维护命令处理整个状态目录。服务在线时外部 SQLite `locking_mode=EXCLUSIVE` 会得到 `SQLITE_BUSY`；做此类诊断前先停止同根服务。备份、整理、恢复和中断处理前，先结束正在使用该目录的 MCP 服务、hook 和其他状态访问进程。按所在卷预留备份、暂存和恢复时新旧数据并存的空间。备份包含机枢院保存的任务、权限原件、用量和提醒回执。Provider home 和调用方原始日志仍在各自的位置。

```sh
chancery state backup --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
chancery state verify --backup '<BACKUP_FILE>'
chancery state compact --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
chancery state restore --state-dir '<STATE_ROOT>' --backup '<BACKUP_FILE>' --backup-dir '<BACKUP_DIR>'
chancery state recover --state-dir '<STATE_ROOT>'
```

`backup` 生成并校验备份，`verify` 可以单独验包。`compact` 整理空间并保留整理前备份；对旧版 v2 Codex 状态根执行 `compact` 时，会在独占暂存代中无损重编码历史 Codex 证据并升级到紧凑 v3 格式，同时保留整理前的 v2 备份用于回退。`restore` 用已验证备份恢复到指定截点，目标已有状态时会先备份它。`--backup-dir` 必须指向状态目录之外，省略时使用状态目录外的同级位置。维护中断时用 `recover` 按已保存的阶段记录处理。恢复后重新打开宿主，抽查所需任务和原结果。

`restore` 接受不存在的路径、空目录或可识别的状态根，目标里只有备份文件时，可把备份移到目标目录外以腾空目标，或改用另一个空目录。

## 用量报告

机枢院随任务收集原生用量证据，能核实的迟到记录可补入。Codex 被调用账目与调用方的 Codex rollout 分开。Codex 被调用方 token 来自已绑定原生线程和轮的累计快照差分。缺可信基线或无法归属时保留未知，重复快照只计一次。目前这类账目缺少匹配费率所需的计费方式、路由和档位，即使传入 `--price-table`，金额仍为未知。其他来源按各自可核的计费维度匹配费率。需要纳入调用方会话时，给出日志或证据清单。同一个会话的记录按原生身份去重。每次 `import` 选择一种来源。

DeepSeek Harness 的用量取自 DSH 本地会话日志。机枢院用 DSH `0.2.2-rc.5` 生成的一轮 v4 日志核对了计数。其他格式也会读取，数字可能有偏差。MCP 用量记录和 CLI 账本通过 `native_format_version` 显示日志头的原值，离线清单在 `original_frontier.native_format_version` 中显示。

对能归属到原轮的日志，机枢院把读到的用量计入总量。优先使用助理消息的 `data.usage`，没有可读计数时尝试最后一条可用的流内用量。合计优先取 `usage.totalTokens`，否则按可读的 token 分项加总。未识别的事件、损坏行和 `usage` 外并列的额外 `totalTokens` 会被跳过。日志后来补写的陌生用量事件也可能漏计。没有可用计数时，总量为未知。

压缩尾部损坏时，可解码的记录仍可计入。一个会话只选一份可读副本，沿用已有日志前缀的副本优先。缺少解码器时，可读的非压缩副本仍可提供数字。各副本内容不一致时，数字以选中的一份为准。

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

`source_kind=codex-app-server` 标记通过 Codex app-server 协议采集的被调用账目，`codex-rollout` 是显式导入的调用方记录。仅按 `--provider codex` 会选中两类。误导入同一被调用线程的 rollout 时导入行标为 `conflict`，不重复计数，范围总量可能未知。

Codex 被调用轮按导出时已留存的证据结算，用量可完整核对时标为 `settled`。结算要求同一原生轮在原连接上有可核实的 `turn/completed`，终态前没有观察中断记录，且原连接上的累计快照差分可确认覆盖该轮用量。最后一笔已入账快照与终态之间留存的用量帧也要核对，已计过的重复快照只算一次。有用量快照记录但总量无法确认时，行标为 `partial`。尚无绑定的用量快照时，列入 `pending`。

如果同一连接在实时终态之后又收到同一轮不同的累计计数，紧接终态导出可能先看到 `settled`。该笔计数写入记录后再次导出，行会改为 `partial`，总量为 `null`。这类到达顺序有离线对照。

`total_tokens=null` 表示该行或汇总范围的总量尚无法确认。`reported_settled_tokens` 保留已核实差分的小计，包含 `partial` 行中可核实的部分。含 `partial` 行的汇总也保留小计，总量仍为 `null`。在 `unknown_limits` 中可查看缺原轮终态、缺可信基线或计数回退等原因，以及以下四种终态和用量证据的缺口。

| `unknown_limits` 原因 | 含义 |
| --- | --- |
| `usage_history_missing_final_snapshot` | 只从历史确认原轮已结束，缺少最终用量证据。 |
| `usage_terminal_evidence_unverified` | 无法核实原连接上同一轮的实时终态帧或其引用。 |
| `usage_observation_interrupted` | 同一轮在实时终态帧之前已有观察结束记录。 |
| `usage_final_snapshot_unconfirmed` | 计数来源、到达顺序或终态前留存的用量帧不足以确认已入账的计数完整。 |

Codex 被调用用量行的 `model` 取该行的原生用量证据。缺少这项证据时，CLI 账目行的 `model` 为 `null`，token 仍按本轮证据结算。查本轮请求、线程设置和实际执行配置时，读取该行的 `turn_configuration`。

账本报告可用 `--since`、`--until`、`--project`、`--provider` 或 `--task-id` 缩小范围。时间参数使用带时区的时间戳，报表的日期分组按 UTC。指定任务时，报告不会分摊整个调用方会话的用量。

可关联原轮的账本行带 `turn_configuration`，其中的 `requested`、`thread_settings` 和 `effective` 与同一轮的 `result(section="configuration")` 共用证据。提醒读回沿用这三栏。投递空间有限时，可按提醒附的 `turn_id` 单独读取配置。历史缺证项带 `missing_legacy_evidence`。

离线重算时，可用 `chancery usage report --evidence-root '<EVIDENCE_DIR>' --manifest input.json`，或用 `chancery usage report --claude-session '<SESSION_FILE>'` 直接读取具名的 Claude 日志。具名 Claude 模式可重复传文件，可加 `--include-subagents`，也可用 `--since`、`--until` 选择时间区间。按需传 `--price-table` 和 `--calendar` 指定复算使用的版本。

省略 `--output` 时，完整 JSON 写到 stdout。指定 `--output` 时，在证据根内或当前目录下新建文件。缺少来源或有效费率时，相应总量或金额为未知。用量报告不查询账户额度。导入范围和报告字段见[用量报告参考](../resources/skills/agent-chancery/references/usage-reports.md)。

## 日常巡检、配额、并发池与阶段复盘

- **摘要查询与目录快读**：调用方查询共享策略和任务列表时，可用 `info(section="policy", view="summary")` 与 `tasks(view="summary")` 降低回包体积并在任务列表中直接看到调用方、模型、推理强度与时长；定向查单家目录时可用 `info(section="agents", provider=..., refresh=false)` 零子进程读取缓存观察，传 `refresh=true` 绕过超时冷却重新探测。
- **产能姿态与近期热度**：用 `chancery policy posture --state-dir <STATE_ROOT> <provider> <workhorse|balanced|conserve|clear> [--note <TEXT>] [--apply]` 预览并切换各执行者的产能姿态（默认预览差异，加 `--apply` 原子生效）。配置后的姿态与近 5 小时、24 小时本地委派用量热度会在 `info(section="policy")` 与 `list_delegates` 中一并透出，帮助调用方优先把重度执行任务卸载给主力池。
- **多源实时配额与滚动预算**：终端可用 `chancery quota --provider <codex|kimi|agy|dsh> [--state-dir <STATE_ROOT>] [--route-id <ROUTE_ID>] [--json]` 随时核查一家或多家 Provider 的配额，MCP 调用方用 `info(section="quota", provider=..., refresh=true|false)` 按需查询或定向刷新（支持同类调用方查询自身获准路由的额度）。Codex 经 `codex app-server` 读取原生限流窗口，Kimi 读取托管登录的 OAuth 用量窗口，Antigravity CLI 经 `agy usage --json` 读取并按 `gemini` 与 `claude_gpt` 模型组区分（`basis="native_live"`）。对缺少原生额度接口的 Provider（如 DSH），可用 `chancery policy budget <provider> [--max-tokens-5h N] [--max-tokens-24h N] [--max-runs-5h N] [--max-runs-24h N] [--note TEXT] [--clear] [--apply]` 配置 `[delegation.budget.<provider>]` 滚动本地预算，按机枢院账本核算（`basis="configured_budget"`）。额度结果只作为分工参考，不硬性拒绝派发或续聊。
- **分 Provider 并发池**：默认策略仍沿用全局 `delegation.max_active`。需要按 Provider 隔离执行槽位、避免单家慢任务或等待人工审批阻塞全局时，可用 `chancery policy concurrency --state-dir <STATE_ROOT> [--max-open N] [--global-max-active N | --clear-global] [--provider <codex|kimi|dsh|agy> --max-active N --first-session-burst N] [--clear] [--disable] [--apply]` 配置 `[delegation.concurrency]`（默认预览，加 `--apply` 生效；`--disable` 可切回旧全局计数）。启用后，调用方可在 `list_delegates` 的 `capacity` 中看到各池的 `eligible_now`、`blocked_by`、`burst_available` 与 `caller_granularity`，已确认进入阻塞交互的任务会释放执行槽仅占 `max_open`，且满池时 `respond` 仍可无死锁回占。
- **终端只读巡检**：用 `chancery ps --state-dir <STATE_ROOT> [--all] [--workspace <PATH>] [--provider ...] [--limit N] [--json]` 随时查看共享并发槽占用、在途或待批任务与已运行时长。启用并发池时，输出同时展示 `open`、`waiting`、各 Provider 池计数，以及每条任务的 `slot_state`（`executing`、`interaction_wait`、`released` 或 `unknown`）和 `caller_granularity`。该命令纯只读运行，不修改通知消费状态或写入活跃 WAL 库。
- **阶段复盘与用户级问题收集箱**。在外部项目完成阶段性开发后，可运行 `chancery review --state-dir <STATE_ROOT> [--workspace <PATH>] [--since <YYYY-MM-DD>] [--until <YYYY-MM-DD>] [--last-calls N] [--last-tasks M] [--json]` 离线提取连续拒绝、慢调用、占槽取消、路线分布与审批提醒五组客观证据，再由 `chancery-review` Skill 结合本阶段对话整理脱敏后的问题草稿。

  经用户确认后，每份新提报通过 MCP `report_issue` 或 `chancery issue add --stdin --json` 新增一条记录。收集箱独立于项目仓库，默认位于 `~/.local/state/agent-chancery/issues.sqlite3`，可用 `CHANCERY_ISSUES_DB` 或 `--issues-db` 覆盖。为每份报告使用稳定的 `request_key`，重试沿用原键，返回的 `replayed` 表明是否重放了原回执。`fingerprint` 供识别同类问题时参考。

  回到机枢院维护时，先用 `chancery issue list` 查看待处理问题。人工确认同根因后，用 `chancery issue merge <source_id...> --into <target_id> [--note TEXT] [--json]` 将一个或多个源条目归并到目标。ID 可以写成 `12` 或 `'#12'`。目标累计次数并汇总严重度和证据引用，保留当前状态。源条目保留原报告和归并前状态，标记为 `merged`，用 `issue list --all` 或 `issue list --status merged` 可见。`issue show <target_id>` 展开源报告，`issue show <source_id>` 显示归并到的目标。用 `issue update` 管理目标的处理状态。

  新版可以直接读取旧收集箱，首次成功写入时自动升级。使用同一收集箱的 v0.2.9 MCP 服务或固定版本 CLI，需要切到新版才能继续接收新提报。切换期间提报失败时，切到新版后沿用原 `request_key` 重试。

## 运行限制

审计满载时，`query` 或 `page` 读通道占到最后一格的请求有单次 200 毫秒的排队宽限，预算从预留时起算；零秒等待和通知回读可能受影响。整次回包还包括调度、处理和写出，超额请求可能收到 `server_busy / audit_backpressure`。强制退出时未提交的审计发布批次最多 8 条一起回滚，已保存的受理记录和此前提交的审计仍可读。

Codex 已核实存活的脱组观察成员会占槽；两个槽都被占住时，补读等任一成员退出后自动接续。`result(task_id="<TASK_ID>", section="resource")` 中的 `observation_slot_diagnostic` 可显示 `native_observation_cleanup_incomplete` 和 `slot_retained=true`。没有已核占用者但退出未证时，三秒隔离后可见 `native_observation_exit_unverified`。

接收序号标识连接内每一次 Codex 帧到达。连接、所有权代次和接收序号共同定位留存记录。受支持的正文增量逐次保存，即使两次到达的内容相同。按路由规则过滤的通知可能只留诊断。部分命令条目只保存身份字段和 `payloadOmitted` 标记，完整输出请按原轮和条目到原生 Codex 线程核对。原件已保存时，轮归属仍可能待证。

强退前尚未提交的帧可能缺失。关停时如果数据库写锁持续超过收尾预算，保留 stderr，其中可能有 `native_receive_drain_incomplete` 诊断。再按原操作核对已保存的记录和同轮终态。外部命令可能在 `app-server` 退出后继续运行，强退后请核对相关进程、文件或其他副作用。

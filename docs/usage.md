# 机枢院使用说明

机枢院通过 MCP 向已安装的 Codex、Kimi Code、DeepSeek Harness（DSH）或 Antigravity CLI（`agy`）委派任务。这四类宿主和 Claude Code 都能发起委派。Grok Build（`grok`）只接受委派。同类分工默认用原生子代理。需要共享限流和逐轮核收时，可按策略显式开放同类派发。

首次接入后，在当前聊天向不同家族的执行者派一个小任务。操作流程见 `chancery guide`，命令参数见 `chancery <子命令> --help`，MCP 参数和返回约定以当前连接的 `tools/list` 为准。

## 安装与配置

准备 Python 3.11 或更高版本、`uv` 和所需的原生程序。先确认程序能在原生入口使用。按手头的安装来源选择一组命令。

```sh
# 从 wheel 安装，在准备存放环境的目录运行
uv venv --python '>=3.11'
uv pip install --python .venv/bin/python '<WHEEL_PATH>'

# 从源码安装，在对应版本的源码根运行
uv sync --locked --no-dev
```

离线安装需备齐 Python 和依赖 wheel，再运行 `uv pip install --offline --no-index --find-links '<WHEELHOUSE>' --python .venv/bin/python '<WHEEL_PATH>'`。安装后运行 `.venv/bin/chancery guide`。受管安装使用 `<INSTALL>/bin/chancery`。[受管安装与程序切换](agent-setup.md#受管安装与程序切换)

初装可用当前用户拥有的空私有目录作为状态根，多宿主可共用。已有根先查[切换与回滚](#切换与回滚)。替换配置中的路径占位符，终端找不到 `chancery` 时用安装入口的路径。App 可能不继承终端的 `PATH`，必要时给服务指定原生程序和解释器。

[用户级 setup](agent-setup.md#用户级-setup)可为五类宿主生成注册，先预览，再确认写入。只给一个项目接入 Codex 或 Claude Code 时，可用[项目级 setup](agent-setup.md#安装并检查)，也可手动合并模板。

```sh
chancery config --client codex --command '<CHANCERY_BIN>' --state-dir '<STATE_ROOT>'
chancery config --client claude --command '<CHANCERY_BIN>' --state-dir '<STATE_ROOT>'
```

- **Codex CLI 和 App**。将模板的 MCP 表合并到项目的 `.codex/config.toml`。CLI 打开项目时按提示确认信任。在 App 打开新目录时，核对目录后点「信任文件夹」，取消会使项目无法进入侧栏。使用 hook 时还需在 CLI 的 `/hooks` 或 App 的 **Settings > Hooks** 审阅。需要异步提醒时见 [Codex 桌面提醒](#codex-桌面提醒)。
- **Claude Code**。执行模板打印的用户级 `claude mcp add` 命令，或将项目片段合并到 `.mcp.json`，选一处即可。进入原项目并用 `/mcp` 核对服务。需要异步提醒时见 [Claude Code 唤醒](#claude-code-唤醒)。

旧版手写配置可重新生成，也可按实际宿主在 `serve` 加 `--caller-family`。如果声明与握手识别出的家族冲突，修正后重连，写操作才可继续。身份未知时，请先核实调用方与目标是否属于不同家族。

重开宿主，在聊天里调用 `info()` 检查服务和状态根，用 `info(section="source")` 核对安装来源。手动安装 skill 时，Codex 用 `.agents/skills/`，Claude Code 用 `.claude/skills/`，连同参考文件一起复制。受管安装可交给 setup 配置。若由 `skm` 等外部 skill 管理器统一维护 skill，在 setup 预览和应用命令中加 `--skip-skills`，只配置 MCP 或 hook；Antigravity 由用户级 setup 写入校验过的本地 skill 副本和 `.chancery-manifest.json`，不在 skill 目录内创建符号链接。MCP 客户端读不到本地 skill 文件时，调用 `info(section="guide")` 获取当前安装版本的只读委派流程（无需调用方身份）；核对内部程序探测记录用 `info(section="calls", include_probes=true)`。[agent-chancery](../resources/skills/agent-chancery/SKILL.md) · [chancery-review](../resources/skills/chancery-review/SKILL.md)

### Kimi Code 调用方

手动接入时，在受信项目的 `.kimi-code/mcp.json` 中加入下列条目。已有 `mcpServers` 时只合并 `agent_chancery`。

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

在项目目录打开 `kimi`，用 `/mcp` 看连接，再实际调用 `info()`。在部分旧版 `kimi acp` 中，首会话会显示连接却找不到工具。保持首会话打开，在同一进程和工作区新建第二个会话试用。[实测版本与设置](releases/v0.2.4.md#已知缺陷和使用限制)

新 Kimi 任务用 `KIMI_CODE_HOME` 或原生默认目录。旧任务冷续聊与采集用量沿用保存的目录。

### DeepSeek Harness 调用方

手动接入时，在装有 `@deepseek-ai/dsh-mcp-client` 的 profile 中添加 patch。下面是 Web 示例，将片段保存为 `agent-chancery.cordis.yml`。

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

运行 `dsh web --patch ./agent-chancery.cordis.yml`，在 Web 会话调用 `mcp__agent_chancery__info`。要保留配置，可将这条 `insert` 合并到所用 profile 的 `cordis.patch.yml`。[DSH 的 stdio MCP 配置](https://deepseek-harness.github.io/deepseek-harness/guide/mcp-memory#接入其他-mcp-服务器)

Kimi 终端与 DSH 可按回执使用原生后台通道。DSH Web 的后台 job 无法唤醒时，可启用 `--dsh-web-scheduled-check`，在原会话按回执创建一次性 Schedule。每次回查会启动模型轮，只在回执允许时续登，登记失败后手动等原操作。[宿主提醒](../resources/skills/agent-chancery/references/operation-details.md#宿主提醒)

### Antigravity CLI 调用方

用[用户级 setup](agent-setup.md#用户级-setup)和 `--client agy` 预览注册，写入后重开 `agy`，在原对话查 `info()`。`mode-b/2` 已支持该订阅，无需额外升级。

收到后台监听待绑定的回执时，在发起委派的原对话按 `host_action` 原样启动命令（工作区沙箱拦截状态目录时按宿主授权在沙箱外执行），保留原票据。单次监听窗口为 3600 秒，期间持续核验原 MCP 存活；核实后台通道后可结束调用轮。到期可在同一对话重挂原票，绑定待证则按原回执查任务。作为执行者使用时，可在首派前用 `info(section="agents", provider="agy")` 查原生菜单和认证。若 `chancery hook watch` 每次都触发 Antigravity 审批，可在原对话的 `/permissions` 允许列表加入 `unsandboxed(<install-dir>/bin/chancery hook watch)`（替换为实际受管安装根），再按回执重挂原命令；未获批准时仍遵循宿主原生审批。

### Claude Code 唤醒

交互式 Claude Code 用 [setup](agent-setup.md#用户级-setup)安装 hook，与 MCP 指向同一安装和状态根。手动用 `chancery config --client claude --claude-hook-wake` 生成旧式模板。若自定义了 MCP 名称，两条 matcher 都要改用实际名称。新版进展接续和会话级查找用 setup 配置。

派发或续聊回执确认 `can_end_turn=true` 后可结束调用轮，等提醒唤醒。漏收、hook 超时或监听到期时，按回执继续 `wait`。关闭提醒时，移除机枢院的 hook 和提醒启动选项，再重开宿主。

### Codex 桌面提醒

```sh
chancery config --client codex --codex-desktop-notify --command '<CHANCERY_BIN>' --state-dir '<STATE_ROOT>'
```

将 MCP 表和模板中的 `UserPromptSubmit`、`Stop`、`Interrupt` 三条 hook 一起安装到受信项目，保留其他条目。在 App 的 **Settings > Hooks** 审阅并信任它们，再重新加载项目。使用 setup 迁移旧 hook 时，按[配置指南](agent-setup.md#确认读卡并写入配置)核对实际写入位置。

机枢院须在同一安装和 Codex home 观察过 `Stop`，派发回执才可能允许结束本轮后等待提醒。收到提醒后在原线程回读。在桌面点了「停止」后，可用仍显示的「继续」接回排队消息。漏收时用 `wait` 查原轮。关闭时移除这三条 hook 和提醒启动选项，再重开宿主。[提醒降级与回读](../resources/skills/agent-chancery/references/operation-details.md#宿主提醒)

被调用的 Codex 仍使用自己的原生环境和受信项目设置，可能加载已有的 MCP 和 hook。

## 本机 Agent 清单

```sh
chancery agents probe --state-dir '<STATE_ROOT>' --project '<PROJECT_DIR>'
chancery agents list --state-dir '<STATE_ROOT>'
```

`setup` 也可建立清单。程序路径失效时重新探测，换程序前先用 `setup --dry-run` 核对路径，再更新注册。认证未知或过期时，先在原生入口核实登录，再用小任务验证访问。路由、别名和备注的用法见 `chancery agents --help`。

Mode B 连接发现同一路径的程序文件已更换时，`info(section="installation")` 和 `info(section="agents")` 按需重读 `--version`，同一次更换共用一次探测。只查缓存用 `info(section="agents", provider="kimi", refresh=false)`。重探失败时版本保留未知。同一连接按文件身份复用失败结果，文件再次更换后可重新探测。登录和执行能力仍需另行核实。

CC Switch 读卡需用户同意。`agents probe` 沿用已记录的选择，首次未授权时跳过，使用 `--cc-switch no` 可撤回并清除卡片和版本观察。卡片是本机配置线索，认证和实跑另有各自证据。Agent 备注可能展示给调用方，只写可分享的能力与限制。[读卡范围](agent-setup.md#确认读卡并写入配置)

## 让调用方主动分工

把分工写入调用方加载的 `AGENTS.md` 或 `CLAUDE.md`。需要独立核对或用户点名时，用 `list_delegates` 查本连接。用 `info(section="agents")` 查模型组合或不可用的原因。用 `info(section="policy", view="summary")` 查看默认权限、`capabilities` 能力档位和硬禁令摘要及近期用量。点名对象不可用时，由用户决定是否更换。

项目约定示例

> 汇总多份可独立校对的发布说明时，先查当前候选。把一组已公开的说明交给合适的外部 Agent，要求逐条附原文。主编核其余材料，检查对方交付后统一合稿。只改一句话时由主编完成。用户指定在本宿主内独立复核时，用原生子代理。

## 委派与读取结果

可以在调用方说「请用机枢院把测试失败交给 Kimi Code 排查，给我失败原因、证据和验证方法」。下面是调用方从派发到读回的最小路径，工作区需已存在。

```text
dispatch(provider="kimi", workspace="<PROJECT_DIR>", instruction="排查测试失败并给出证据和验证方法", request_key="<STABLE_KEY>")
wait(tasks=[{"task_id":"<TASK_ID>","operation_id":"<OPERATION_ID>"}], seconds=10)
result(task_id="<TASK_ID>", turn_id="<TURN_ID>", offset=0)
```

1. **保存回执。** 留下原请求键、任务 ID、操作 ID 和已知的轮 ID。受理、业务请求写出、原生开工各有依据，即使整帧已写出，也可能仍缺原轮归属。发送待证时沿原操作（或已知 `turn_id`）用 `wait` 或 `result(section="diagnostics")` 查证，同键同参数可取回原操作。查证期间避免另起任务或换键重发。
2. **查原轮结局。** 用任务与操作引用固定 `wait` 的范围。等待超时只结束这次读取。收到待答先处理当前请求，随后继续等同一轮。原轮是否结束以匹配的原生终态为依据。本地观察结束、进程退出或 MCP 回包成功仍要查原轮。缺证时报告未知及原因。
3. **核正文及工件。** 固定轮 ID 和快照摘要，按续页位置读到 EOF。摘要变化时从首页重读，回包裁剪时缩小页长。EOF 只说明当前快照读完。还需核对正文完整性、原轮归属和最终段，再结合原生终态判断业务结果。用 `artifact` 读到的是工作区当前文件，按原轮证据核对归属。

只有任务 ID 时，用 `result(section="turns")` 找历史轮。Codex 原轮已终结但正文待证时，用原轮 `wait` 或正文首页触发只读补查。正文归属冲突时，带原件引用到原生线程核对。[送达和原轮结果](../resources/skills/agent-chancery/references/operation-details.md#送达和原轮结果)

### 看进展和用量

派发时可加短名，便于在任务列表、状态和提醒中识别。用 `status` 看原生活动、待答和近期进展。支持周期提醒的宿主可以按任务订阅，静默提醒出现后先查原轮。执行中的 token 是临时累计，结算以原轮用量记录为准。

用 `result(section="usage")` 查任务或原轮的用量，与 CLI 共用账本。需要确认模型、推理强度或权限时，按原轮读 `result(section="configuration", view="summary")`（需要完整细节时省略 `view`），分别核对请求值、线程设置和实跑证据。实际执行缺证时保留未知。

## 同类派发和实际模型

默认策略下，当前家族仍在 `list_delegates.excluded`，原因是 `same_family`。只有获得授权并确认所有共用状态根的服务都支持此策略后，才在完整的候选 `policy.toml` 中增加所需的提供方。下面的示例允许顶层 AGY 和 Codex 各自派发同类执行者。

```toml
[delegation.same_family]
allow = ["agy", "codex"]
max_depth = 1
require_distinct_model_origin = false
```

```sh
chancery policy edit --state-dir '<STATE_ROOT>' --policy-file '<CANDIDATE.toml>' --json
chancery policy impact --state-dir '<STATE_ROOT>' --policy-file '<CANDIDATE.toml>' --json
chancery control --state-dir '<STATE_ROOT>' --json
```

先检查预览中的 `proposed.delegation.same_family` 和影响报告。`requires_live_delegation_context` 表示历史选择无法证明实时父轮。确认发布后在第一条命令末尾加 `--apply`。常驻策略、临时限制和可用容量仍同时生效。`0.4.0-rc4` 遇到这个段会拒绝读取策略。回退前用新版从候选文件中删除整段，保留其他修改，重新预览、应用并核对旧版 `policy show`。只清空 `allow` 仍不兼容。

根深度为 0，`max_depth` 默认 1，可取 1 至 3。所有执行者都受上限约束。同类默认 `nested_delegation="deny"`。确需两跳时将上限设为 2，同类首跳还需显式传 `"allow"`。跨类首跳默认在剩余深度内放行，Grok Build 默认拒绝再委派。Codex 的禁止模式还会禁用已识别的机枢院注册并核对原生回执。遇到 `nested_delegation_denied` 或 `delegation_depth_exceeded`，由原总控收回后续分工。Mode B 的 `tasks`、`status`、`result` 和 `control --json` 活动任务行可按 `delegation` 核对父任务、深度、是否同类和下一跳权限。

分工前看 `list_delegates.rows[].subject` 或 `info(section="agents")` 的目录证据。核收时对每个参与轮次读取 `result(section="configuration", view="summary", turn_id=...)` 的 `subject`。`harness` 是执行程序族，`route` 是注册路由，`account_scope` 只反映已知额度组。要判断模型厂商，核对 `model_origin.level="native_confirmed"` 及其 `value`。`catalog` 和 `declared` 都不足以证明实际执行。严格模式还要求有已确认模型的在途父轮，普通顶层握手无法证明调用方厂商。详见[同类派发与证据边界](design/platform-multi-lm-and-same-family.md)。

### 能力门禁与独立复核

v0.4.0 以 `policy.toml` 的可选 `[capabilities]` 节作为机器可读的能力硬门禁来源。旧式 `delegation.roles` 偏好只保留兼容读取，新策略请改用 `capabilities.tiers`、`capabilities.hard_bans` 与 `capabilities.caveats`；历史 `[delegation.posture.*]` 已退场忽略，能力硬门禁先于实时额度、7d 节奏与预算排序。

```toml
[[capabilities.tiers]]
id = "engineering"
qualified = [
  { model = "deepseek-flash", effort = "high" },
  { model = "k3.1-pro", effort = "high" },
  { model = "gpt-6.3-astra", effort = "high" },
]

[[capabilities.hard_bans]]
selector = { model = "k3-256k" }
disallowed_tiers = ["engineering"]
reason = "上下文不足，不用于大型工程验收"

[[capabilities.caveats]]
selector = { model = "deepseek-flash" }
conditions = ["long_horizon_architecture_review"]
code = "deepseek_flash_supervision_caveat"
note = "长程自主执行与高风险终审仍需更强模型复核"
```

- `capabilities.tiers` 列出任务档位的合格 `model + effort` 集合；调用方传 `task_tier` 时，候选必须落在对应 `qualified` 内，否则返回 `qualified_pool_exhausted` 与候选阻断原因。
- `capabilities.hard_bans` 先于额度排序过滤候选，候选阻断原因带 `capability_banned`（整体拒绝码为 `qualified_pool_exhausted`）；每条必须声明 `disallowed_tiers` 或 `max_context_tokens`，上下文超限记录为 `context_window_exceeded`。
- `capabilities.caveats` 不阻断派发，匹配时在 `list_delegates`、派发回执和 `result(section="configuration")` 中透出 `caveats` 告警。
- 所有策略、文档和 `[capabilities]` 均使用统一模型名，例如 `deepseek-flash`、`deepseek-v4-pro`、`k3.1-pro`、`k3.1-pro-highspeed`、`gpt-6.3-astra`、`claude-opus-5-5`、`gemini-4-neon`。DSH 原始协议名 `["deepseek-account","deepseek-flash"]` 与 Kimi 的 `kimi-code/k3.1-pro` 仍兼容旧策略和旧调用；比较按统一模型名归一，显式原始协议名仍精确选择对应原生菜单项。
- 能力门禁与额度排序严禁静默降级到更弱模型、更低 `reasoning_effort` 或同厂商复核；原生回读发现实际模型或强度与获准请求不一致时返回 `native_selection_mismatch` 并在发送前停止。

独立复核用 `purpose="review"`：

- 用 `reviewed_task_id` 指认被审任务，或直接传 `author_model_origin`（`openai`、`anthropic`、`google`、`moonshot`、`deepseek`）。`reviewed_task_id` 从被审任务已确认的原轮主体解析作者厂商；声明冲突返回 `invalid_params` 且 `reason="author_origin_conflict"`，无法确认返回 `author_origin_unconfirmed`，都缺时返回 `author_origin_required`。
- 复核候选排除作者厂商（单作者排除），并强制使用独立原会话与隔离上下文；默认跨厂商为强偏好，`cross_vendor="required"` 时为硬门禁。没有合格跨厂商候选时返回 `cross_vendor_review_unavailable` 与 `same_vendor_candidates`，绝不静默退回同厂商；只有非 `required` 且显式传 `allow_same_vendor_fallback=true` 才放行，并在回执与同轮配置中留下 `review_gap="same_vendor_fallback"`。
- 同一委托的续轮契约只能收紧不能放宽：首轮记录的 `purpose`、`cross_vendor`、`allow_same_vendor_fallback`、`estimated_context_tokens`、`conditions`、`author_model_origin`、`reviewed_task_id`、`task_tier` 在 `followup` 中不可放宽，否则返回 `capability_contract_downgrade`；复核不能在同一 `task_id` 上自审，传 `reviewed_task_id` 等于当前任务时返回 `review_isolation_unavailable`。省略模型或强度时继承同一原生会话最近一次确认设置，仍按当轮策略复验。

## 权限和提问

### 按任务选择 Codex 权限

用 `info(section="policy")` 查当前连接的默认项和获准组合，用 `chancery policy show --state-dir '<STATE_ROOT>'` 查根策略。修改前用 [JSON 策略预览](#json-策略预览) 核对候选值。旧注册还可能受原路由与保留选项收窄。

默认权限足够时省略 `permissions`。新初始化状态根的 Codex 允许列表默认包含 `native/native` 与 `read-only/never`；其他组合（如 `permissions={"sandbox":"read-only","approval_policy":"on-request"}`）在策略允许时按需指定。Codex 非空组合中省略的维度沿用原生值。Kimi、DSH、Antigravity CLI 和 Grok Build 以 `permissions={"mode":"<APPROVED_MODE>"}` 选择当前连接允许的档位。

服务在首轮和续轮发送前核对指定权限，无法确认生效时停止发送。发出后发现权限不符会拦住后续续聊或插话。按原轮查实际配置，运行中的回调仍逐项核对授权。

无论哪家宿主，`permissions` 都必须是对象而不是 JSON 字符串：Codex 使用 `{"sandbox":"workspace-write","approval_policy":"never"}` 或策略允许的组合（`workspace-write+network` 需配合 `approval_policy="never"`），Kimi、DSH、Antigravity 和 Grok Build 使用 `{"mode":"<获准档位>"}`（如 DSH／Antigravity 的 `auto-approve`、Kimi 的 `auto`）。`dispatch` 的 `provider`、`workspace`、`permissions`、`constraints` 等字段不要混入 `followup`；续轮需要换模型或强度时只用 `followup` 的 `model` 与 `reasoning_effort`。读取 `result` 时保持同一任务、`operation_id` 与已知 `turn_id` 的绑定，续页、摘要和配置核对不要跨轮混读。

### Grok Build 执行者

机枢院只调用 `grok`。在调用方用 `info(section="agents", provider="grok", refresh=true)` 刷新原生目录。探针创建临时 ACP 会话，读取菜单后关闭并删除该会话，不发送任务。只看已有记录时传 `refresh=false`。

`dispatch` 的 `model` 填原生 `modelId` 或配置项的 `value`。例如网关把 `grok-4.6` 显示为 `CIST`，仍要填 `grok-4.6`。只有策略允许且当前会话明确返回 `models._meta.acceptsUnlistedModelIds=true` 时，才会尝试菜单外 ID。原生返回 `-32602` 或回读的 `currentValue` 与请求不同，机枢院会在发送任务前停止。用 `policy.toml` 的 `delegation.deny` 排除不希望使用的模型。

用 `info(section="policy", provider="grok")` 查当前可选档位。旧策略没有 `[permissions.grok]` 时只允许默认档。

| `permissions.mode` | Grok Build 的行为 |
| --- | --- |
| `workspace-write`（默认） | 工作区沙箱，自动批准工具 |
| `read-only` | 只读沙箱，另行禁止 Edit、Write 和 Bash |
| `full-access` | 关闭沙箱，自动批准工具 |
| `ask` | 工作区沙箱，使用原生默认审批。收到 `session/request_permission` 后在原任务用 `respond` 答复 |

**`ask` 不保证每次都询问。** 用户已在 `~/.claude/settings.json` 或 `~/.grok/config.toml` 放行的工具可直接执行。

### Antigravity CLI 权限

用 `info(section="policy", provider="agy")` 查当前路由的档位。已有试写中，原生默认档在区内外都要求审批，自动批准编辑档只放行区内试写，跳过审批档两处均无审批。网络权限仍待取证。[Antigravity 接入与权限](releases/v0.2.7.md)

### 处理原生待答

先沿原操作检查当前请求及其有效范围（提醒或状态附带 `request_read` 时可直接读原件），再核对用户授权。`mode-b/2` 权限审批与需要原件核验的 Kimi 权限请求，先用只读 reader 或 MCP 分页读完固定快照及有序更新，再携 `review_sha256` 与 `source_snapshot_sha256` 按原请求答复。范围仍待查时保留待审，或选择原请求提供的有效拒绝项。审阅后若权限变化，回读同一请求并重新核对授权。具体读法见[权限原件](../resources/skills/agent-chancery/references/permission-transport.md)。

Codex 的文件系统授权限于本轮原请求中已经获准的子集；无选项权限表单（`mcpServer/elicitation/request`）提交 `action`（`accept` 时附 `content`）与双摘要且不传 `option_id`。命令菜单若提供会话级、执行规则或网络策略选项，分别核对该项范围。沿当前请求的回执答复，随后核查答复是否写出并被原生确认。Kimi 的结构化提问按原表单或原选项提交。DSH 的权限请求按配置策略处理，业务问题通常出现在普通答案里，可在原轮结束后续聊。[Codex 回调答复](../resources/skills/agent-chancery/references/operation-details.md#codex-回调答复)

## 续聊、取消与找回

- **活动轮要补指令。** Codex 用 `steer`，需要当前连接仍持有原轮写资格且权限符合现行策略。收到原生确认后继续核对指令确实进入原轮，再验收其后的答复。送达未知时沿原键和原轮查证。只在入轮顺序和原轮终态都能核实时，交付最后一条入轮指令后的唯一最终答复。
- **原会话继续下一轮。** 原轮已终结或已确证未发，且没有待答或未决控制时，用新键 `followup`。未指定的模型和强度继承同一原生会话最近一次确认的设置，缺证时由当前策略或原生默认解析。连接断开后能否恢复，取决于原会话与写资格的核验。Kimi 前轮取消或遇到重叠内容时，检查新轮是否混入迟到尾文。
- **停止或关闭。** 用 `cancel` 请求停止，再看匹配原轮的原生停止证据。若 Codex App 拒绝提交工具调用，先查原轮当前状态。用 `close` 关闭可控会话，再核对原生关闭或本地退役回执。Codex 的关闭记录可以只反映本地关闭。关后仍可读旧轮。
- **找回历史任务。** 用 `tasks()` 查整个状态根，`tasks(scope="mine")` 按可核实的本会话或当前连接筛选。重连后如果只认连接，查询范围会改变。续页保持原筛选。Provider 停用或缺程序时，仍可沿原引用读取已保存的历史答案和用量。

### Codex App 会话归档

默认情况下，机枢院会在 Codex 每轮结束、确认没有待答交互或未决写入后归档自建线程。任务仍可续聊。对机枢院已确认归档的线程，`followup` 会先解档，再恢复原线程，完成后按当前策略处理。旧轮答案仍可用原 `turn_id` 分页读取，已结算用量保留。写连接中断后，后台只读补查历史不会发起归档。可在确认任务终结后用 `close` 或下方的历史清理命令处理。

要让某个任务一直留在侧边栏，在首次 `dispatch` 传 `keep_visible=true`（默认 `false`）。要调整整套服务，在候选 `policy.toml` 里加入下面这段，按策略预览流程发布。省略整段使用默认值。

```toml
[codex.session_hygiene]
mode = "archive_on_idle"
```

| mode | 自动归档时机 |
| --- | --- |
| `archive_on_idle` | 每轮空闲时，以及显式关闭时 |
| `archive_on_close` | 仅显式关闭时 |
| `off` | 不自动归档 |

`close` 结束委托，之后无法再续聊。可用 `native_session_closed=true` 和 `native_close="closed"` 核对归档成功。只想解除本地委托时用 `chancery close --local-only`。若用户手动归档，续聊收到 `thread_archived_externally` 时，请在 Codex App 中解档，再用新的 `request_key` 续聊。归档失败不改变原轮结果或本地关闭状态。用 `result(section="diagnostics", task_id=..., turn_id=...)` 查看该轮的 `codex_archive` 和 `codex_unarchive` 回执。旧版缺少方法会记录 `unsupported`，请求超时等结果未明的情况记为 `outcome_unknown`，先核对原线程，不要盲目重试。

**批量归档历史线程**是单独的显式操作，即使自动策略为 `off` 也可使用。先只读预览，核对候选数和各类排除数，再把这次的 `confirm_digest` 填入第二条命令。可按需加 `--codex-binary` 和 `--codex-home` 选择与原任务相同的安装及资料目录。

```sh
chancery codex archive-legacy --state-dir '<STATE_ROOT>' --dry-run --json
chancery codex archive-legacy --state-dir '<STATE_ROOT>' --confirm-digest '<SHA256>' --json
```

预览只查 Mode B 本地记录。仅纳入自建、原线程和终态可核实的 Codex 任务。接管、外部导入或附着、仍在执行、待答、写入未决、要求保持可见、显式本地解绑和已归档的任务都会排除。候选集合变化会拒绝确认，需重新预览。执行时逐项复核，已有写者占用的任务跳过。汇总中的 `archived`、`already_archived`、`skipped`、`failed` 分别表示本次成功、执行前已归档、跳过和失败。归档与解档只调用 Codex app-server。App 侧边栏何时刷新取决于客户端，原生归档也可能影响派生子线程。

### 关闭与未结束会话清理

验收委托并确认无需续聊后，按 `result` 回执中的 `close_hint` 及时关闭机枢院自建会话，避免未结束会话持续占用名额或累积：

- 机枢院自建会话用 MCP `close(task_id=...)` 记录关闭与处置；重复关闭返回 `replayed`。`close_effect.archive_native_session` 只对未被接管的机枢院自建会话为真，DSH 按原生关闭路径处理。Grok 先尝试 ACP 关闭，再用 `grok sessions delete` 删除该自建会话。用户创建或接管的会话只解除委派。
- 需要只做本地解绑或退役、不触碰原生会话时，使用 CLI：

  ```sh
  chancery close --state-dir '<STATE_ROOT>' <TASK_ID> --local-only --json
  ```

  任务仍在执行时 CLI 返回 `task_in_flight`；被其他写者持有时返回 `owner_conflict`；DSH 和 Grok 自建会话未加 `--local-only` 时返回 `native_close_required`。
- 外部纳管（`user_attached`）、用户自有（`user_owned`）或已被用户接管（`taken_over`）的会话，`close` 只解除委托，绝不归档或删除原生会话。关闭仅用于已终结且无待答、无发送待证的委托；停止执行用 `cancel` 并核对 `delivery`、`prompt_terminal`、`stop_reason` 和 `native_stop_confirmed`，不要让 `close` 代替取消。

### 写前核对、满额与写锁竞争

遇到容量限制，先看是未结束任务积压、共享执行池满，还是目标 Provider 池满。按回执核对占用者和待答，等出槽或按用户授权调整分工。确认进入阻塞交互的任务可释放执行槽，但仍占未结束名额。满池时仍可答复原待答。写资格冲突时，先查原任务的持有者和本次写出情况。先前的交锁回执只证明当时的交还，当前控制需核对原连接和最新状态。

## 切换与回滚

首次写入 DSH 金额限额或临时规则前，先停掉共用该根的旧进程，在根外备份并用旧版验包。确认各入口都已升级并重连，再加 `--apply`。仍在运行的旧连接可能继续接收已被临时禁用的任务。旧版重新打开时无法识别金额字段或临时规则记录。规则到期、撤销或压缩后仍保留历史，回滚时请用旧版把写入前的备份恢复到独立空根。

运行时只打开 `mode-b/2`。已有 `mode-b/1` 根请先停掉共用该根的服务和监听，再运行 `chancery state upgrade --state-dir <root>`。schema 4 等更早格式无法升级，请保留旧根和原版程序，为新安装另选空目录。

切换程序版本前保留原 MCP 条目、hook、Skill 和配置备份。切换后检查各宿主是否使用同一预期入口和状态根。恢复旧版时，用与归档匹配的版本验证并恢复到独立空目录，防止覆盖新任务或迟到证据。

## 状态维护

维护前停掉共用根的服务和监听，在根外备份并预留新旧数据并存的空间。归档覆盖机枢院留存的数据。Provider home 和调用方原始日志需各自保管。

升级 `mode-b/1` 时，`state upgrade` 会先生成根外备份，可用 `--backup-dir <dir>` 指定位置。保留回执中的 `previous_state_backup` 和非空的 `previous_config_backup`。后者单独保存模型目录和价格覆写，便于旧版读取原格式归档。升级不改写策略文件，缺少 `[permissions.grok]` 时只允许 `workspace-write`。若切换中断，运行 `chancery state recover --state-dir <root>` 后再执行升级，已完成时返回 `already_current`。回滚请用原版程序把升级前归档恢复到独立空目录，再放回单独备份的配置文件。

用备份回执给出的实际归档路径替换 `<ARCHIVE>`。

```sh
chancery state backup --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
chancery state verify --backup '<ARCHIVE>'
chancery state restore --state-dir '<EMPTY_ROOT>' --backup '<ARCHIVE>'
chancery state cleanup-temp --state-dir '<STATE_ROOT>' --json
```

备份后用 `state verify` 校验。整理空间用 `state compact`，保留整理前备份。恢复已有状态根时会先备份目标，日常抽查可恢复到独立空目录。维护中断时用 `state recover` 继续处理。若历史强制终止或异常中断在系统临时目录留下了 `ch-state-read.*` 孤立只读快照，可用 `state cleanup-temp` 清理：默认只做只读预览，确认结果后追加 `--apply` 才会删除。清理前会核对锁文件、SQLite 锁探测、进程打开句柄与受保护状态根，不触碰活跃读取副本或真实数据库。参数见 `chancery state <子命令> --help`。完成后从宿主回读所需原任务与结果。

## 用量报告

```sh
chancery usage report --state-dir '<STATE_ROOT>' --provider codex --task-id '<TASK_ID>'
```

对账先定范围。被调用 Codex 按绑定原生轮的累计快照差分记账，调用方 Codex rollout 可显式导入，单独核算。单按 Provider 筛选可能同时包含两类，只查一次委派时加任务筛选。重复的原生记录不会重复计数。

原轮终态、基线或最终计数缺证时，总量保留未知，可报告已核实的小计。迟到证据可能改变结算。Codex 被调用账目缺少匹配费率所需的计费维度，金额保留未知。

DSH 用量来自本地会话日志，现有对账验证覆盖了 v4 样本，其他格式应按该轮原始记录复核。采集压缩日志时，服务的 `PATH` 需要能找到 `zstd`。补齐解码器后可以补采原轮用量。导入、离线重算和费用计算见[用量报告参考](../resources/skills/agent-chancery/references/usage-reports.md)及 `chancery usage <子命令> --help`。

### JSON 策略预览

Agent 和自动化调用 `policy budget` 和 `concurrency` 时带上 `--json`。默认权限用 `policy default … --json`，完整替换用 `policy edit --policy-file <CANDIDATE> --json`。这四条命令只在追加 `--apply` 后发布。预览从只读快照核对基线和本地费用，不创建状态根文件。冷态下也不会生成 WAL 或 SHM。

成功预览返回 `schema="policy-preview/1"` 和 `applied=false`。`operation` 指明子命令，`base_revision` 指明当前常驻策略，`changed` 按文件字节判定。`proposed` 沿用 `policy show` 的策略投影，`source="preview"`、`changed_at=null`，`revision` 为候选文件的 SHA-256。`cost_budget` 按候选限额计算，未设置时为 `null`。临时规则与在途影响另查 `policy override list` 和 `policy impact`。发布返回当前策略，调用方应核对其修订号。不同调用间没有保留写锁。

同一次调用内，即使候选与初读文件相同，返回前也会核对快照版本。如果已有其他发布者改变基线，命令拒绝这次过期的提案。调用方应重新读取并计算候选。

旧调用仍兼容。省略 `--json` 的 `policy default` 会直接设置获准的默认值。未提供候选文件和新选项的 `policy edit` 仍走原编辑与确认流程，取消或文件未变时不发布。自动化应显式使用 JSON 入口。

### Provider 现金预算、API 计费渠道与只读 CC Switch 跟踪

```sh
chancery policy budget grok --state-dir '<STATE_ROOT>' --max-cost-cny-7d 50.00 --max-cost-cny-month 100.00 --timezone Asia/Shanghai --json
chancery policy channel set grok primary --state-dir '<STATE_ROOT>' --kind third_party --pricing-mode cny_per_official_usd --multiplier 0.03 --display-name "Grok 主力渠道" --default --json
chancery policy channel set dsh official --state-dir '<STATE_ROOT>' --kind official --pricing-mode official_cny_table --display-name "DeepSeek 官方 API" --default --json
```

- **原生人民币 / 美元统一硬控。** `policy budget` 支持对 `dsh`、`codex`、`kimi`、`agy` 或 `grok` 设置滚动本地次数/Token 限额（5h / 24h），以及**人民币**（`--max-cost-cny-24h`、`--max-cost-cny-7d`、`--max-cost-cny-month`）或**美元**（`--max-cost-usd-24h`、`--max-cost-usd-7d`、`--max-cost-usd-month`）现金预算；可搭配 `--clear-cost-24h` / `-7d` / `-month` 单独清除某一周期上限。先预览，确认后在命令末尾加 `--apply`。24 小时、7 天滚动窗口与自然月（按指定时区月初起算，默认 `Asia/Shanghai`）均在受理写事务内统一硬控，并与在途现金预留、未决敞口联动；达到上限或预留不足时拒绝新派发，避免并发超支。
- **按计费模式独立核算，历史落账不可变。** 每个按量付费执行器可在 `[delegation.api_channels.<provider>]`（或通过 `chancery policy channel set|remove`）声明多个计费渠道档位：
  - `cny_per_official_usd`：中转倍率模式，**官方美元价 × 渠道倍率 = 实际人民币花费**（每 $1 官方价对应多少元人民币，不经汇率换算）；
  - `official_cny_table`：厂商官方人民币价目表（如 DeepSeek 官方 API 峰谷人民币定价，与 `1×` 概念严格区分，不经汇率换算）；
  - `official_usd`：厂商官方美元直连定价。
  单笔调用在首次结算落账时按派发瞬间锁定的渠道、倍率与价表快照固化金额，后续修改倍率或切换渠道绝不改写历史账单。
- **只读跟踪 CC Switch，隔离未知渠道。** 机枢院不重复实现渠道切换，仅在派发和续跑前只读核对 CC Switch 当前生效卡片及原生端点指纹（数据库与账本均只保存加盐单向哈希，不落盘原始卡片名、ID、URL 凭据或密钥）。未绑定过的新卡片会自动隔离到 `unchanneled:<provider>:<short_fp>` 桶并按保守上限预留，检测冲突则直接 fail closed 阻断。常用渠道管理与按渠道汇总命令：

  ```sh
  chancery channel list --state-dir '<STATE_ROOT>' --json
  chancery channel detect grok --state-dir '<STATE_ROOT>' --json
  chancery channel bind grok primary --state-dir '<STATE_ROOT>' --json
  chancery channel claim grok '<UNCHANNELED_BUCKET>' backup --state-dir '<STATE_ROOT>' --json
  chancery channel reconcile dsh --state-dir '<STATE_ROOT>' --json
  chancery usage report --state-dir '<STATE_ROOT>' --group-by api-channel
  ```

  `claim` 只为已有隔离历史记录补录不可变归属与费用，绝不切换当前活跃渠道；追加 `--expected-generation <N> --apply` 后正式生效。
- **缺日志调用透明估算，不卡死正常派发。** 对已结束但确实找不到原生会话日志的按量调用，系统会将其从在途预留池转出，按近 90 天同模型（或同执行器）已实结调用均值估算并计入已用额度，同时在 `list_delegates`、`info(section="quota")`、`control` 和菜单栏界面明确提示存在未核实的估算项，不再因少量缺日志记录阻断派发；仍在途、缺少预留保护或账目冲突的记录则继续 fail closed。

### 多订阅 Tag、额度经济学与 7d 稳步节奏

同一 Provider 或同一路由下需要轮换多张订阅（例如同日交替使用 Pro 与 Ultra 5x 账号）时，可在候选 `policy.toml` 中声明多个命名订阅 Tag（通过 `policy edit --json` 预览并 `--apply` 发布），同时可选配置展示币种与倍率：

```toml
[delegation.pricing]
display_currency = "CNY"

[delegation.pricing.fx]
usd_to_cny = "7.20"

[delegation.subscriptions.agy-pro]
provider = "agy"
display_name = "AGY Pro"
plan = "pro"
billing_model = "subscription"
monthly_fee = "20.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]

[delegation.subscriptions.agy-ultra-5x]
provider = "agy"
display_name = "AGY Ultra 5x"
plan = "ultra_5x"
billing_model = "subscription"
monthly_fee = "250.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]
```

- **显示名与套餐区分。** 订阅表键名（如 `bonde-james`）作为后端稳定标识，不包含空格；可选 `display_name` 字段按原样保存并展示人类可读名称（例如 `"Bonde James"` 或本身就包含连字符的名称 `"team-alpha"`，界面与 CLI 原样显示，绝不把 `-` 反向替换为空格）。同一大类下不同档位可通过细分 `plan`（如 `pro_200` / `pro_100`，均兼容探针观测到的 `pro`）配合 `monthly_fee` 与 `currency` 明确区分。可通过 `chancery policy subscription set|remove` 或菜单栏额度卡片右上角的「套餐」入口先预览再写入 `policy.toml`（不重复实现 CC Switch 选卡，只补充 CC Switch 缺失的商业档位与月费信息）：

  ```sh
  chancery policy subscription set codex bonde-james --state-dir '<STATE_ROOT>' --plan pro_200 --monthly-fee 200 --currency USD --display-name "Bonde James" --json
  chancery policy subscription set codex bonde-james --state-dir '<STATE_ROOT>' --plan pro_200 --monthly-fee 200 --currency USD --display-name "Bonde James" --expected-revision '<REV>' --apply --json
  chancery policy subscription remove codex-old --provider codex --state-dir '<STATE_ROOT>' --expected-revision '<REV>' --apply --json
  ```

- **动态跟随 CC Switch 模式切换与硬倍率门禁。** 获得读卡同意后，机枢院按 `cc-switch.db` 及其 WAL/SHM 文件戳即时感知当前生效卡片（MCP 服务与 `ChanceryMenuBar` 均通过 macOS 内核事件实时监听变化，绝不把卡片原文写入 SQLite 账本或对外 MCP 回包）。`codex`、`agy` 等混合模式宿主可同时声明订阅档位与 `[delegation.api_channels.<provider>]` 按量渠道：
  - 切到第三方按量 API 卡片时，自动隐藏原订阅额度并转入 PAYG 核算；在机枢院中**确认实付倍率**前自动派发一律 fail closed 阻断（`channel_multiplier_required`，CC Switch 中的 `cost_multiplier` 仅作只读参考提示，绝不自动覆盖或替代已确认倍率），人民币现金预算上限则按需选配（设了则硬拦截，未设则正常记录实付并温和提示）。
  - 切回订阅卡片时，立即作废旧账号额度缓存并触发刷新；在途任务与历史记录始终锁定受理瞬间固化的 `billing` / 渠道身份，订阅折算与按量现金预算严格跨模式隔离，互不污染。
  - 若 CC Switch 活跃卡片与本机原生登录态或自定义端点冲突（`native_mode_mismatch`、`native_account_mismatch`、`cc_switch_conflict`），派发门禁 fail closed 阻断并在界面醒目提示。
- **切换、认领与默认标签迁移。** 原生探针提取套餐等级与单向哈希账号指纹（绝不保存或回显原始邮箱与令牌），已绑定指纹自动匹配对应 Tag。需要手动切换、认领隔离桶（`untagged:<provider>:<short_fp>`），或将此前自动生成的默认标签（如 `codex-default`）及旧标签无损迁移到新声明的命名订阅时，使用 `chancery subscription`，也可在 macOS 菜单栏应用 `ChanceryMenuBar` 的额度卡片顶部一键切换或认领：

  ```sh
  chancery subscription list --state-dir '<STATE_ROOT>' --json
  chancery subscription use agy agy-ultra-5x --state-dir '<STATE_ROOT>' --json
  chancery subscription claim agy '<UNTAGGED_BUCKET>' agy-ultra-5x --state-dir '<STATE_ROOT>' --json
  chancery subscription rename codex codex-default spinningsnail --state-dir '<STATE_ROOT>' --json
  ```

  检测到未绑定指纹或套餐冲突时，机枢院自动将新观测与新调用隔离到待认领桶，不污染旧 Tag 的历史曲线；执行 `claim` 或 `rename` 后整桶历史、指纹绑定与历史调用别名无损归并到目标 Tag（跨账号指纹或套餐冲突时拒绝合并）。
- **效率画像、累计换算、事前预估与 7d 节奏（严格只读，不产生写盘）。** 以下四条 `usage` 子命令均走冷读快照，支持 `--currency CNY|USD`、`--fx-rate`、`--multiplier` 预览参数：

  ```sh
  chancery usage profiles --state-dir '<STATE_ROOT>' --provider codex --subscription-tag codex-pro
  chancery usage economics --state-dir '<STATE_ROOT>' --provider agy --days 28
  chancery usage estimate --state-dir '<STATE_ROOT>' --provider auto --tier engineering --context-tokens 120000
  chancery usage pacing --state-dir '<STATE_ROOT>'
  ```

  - `profiles` 按 `(subscription_tag, provider, model, effort, task_tier)` 及跨 Tag 双视图输出输入输出比、缓存命中率、推理占比、混合单价，以及单轮操作与任务全生命周期双口径分位数。
  - `economics` 按订阅 Tag 跨多天乃至完整 7d 周期累计有效非重置区间的官方 API 金额与百分比降幅，计算 `USD/1%` 与展示币种换算率、单次估算扣点，以及 5h、7d 与 30d 官方 API 产能和相对月费的价值倍率；存在外部共用消耗时诚实标注保守下界。满 3 天且累计降幅至少 10%、有效任务不少于 10 次后，从 `warming_up` 进入 `calibrated_advisory`。
  - `estimate` 用连续经验贝叶斯平滑给出 P50 与 P90 token 和金额估算、目标订阅 5h 与 7d 预估扣点、扣除在途软预留与未决敞口后的保守余量，以及是否触碰暂停线或按量现金上限。
  - `pacing` 展示各活跃订阅 Tag 的 7d 滞回节奏状态（`behind`、`on_pace`、`ahead`、`reserve_exhausted`、`unknown`）、5h 突发护栏、固定本地日切点安全额度与在途敞口。
- **能力优先的预算内按量溢流与自动路由。** `list_delegates` 与 `chancery usage estimate` 按三层统一排位：第一层严格执行 [ADR-0004](adr/0004-capability-gate-and-no-silent-downgrade.md) 能力硬门禁；第二层阻断触碰 5% 保留垫、暂停线或溢出锁定的订阅，以及超出现金预算上限的按量付费渠道；第三层在已付费订阅健康或滞后时优先消化订阅，在订阅因 5h 护栏、日切点或 7d 超前吃紧时自动把合格任务溢流至预算内的按量付费渠道（如 `dsh`、`grok`）。富余额度只提高同能力池内的分流排位，绝不自动提升推理档位。调用方仍可用显式 `dispatch(provider="codex", ...)` 指定执行者；若希望按能力档位与实时预算自动择优，可调用 `dispatch(provider="auto", task_tier="...", workspace="...", instruction="...", request_key="...")`（不可同时传 Provider 专属 `permissions`、`constraints` 或 `keep_visible=true`），受理事务内自动原子检查软预留与现金上限。
- **7 天因果回测门禁与一键回退。** 某个订阅 Tag 积累满 7 天完整周周期后，先用离线因果回测只读核验样本外预测精度与零违规（P90 覆盖率落在 `[85%, 95%]`、P50 平均相对误差不超过 `25%`，且能力门禁、预算止损、跨 Tag 隔离与禁止自动升档均保持零违规）。达标后再加 `--apply` 写入 `probe/qebt-*` 凭证解锁 `calibrated_active` 自动节奏优先；需要回退时执行 `--rollback` 立即回到 `calibrated_advisory`，不改动任何配额历史、用量账本或策略文件。详见 [ADR-0009](adr/0009-quota-economics-and-pacing.md) 与 [离线路由回放说明](../tools/route_advisor/README.md#7-天因果回测门禁与一键回退)。

  ```sh
  .venv/bin/python -m tools.route_advisor.backtest_gate --state-dir '<STATE_ROOT>' --provider agy --tag agy-pro --json
  .venv/bin/python -m tools.route_advisor.backtest_gate --state-dir '<STATE_ROOT>' --provider agy --tag agy-pro --apply --json
  .venv/bin/python -m tools.route_advisor.backtest_gate --state-dir '<STATE_ROOT>' --provider agy --tag agy-pro --rollback --json
  ```

### 模型目录、2026 基准与根内覆写

v0.4.0 内置 2026 基准模型目录和价表（价表版本 `2026-12-15-v0.4.0`，检索日期 `2026-12-15`），统一维护模型厂商、上下文窗口、最大输出、定价家族与 API 等价费率；无需升级代码即可用状态根内的可选文件更新。内置结构基线如下（`M` 表示每百万 token 的未缓存输入／缓存读取／输出美元价，另有标注处除外；完整费率、来源 URL 和时钟边界见内置价表与 `usage report` 的 `pricing_versions`）：

| 模型（统一模型名） | 上下文 / 最大输出 | 2026 基准价要点 |
| --- | --- | --- |
| `gpt-6.3-astra`、`gpt-6.2-astra` | 1,050,000 / 128,000 | `8 / 0.40 / 40`；输入超过 272,000 token 时 `16 / 0.80 / 60` |
| `gpt-6.2-sol`、`gpt-6.1-sol` | 1,050,000 / 128,000 | `2 / 0.10 / 10`；长上下文 `4 / 0.20 / 15` |
| `gpt-6.1-terra` | 1,050,000 / 128,000 | `1 / 0.05 / 5`；长上下文 `2 / 0.10 / 7.50` |
| `gpt-6-luna` | 1,050,000 / 128,000 | `0.10 / 0.01 / 0.50`；长上下文 `0.20 / 0.02 / 0.75` |
| `claude-opus-5-5` / `claude-sonnet-5-5` / `claude-fable-5-2` / `claude-haiku-5-5` | 1,000,000 / 未知 | 五列：未缓存输入／5m 缓存写／1h 缓存写／缓存读／输出；`4/5/8/0.20/20`、`2/2.50/4/0.10/10`、`8/10/16/0.20/40`；Haiku 前 100,000 token 为 `0.10/0.125/0.20/0.01/0.50`，超出后 `0.50/0.625/1/0.05/2.50` |
| `grok-4.6` | 500,000 / 未知 | `2 / 0.50 / 6`（基准价） |
| `gemini-4-carbon` / `gemini-4-neon` / `gemini-4-hydrogen` / `gemini-helium` | 1,000,000 / 未知 | `4 / 0.20 / 20`、`3 / 0.15 / 15`、后两者均为 `1.50 / 0.075 / 7.50` |
| `k3.1-pro` / `k3.1-pro-highspeed` | 1,048,576 / 未知 | `2 / 0.20 / 10`、`4 / 0.20 / 20`；`k3-256k` 与 `kimi-k2.5` 为 256,000 上下文 |
| `deepseek-flash` | 1,000,000 / 384,000 | 定价家族 `deepseek-v4-flash`；峰值 `0.30 / 0.006 / 1.20`，非峰值 `0.15 / 0.0030 / 0.60` |
| `deepseek-v4-pro` | 1,000,000 / 未知 | 峰值 `1.32 / 0.044 / 3.96`，非峰值 `0.660 / 0.0220 / 1.980` |

Grok 的 `session/prompt` 按轮汇总多次调用。输入已含缓存读，未缓存输入按两者之差计算。**单次调用输入超过 200K 时可能加价**，原生汇总没有逐次输入量，账本始终按基准价估算。长上下文任务可能低估费用，请对照实际账单。

DSH 峰谷按 `Asia/Shanghai` 的 2026–2027 年国家法定节假日日历计算：工作日 09:00–12:00 与 14:00–18:00 为峰值，周末和法定节假日为非峰值；DeepSeek 官方人民币价目表（`official_cny_table`）为 `deepseek-v4-flash` 峰值 `¥2.00 / ¥0.04 / ¥8.00`、`deepseek-v4-pro` 峰值 `¥9.00 / ¥0.30 / ¥27.00`（每百万 token，非峰值五折）。Claude 与 Gemini 的最大输出上限对无基线者保留未知；`deepseek-flash` 的元数据别名（`deepseek-v4-flash`、`deepseek-v4.1-flash`、`deepseek-v4.1-flash-1214`、`deepseek-v4-flash-vision-exp`）共享其窗口和定价家族，但不作为策略身份等号。

状态根建立为 `mode-b/2` 后，可放置以下三个私有常规文件（`chmod 600`，归当前用户所有；目录内出现符号链接、组/其他权限或非法内容会 fail closed）：

- `<STATE_ROOT>/model-catalog.toml`：`schema = "agent-chancery-model-catalog/v1"`，顶层可含 `version` 与 `models."<统一模型名>"`，模型表可覆写 `origin`、`context_window_tokens`、`max_output_tokens`、`pricing_family` 和可选的 `quota_group`（AGY 配额组，仅允许 `gemini` 或 `claude_gpt`），并追加 `aliases`、`wire_ids`、`providers`。通过状态根模型注册表加载时，任何字段错误会拒绝整个文件，不做部分生效。
- `<STATE_ROOT>/pricing-override.json`：`schema = "agent-chancery-price-table/v1"`，提供 `version`、`retrieved_on`、`sources`、`rates`，可选 `model_aliases` 与 `dated_model_families`。同一 provider 与模型的费率整体替换基准，别名和来源合并；任一非法条目会使价格解析失败。带 `--state-dir` 的 `usage report` / `usage import`、本地费用预算与 `control` 均自动读取该根内价表覆写。
- `<STATE_ROOT>/calendar_override.json`：`schema = "agent-chancery-calendar/v1"`，用于扩展或覆写 2028 年及以后的法定节假日与峰谷日历；由 `Pricing.for_state_root` 自动加载并纳入状态根白名单与备份。

```toml
# <STATE_ROOT>/model-catalog.toml
schema = "agent-chancery-model-catalog/v1"
version = "2026-12-15"

[models."deepseek-flash"]
origin = "deepseek"
providers = ["dsh"]
context_window_tokens = 1000000
max_output_tokens = 384000
pricing_family = "deepseek-v4-flash"
aliases = ["deepseek-v4.1-flash-1214"]
wire_ids = ['["deepseek-account","deepseek-flash"]']
```

```json
{
  "schema": "agent-chancery-price-table/v1",
  "version": "2026-12-20",
  "retrieved_on": "2026-12-20",
  "sources": {"vendor": "https://example.com/pricing"},
  "rates": [
    {
      "provider": "dsh",
      "model": "deepseek-flash",
      "billing_method": "api_equivalent",
      "route": "standard",
      "tier": "peak",
      "currency": "USD",
      "per_tokens": 1000000,
      "source": "vendor",
      "components": {
        "uncached_input_tokens": "0.30",
        "cache_read_tokens": "0.006",
        "output_tokens": "1.20"
      }
    }
  ]
}
```

覆写只替换基准价表中同 provider 与模型的费率，若要保留峰谷双档需同时列出 `peak` 与 `off_peak`。模型目录只更新机枢院内部的统一模型名事实与准入校验，不改变外部宿主原生菜单；修改前先备份状态根，按[切换与回滚](#切换与回滚)确认无旧写者并核对解析结果。覆写文件不会把空目录初始化为状态根。

## 日常巡检、配额、并发池与阶段复盘

- **巡检。** 用 `chancery ps --state-dir '<STATE_ROOT>'` 查在途、待批和容量占用。Mode B 可用 `chancery control --state-dir '<STATE_ROOT>' --json` 从同一只读快照查策略、默认权限、临时规则、执行池、任务和近窗用量；需要精简体积与有界历史列表时可加 `--compact` 和 `--delegation-limit <N>`（会保留全表精确汇总字段 `sessions_count`、`delegations_total`、`delegations_truncated` 和 `delegation_counts`）。省略 `--json` 看简表。核对特定注册时带上原 `--route-id` 和程序路径选项。返回忙时稍后复查。
- **只读指南与调用审计。** `info(section="guide")` 返回当前安装版本的只读委派流程（含 `workflow`、`selection`、`dispatch`、`review`、`watch`、`close` 字段），不要求调用方身份，也不启动原生程序，适合本地 skill 文件不可读或需要向旧连接核对流程时兜底。要审计内部程序探测时用 `info(section="calls", include_probes=true)`；默认调用视图省略内部 `agent_program_probe` 记录。`provider`、`cursor`、`limit` 仅用于 `section="calls"`，可结合 `latest_audit_failure` 定位失败。
- **跨进程查额度与自动保鲜。** Mode B 的 `info(section="quota")`、`list_delegates` 和 `control --json` 复用相同注册、原生目录与程序的观测。`quota_scope="shared_modeb_cache"` 表示共享读数，`age_seconds` 是距观测的秒数。MCP 端调用 `info(section="quota")`（省略 `refresh`）时，5 分钟内直接复用进程内或共享 SQLite 缓存；若任一获准订阅源（Codex、Kimi Code、Antigravity CLI）缺失、超过 5 分钟、窗口已过重置点或不完整，会自动非阻塞补刷（已有同源探测在途时不排队阻塞）；需要零探针冷读时显式传 `refresh=false`。此外，各订阅源任务自然完工后会按冷却自动观察并写入共享缓存（Codex 复用已打开的 `app-server` 管道零额外拉起 `account/rateLimits/read`，60 秒冷却；Kimi 与 Antigravity 在后台按 5 分钟共享 TTL 冷却刷新）。旧根及无根只有进程内读数。
- **主动阻塞刷新。** `info(section="quota", provider="kimi", refresh=true)` 阻塞合并刷新一家（同一进程 5 分钟内已有新鲜观测或已有探测在途时直接复用/合并）。省略 `provider` 可并行刷新策略允许的所有原生源。CLI 用 `chancery control --state-dir '<STATE_ROOT>' --json --refresh-quota all`，也可重复传 `--refresh-quota codex` 和 `--refresh-quota agy`。逐家查 `last_attempt`，CLI 有失败会返回非零并列出 `refresh_errors`。绑定可写 Mode B 根时，成功的定向、自动与完工后观测都会写入脱敏共享缓存。
- **命令行查额度。** `chancery quota` 默认只读缓存，等同于 `--cached`，不探测、不写库。加 `--refresh` 主动探测一次。加 `--watch` 在前台按授权和冷却规则刷新，按行输出告警跃迁事件（NDJSON）。按 Ctrl+C 退出，也可用 `--max-rounds` 限制轮次。请沿用原注册的路由与程序选项，监听 Antigravity 时用 `--caller-model` 指定主控实际模型。

  ```sh
  chancery quota --provider codex --state-dir '<STATE_ROOT>' --json
  chancery quota --provider codex --state-dir '<STATE_ROOT>' --refresh --json
  chancery quota --provider codex --state-dir '<STATE_ROOT>' --watch --interval 30
  ```

- **额度与耗额。** `quota.advice` 及窗口的 `pace_state`、`burn_pp_per_hour`、`estimated_exhaustion_at` 是分工参考。分工前同时核对 7d 与 5h 窗口：5h 仍为 100% 不代表健康，若 7d 余量偏低或 `pace_state="ahead"`、`will_exhaust_before_reset=true`，按紧张窗口收紧分工建议（候选 `quota_state` 会降为 `caution` 或 `critical`），不要只看 5h 满额就继续加派；`advice` 按 `native_block`、`critical`、`unknown`、`ahead`、`on_pace`、`behind` 取最严重项，但滚动窗口（如 Kimi 的 5h 滚动窗）的 `unknown` 不会遮蔽固定 7d 窗口的 `ahead` 预警。固定窗口取得至少三个同段样本且跨度满十分钟才估速。Kimi 五小时滚动窗与两个月窗不推算固定起点。Antigravity 按目标模型组显示。Mode B 的 `info(section="quota")` 和 `control --json` 还提供 `task_usage`，按已确认模型和强度统计本地已结算任务。共享订阅的下降量不能折作单个任务费用。任意 Provider 可用 `policy budget` 配置本地滚动预算或美元软预算。详见[额度信号与边界](design/fine-grained-quota-signals.md#生产-json-与存储边界)。
- **并发与分工。** 可用 `chancery policy concurrency` 按 Provider 设执行池，分工优先依据实时额度、7d/5h 节奏与预算余量动态决策。常规池满时，有首单突发名额且当前调用方未占用该池才可用该名额。以 `list_delegates` 的当前路由信息判断能否接单，修改策略前先预览。
- **阶段复盘。** 用 `chancery review` 回看拒绝、慢调用、监听失联（`watch_loss_count`）和待批。可用 `--view summary`、`--section`、重复 `--workspace` 或 `--project` 控范围，并核对 `unscoped` 无归属调用计数。完整视图的 `--section routes` 按 `model + effort` 展示调用次数、P50/P95 耗时、续轮、取消和终态。用户确认后，机枢院共性问题用 `report_issue` 或 `chancery issue add` 独立收件，重试沿用原键，维护时再核对并归并同类条目。个性化模型体感偏差确认后记录到 `~/.config/agent-chancery/model-observations.md`，不写入问题收件箱（`issue inbox`）。

### 在 Mode B 预演变更和临时收紧

```sh
chancery policy impact --state-dir '<STATE_ROOT>' --deny-provider kimi --model '<MODEL>' --limit 100 --json
chancery policy impact --state-dir '<STATE_ROOT>' --policy-file '<CANDIDATE.toml>'
```

第一条追加一条候选禁令，可选 `--effort`，Codex 还支持 `--service-tier`。第二条比较完整候选文件。两者只读，按当前生效的临时规则对照两侧，另列各路由的默认派发。默认取最近 100 次已受理操作，上限 1,000。看 `sample.truncated` 判断有无截断。

先看新增拒绝和新增无法解析。例如仅禁用某个模型，也可能让省略模型且没有已知默认值的请求无法准入。每次操作只归一类，另三类为两边均放行、原已受阻和证据不足。多项缺参可同时计入 `newly_unresolved_by_field`。预演复用已存选择、权限和可知的零上限，不读指令或审批正文，不预测原生目录变化、调用方身份或实时空位。

```sh
chancery policy override add deny kimi --duration 30m --state-dir '<STATE_ROOT>'
chancery policy override add concurrency_cap dsh --max-active 1 --duration 1d --state-dir '<STATE_ROOT>'
chancery policy override list --state-dir '<STATE_ROOT>'
chancery policy override revoke '<ID>' --state-dir '<STATE_ROOT>'
```

`add` 和 `revoke` 默认预览，加 `--apply` 才生效。期限用正整数加 `s/m/h/d` 或改用带时区的 `--until`。用 `list --all` 查已到期和已撤销的规则。临时禁令可加 `--model`、`--effort` 或 `--model-origin`。执行上限取最严值，含首单突发，0 暂停新接单。

临时规则只影响新 `dispatch`、新 `followup` 和相关展示。到期自动失效，在途 `respond`、`steer` 继续按常驻策略核验。规则随状态根备份，常驻 `policy.toml` 保持原样。首次写入前请按[切换与回滚](#切换与回滚)核对旧连接和备份。

## 运行限制

- 正常关停会尽量保存已接收的原生记录。强退或繁忙时，末段记录可能缺失，补读也可能暂时受阻。保留服务的 stderr 后按原轮查询。外部命令可能在本地 app-server 退出后继续运行，需要核对相关进程、文件和其他副作用。
- Codex 观察进程仍存活时可能占用补读名额。补读一直等待时用 `result(section="resource")` 核对资源交还及观察进程。接收顺序只说明记录在连接上的到达顺序。正文归属仍要查原轮，部分命令输出需回原生线程核对。
- `artifact` 读取工作区内的普通 UTF-8 文件，使用相对路径，链接须留在工作区内。Kimi 的整文件上限为 8 MiB。分页能处理宿主回包预算，整文件超限时改用获准的工作区访问方式。

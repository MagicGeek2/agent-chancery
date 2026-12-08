# 机枢院使用说明

机枢院通过 MCP 向已安装的 Codex、Kimi Code、DeepSeek Harness（DSH）或 Antigravity CLI（`agy`）委派任务。这四类宿主和 Claude Code 都能发起委派。同类分工用宿主的原生子代理，机枢院拒绝已识别的同类写操作。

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

重开宿主，在聊天里调用 `info()` 检查服务和状态根，用 `info(section="source")` 核对安装来源。手动安装 skill 时，Codex 用 `.agents/skills/`，Claude Code 用 `.claude/skills/`，连同参考文件一起复制。受管安装可交给 setup 配置。[agent-chancery](../resources/skills/agent-chancery/SKILL.md) · [chancery-review](../resources/skills/chancery-review/SKILL.md)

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

用[用户级 setup](agent-setup.md#用户级-setup)和 `--client agy` 预览注册，写入后重开 `agy`，在原对话查 `info()`。已有 schema 4 状态根如果需要扩展订阅结构，先走[状态根升级步骤](agent-setup.md#为已有-schema-4-状态根启用-antigravity-提醒)。

收到后台监听待绑定的回执时，在发起委派的原对话按 `host_action` 原样启动命令，保留原票据。核实后台通道后可结束调用轮。到期可在同一对话重挂原票，绑定待证则按原回执查任务。作为执行者使用时，可在首派前用 `info(section="agents", provider="agy")` 查原生菜单和认证。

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

CC Switch 读卡需用户同意。`agents probe` 沿用已记录的选择，首次未授权时跳过，使用 `--cc-switch no` 可撤回并清除卡片和版本观察。卡片是本机配置线索，认证和实跑另有各自证据。Agent 备注可能展示给调用方，只写可分享的能力与限制。[读卡范围](agent-setup.md#确认读卡并写入配置)

## 让调用方主动分工

把分工写入调用方加载的 `AGENTS.md` 或 `CLAUDE.md`。需要独立核对或用户点名时，用 `list_delegates` 查本连接。用 `info(section="agents")` 查模型组合或不可用的原因。点名对象不可用时，由用户决定是否更换。

项目约定示例

> 汇总多份可独立校对的发布说明时，先查当前候选。把一组已公开的说明交给合适的外部 Agent，要求逐条附原文。主编核其余材料，检查对方交付后统一合稿。只改一句话时由主编完成。用户指定在本宿主内独立复核时，用原生子代理。

## 委派与读取结果

可以在调用方说「请用机枢院把测试失败交给 Kimi Code 排查，给我失败原因、证据和验证方法」。下面是调用方从派发到读回的最小路径，工作区需已存在。

```text
dispatch(provider="kimi", workspace="<PROJECT_DIR>", instruction="排查测试失败并给出证据和验证方法", request_key="<STABLE_KEY>")
wait(tasks=[{"task_id":"<TASK_ID>","operation_id":"<OPERATION_ID>"}], seconds=10)
result(task_id="<TASK_ID>", turn_id="<TURN_ID>", offset=0)
```

1. **保存回执。** 留下原请求键、任务 ID、操作 ID 和已知的轮 ID。受理、业务请求写出、原生开工各有依据，即使整帧已写出，也可能仍缺原轮归属。发送待证时沿原操作用 `wait` 或 `result(section="diagnostics")` 查证，同键同参数可取回原操作。查证期间避免另起任务或换键重发。
2. **查原轮结局。** 用任务与操作引用固定 `wait` 的范围。等待超时只结束这次读取。收到待答先处理当前请求，随后继续等同一轮。原轮是否结束以匹配的原生终态为依据。本地观察结束、进程退出或 MCP 回包成功仍要查原轮。缺证时报告未知及原因。
3. **核正文及工件。** 固定轮 ID 和快照摘要，按续页位置读到 EOF。摘要变化时从首页重读，回包裁剪时缩小页长。EOF 只说明当前快照读完。还需核对正文完整性、原轮归属和最终段，再结合原生终态判断业务结果。用 `artifact` 读到的是工作区当前文件，按原轮证据核对归属。

只有任务 ID 时，用 `result(section="turns")` 找历史轮。Codex 原轮已终结但正文待证时，用原轮 `wait` 或正文首页触发只读补查。正文归属冲突时，带原件引用到原生线程核对。[送达和原轮结果](../resources/skills/agent-chancery/references/operation-details.md#送达和原轮结果)

### 看进展和用量

派发时可加短名，便于在任务列表、状态和提醒中识别。用 `status` 看原生活动、待答和近期进展。支持周期提醒的宿主可以按任务订阅，静默提醒出现后先查原轮。执行中的 token 是临时累计，结算以原轮用量记录为准。

用 `result(section="usage")` 查任务或原轮的用量，与 CLI 共用账本。需要确认模型、推理强度或权限时，按原轮读 `result(section="configuration")`，分别核对请求值、线程设置和实跑证据。实际执行缺证时保留未知。

## 权限和提问

### 按任务选择 Codex 权限

用 `info(section="policy")` 查当前连接的默认项和获准组合，用 `chancery policy show --state-dir '<STATE_ROOT>'` 查根策略。修改前用 `policy edit` 预览。旧注册还可能受原路由与保留选项收窄。

默认权限足够时省略 `permissions`。例如只读排查可在策略允许时指定 `permissions={"sandbox":"read-only","approval_policy":"on-request"}`。Codex 非空组合中省略的维度沿用原生值。Kimi、DSH 和 Antigravity CLI 以 `permissions={"mode":"<APPROVED_MODE>"}` 选择当前连接允许的档位。

服务在首轮和续轮发送前核对指定权限，无法确认生效时停止发送。发出后发现权限不符会拦住后续续聊或插话。按原轮查实际配置，运行中的回调仍逐项核对授权。

### Antigravity CLI 权限

用 `info(section="policy", provider="agy")` 查当前路由的档位。已有试写中，原生默认档在区内外都要求审批，自动批准编辑档只放行区内试写，跳过审批档两处均无审批。网络权限仍待取证。[Antigravity 接入与权限](releases/v0.2.7.md)

### 处理原生待答

先沿原操作检查当前请求及其有效范围，再核对用户授权。Kimi 权限请求如果已有完整审阅，可以按回执用原选项答复。回执要求读原件时，先用只读 reader 或 MCP 分页读完固定快照及有序更新，再按原请求答复。范围仍待查时保留待审，或选择原请求提供的有效拒绝项。审阅后若权限变化，回读同一请求并重新核对授权。具体读法见[权限原件](../resources/skills/agent-chancery/references/permission-transport.md)。

Codex 的文件系统授权限于本轮原请求中已经获准的子集。命令菜单若提供会话级、执行规则或网络策略选项，分别核对该项范围。沿当前请求的回执答复，随后核查答复是否写出并被原生确认。Kimi 的结构化提问按原表单或原选项提交。DSH 的权限请求按配置策略处理，业务问题通常出现在普通答案里，可在原轮结束后续聊。[Codex 回调答复](../resources/skills/agent-chancery/references/operation-details.md#codex-回调答复)

## 续聊、取消与找回

- **活动轮要补指令。** Codex 用 `steer`，需要当前连接仍持有原轮写资格且权限符合现行策略。收到原生确认后继续核对指令确实进入原轮，再验收其后的答复。送达未知时沿原键和原轮查证。只在入轮顺序和原轮终态都能核实时，交付最后一条入轮指令后的唯一最终答复。
- **原会话继续下一轮。** 原轮已终结或已确证未发，且没有待答或未决控制时，用新键 `followup`。未指定的模型和强度继承同一原生会话最近一次确认的设置，缺证时由当前策略或原生默认解析。连接断开后能否恢复，取决于原会话与写资格的核验。Kimi 前轮取消或遇到重叠内容时，检查新轮是否混入迟到尾文。
- **停止或关闭。** 用 `cancel` 请求停止，再看匹配原轮的原生停止证据。若 Codex App 拒绝提交工具调用，先查原轮当前状态。用 `close` 关闭可控会话，再核对原生关闭或本地退役回执。Codex 的关闭记录可以只反映本地关闭。关后仍可读旧轮。
- **找回历史任务。** 用 `tasks()` 查整个状态根，`tasks(scope="mine")` 按可核实的本会话或当前连接筛选。重连后如果只认连接，查询范围会改变。续页保持原筛选。Provider 停用或缺程序时，仍可沿原引用读取已保存的历史答案和用量。

### 写前核对、满额与写锁竞争

遇到容量限制，先看是未结束任务积压、共享执行池满，还是目标 Provider 池满。按回执核对占用者和待答，等出槽或按用户授权调整分工。确认进入阻塞交互的任务可释放执行槽，但仍占未结束名额。满池时仍可答复原待答。写资格冲突时，先查原任务的持有者和本次写出情况。先前的交锁回执只证明当时的交还，当前控制需核对原连接和最新状态。

## 切换与回滚

从 v0.2.5 切到 v0.2.6 按[受管安装切换与恢复](agent-setup.md#v025-到-v026-切换与恢复)。从 v0.2.3 切到 v0.2.4 用 [v0.2.4 标签下的切换步骤](https://github.com/MagicGeek2/agent-chancery/blob/v0.2.4/docs/usage.md#切换与回滚)。以下步骤适用于健康的 v0.2.4 根切换到 v0.2.5。

### 从健康的 v0.2.4 状态根升级

1. 保留两个固定版本入口。在状态根外保存原 MCP 条目、hook、skill 和已经批准的所有选项，记下保存位置。用旧连接的 `info(section="installation")` 记录 Kimi、DSH 当前权限策略。
2. 核对在途任务和待答，保留发送未知的原引用。停止所有共用该根的 MCP、hook 和其他访问进程。在根外做切前备份，并用同版程序验证生成的归档。
3. 用 v0.2.5 的 `serve` 首次打开同一状态根以安装状态扩展。若 setup 提示先升级，先完成这一步并正常退出。若根仍被占用，确认同根进程都退出再试。

```sh
'<CHANCERY_V024>' state backup --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
'<CHANCERY_V024>' state verify --backup '<PRE_UPGRADE_ARCHIVE>'
'<CHANCERY_V025>' serve --state-dir '<STATE_ROOT>' < /dev/null
```

切换 MCP 与 hook 时统一指向新版本及同一状态根，并更新对应 skill。重开宿主核对版本来源和根标识，抽查升级前的原轮、用量与可续聊任务。发送待证的原操作继续沿原引用查证。

### 恢复到切换前

停掉共用根的新版进程。先用新版保存并验证切后归档，保住新任务、续轮和迟到证据。再用旧版将切前归档恢复到独立空根。

```sh
'<CHANCERY_V025>' state backup --state-dir '<STATE_ROOT>' --backup-dir '<BACKUP_DIR>'
'<CHANCERY_V025>' state verify --backup '<POST_UPGRADE_ARCHIVE>'
'<CHANCERY_V024>' state restore --state-dir '<ROLLBACK_ROOT>' --backup '<PRE_UPGRADE_ARCHIVE>'
```

还原旧版 MCP 条目、hook 和 skill。检查各宿主原配置位置还有没有新版机枢院 hook，清理后统一指向旧入口和恢复根。没有配置备份时，用旧版 `config` 模板按原选项重建。重开宿主后核对 Kimi、DSH 权限、程序、根和 hook 审阅状态，并按原引用抽查切前记录。需要查切后数据时，用 v0.2.5 将切后归档恢复到另一个空根。

## 状态维护

维护前停掉共用根的服务和监听，在根外备份并预留新旧数据并存的空间。归档覆盖机枢院留存的数据。Provider home 和调用方原始日志需各自保管。

备份后用 `state verify` 校验。整理空间用 `state compact`，保留整理前备份。恢复已有状态根时会先备份目标，日常抽查可恢复到独立空目录。维护中断时用 `state recover` 继续处理。参数见 `chancery state <子命令> --help`。完成后从宿主回读所需原任务与结果。

## 用量报告

```sh
chancery usage report --state-dir '<STATE_ROOT>' --provider codex --task-id '<TASK_ID>'
```

对账先定范围。被调用 Codex 按绑定原生轮的累计快照差分记账，调用方 Codex rollout 可显式导入，单独核算。单按 Provider 筛选可能同时包含两类，只查一次委派时加任务筛选。重复的原生记录不会重复计数。

原轮终态、基线或最终计数缺证时，总量保留未知，可报告已核实的小计。迟到证据可能改变结算。Codex 被调用账目缺少匹配费率所需的计费维度，金额保留未知。

DSH 用量来自本地会话日志，现有对账验证覆盖了 v4 样本，其他格式应按该轮原始记录复核。采集压缩日志时，服务的 `PATH` 需要能找到 `zstd`。补齐解码器后可以补采原轮用量。导入、离线重算和费用计算见[用量报告参考](../resources/skills/agent-chancery/references/usage-reports.md)及 `chancery usage <子命令> --help`。

## 日常巡检、配额、并发池与阶段复盘

- **巡检。** 用 `chancery ps --state-dir '<STATE_ROOT>'` 查在途、待批和容量占用。返回忙时稍后复查。
- **配额。** 用 `info(section="quota")` 查已有观测，需要实时值时定向刷新一家。终端入口见 `chancery quota --help`。Codex 和 Kimi 读取各自原生用量窗口，Antigravity 按模型组显示额度。DSH 等缺原生额度接口时，可用 `chancery policy budget` 配置本地账本的滚动预算。用量报告回答已记录的花费与 token，配额回答原生窗口或本地预算还有多少。额度供分工参考。
- **并发与分工。** 可用 `chancery policy concurrency` 按 Provider 设执行池，用 `chancery policy posture` 标明偏好的分工。常规池满时，有首单突发名额且当前调用方未占用该池才可用该名额。以 `list_delegates` 的当前路由信息判断能否接单，修改策略前先预览。
- **阶段复盘。** 用 `chancery review` 回看拒绝、慢调用和待批。用户确认后，每份脱敏问题用 `report_issue` 或 `chancery issue add` 独立收件，重试沿用原键。维护时再核对同类条目，经确认后归并。

## 运行限制

- 正常关停会尽量保存已接收的原生记录。强退或繁忙时，末段记录可能缺失，补读也可能暂时受阻。保留服务的 stderr 后按原轮查询。外部命令可能在本地 app-server 退出后继续运行，需要核对相关进程、文件和其他副作用。
- Codex 观察进程仍存活时可能占用补读名额。补读一直等待时用 `result(section="resource")` 核对资源交还及观察进程。接收顺序只说明记录在连接上的到达顺序。正文归属仍要查原轮，部分命令输出需回原生线程核对。
- `artifact` 读取工作区内的普通 UTF-8 文件，使用相对路径，链接须留在工作区内。Kimi 的整文件上限为 8 MiB。分页能处理宿主回包预算，整文件超限时改用获准的工作区访问方式。

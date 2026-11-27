# 让 Agent 配置机枢院

在 Claude Code 或 Codex 中打开目标项目，告诉你的 Agent「读机枢院仓库，帮我配置这个项目」。Agent 从机枢院的源码检出运行配置命令。登录、项目写入授权和宿主信任由你确认。

## 安装并检查

准备 Python 3.11 或更高版本、`uv` 和要使用的原生 Agent。使用含 `.agents/skills/agent-chancery/` 的机枢院源码检出。目标项目可以是另一个已存在的目录。初装选一个当前用户拥有的私有状态目录，路径可以还不存在，也可以是空目录。已有健康的 v0.2.4 状态根时，先按[升级步骤](#升级健康的-v024-状态根)操作。

```sh
uv sync --locked --no-dev
.venv/bin/chancery setup --client codex --project '<PROJECT>' --state-dir '<STATE_ROOT>' --dry-run
```

Claude Code 用 `--client claude`。`--project` 默认是当前目录，`--state-dir` 默认是 `~/.agent-chancery`。离线从源码安装时，提前用同一锁文件预热 `uv` 缓存，再用 `uv sync --offline --locked --no-dev`。只有项目和依赖的 wheel 时，可以走[手动安装与配置](usage.md#安装与配置)。`setup` 需要源码检出中的 skill 文件。

`--dry-run` 检查状态根和程序，在 `planned_files` 列出计划修改的项目文件。它不写状态根或项目，不读 CC Switch，也不启动 Kimi Web。程序失效或更换安装路径后，可先预检，核对新发现的入口、已探测到的解释器和版本。

`setup` 默认以只读方式打开对应宿主的用户级设置，使用其中的 `hooks` 段识别旧项。报告只给出相关位置和原因。用户要求跳过读取时，预检和正式配置都加 `--skip-user-hook-scan`。项目级处理照常进行，`hook_installation.user_scan=skipped` 表示用户级未检查，可能与项目 hook 重复触发。

## 确认读卡并写入配置

**给负责配置的 Agent。** 预检省略 `--cc-switch`。正式配置前，如果用户还没就是否读取 CC Switch 卡片明确答复，先说明读取范围和跳过选项，再问用户。如果其他限制看似隐含了答案，说明你的推断，再请用户确认。无法询问或等不到答复时，停在预检。

经你同意，机枢院可在 macOS 上读取 CC Switch 的应用类型、卡片 ID、名称、分类和数据库里的当前卡标记。读取时核对五列的结构和取值，并确认卡片 ID 在同一家族内唯一、每个家族最多一张当前卡。SQLite 按页读取，会经过含凭据的数据页。机枢院限制 SQL 读取列，以带写保护的子进程读取，不取出凭据或复制数据库。读卡条件不满足时，状态记为未知，并记录原因。

卡片数据留在本机清单。机枢院也会在状态根保存读到且可展示的应用版本、构建版本和 `user_version`。调用方可用 `info(section="agents")` 查看读卡状态、原因、版本，以及分别记录的同意和读卡时间。跳过读卡也可以使用原生程序和认证探测。

请明确答复同意或跳过，再让 Agent 分别用 `yes` 或 `no` 代入命令。默认 `ask` 会在报告中列出确认事项，跳过读卡。正式命令会继续写入状态根和项目配置。等用户答复期间，留在 `--dry-run`。

```sh
.venv/bin/chancery setup --client codex --project '<PROJECT>' --state-dir '<STATE_ROOT>' --cc-switch '<YES_OR_NO>'
```

批准项目改动后再运行正式配置。宿主配置只写项目级，保留无关 MCP 条目和手写环境值。安装的入口固定原生程序路径，生成的 `PATH` 包含已发现的脚本解释器和 `zstd` 所在目录。已有手写 `PATH` 时沿用该值。Claude 已有可识别的同名条目且有差异时，先审阅报告。获准替换后用 `--replace`。遇到自定义启动器或无法识别的参数时，按[手动配置](usage.md#安装与配置)合并机枢院条目。

配置成功后，用 `files_changed` 查看改动的项目文件和恢复记录。失败时先看 `failures`。确认项目 MCP 条目的实际内容，并查看项目里的 `.agent-chancery-setup-backups/` 再重试。恢复记录可能已经写入，尚未列进报告。

只有需要按任务选择 Codex 沙箱和审批策略时，才请用户审核所需组合并对每个获准组合传一次 `--allow-permission '<SANDBOX>/<APPROVAL>'`。重跑时带上仍获准的组合，省略该选项则沿用 Codex 原生权限配置。报告同时列出 Kimi 和 DSH 的权限策略。[可用组合](usage.md#按任务选择-codex-权限)

配置会安装项目 skill 和适用的 hook。skill 在 Codex 项目放入 `.agents/skills/`，在 Claude 项目放入 `.claude/skills/`。Claude 检查 `.claude/settings.json` 和 `.claude/settings.local.json`。macOS 上的 Codex 检查 `.codex/config.toml` 和 `.codex/hooks.json`。可识别的同服务、同状态根项目 hook 会备份改动字段后迁移，无关项和可保留的 Codex 自定义时限继续保留。遇到同根用户级 hook 或需要人工核对的项目项时，配置暂停 hook 改动。请审阅 `hook_installation.pending` 列出的文件、位置和原因，处理后再重跑。机枢院源码检出中自带的 skill 可直接用于该检出的项目配置。

## 在宿主里确认

- **原生登录。** 配置报告明确提示未登录时，在对应原生入口登录，再请 Agent 刷新清单。认证未知时也可先在原生入口核对。首轮委派可以核实本次连接能否访问模型。
- **Claude Code。** 首次交互打开项目时，审阅工作区和项目设置并确认信任。重新加载后，在 **New MCP server** 审阅并批准机枢院启动命令。按策略出现 **Tool use** 时，核对并批准具体工具。然后让 Agent 从该连接调用 `info()`。
- **Codex CLI。** 在项目目录启动 Codex，在 **Trust and continue** 审阅并信任项目。加载项目配置后，让 Agent 调用 `info()`。启用提醒前，用 `/hooks` 审阅项目 hook，改动后重新审阅。
- **Codex App。** 运行 `codex app '<PROJECT>'`，或在 App 里打开项目。遇到 **信任此文件夹吗？** 时，审阅路径和权限，再点 **信任文件夹**。点 **取消** 会让本次打开中止，App 侧栏也不会登记该项目。信任后从项目的新会话调用 `info()`。需要提醒时再审阅项目 hook。App 何时提示审阅 hook 尚未核实，首轮可以用 `wait` 和 `result` 手动读回。

正式配置通过 stdio 自检服务来源和 `state_root_id`。重开宿主后，Agent 比对 `info()` 的根标识和 `info(section="source")` 的来源，查看这条连接的候选，再选一家做小任务，通过 `wait` 和 `result` 读完整原轮。零候选时用 `info(section="agents")` 查排除原因，再决定是否安装、登录或刷新。

日后切卡或登录后，先从终端刷新清单，再让已连接的 Agent 调用 `info()`。路径失效或换程序时先重跑 `setup --dry-run`，按需更新项目配置并重载宿主。

```sh
.venv/bin/chancery agents probe --state-dir '<STATE_ROOT>' --project '<PROJECT>' --client codex
.venv/bin/chancery agents list --state-dir '<STATE_ROOT>'
```

项目只有一份路由配置，或两种宿主指向同一组路由时，可以省略 `--client`。终端清单可显示程序路径和版本。认证时效、读卡撤回和备注管理见[本机 Agent 清单](usage.md#本机-agent-清单)。

## 升级健康的 v0.2.4 状态根

1. 升级前保存项目里的机枢院 MCP 条目、hook 和 skill，记下原先获准的全部选项和值，包括 Kimi 和 DSH 的权限策略。核对在途任务和待答，记下发送未知的原引用。停止共用状态根的进程。用 v0.2.4 的 `state backup` 保存切前归档，用 `state verify` 验包。
2. 用 v0.2.5 服务打开原根并补装，再更新项目的 MCP、hook 和 skill。重开宿主，核对来源、状态根和旧原轮。
3. 回滚时停用共用状态根的 v0.2.5 进程。用新版保存并验证切后完整归档，再用旧版把切前归档恢复到独立空根。
4. 恢复保存的项目配置和旧 skill，或用 v0.2.4 的 `config` 带上原先获准的全部选项重建配置并换回旧 skill。让 MCP 和 hook 都指向旧版入口和恢复出的根。重开宿主后，派任务前用旧 MCP 的 `info(section="installation")` 核对 Kimi 和 DSH 的权限策略。抽查旧答案、用量和 hook。要查切换后的记录，用新版把切后归档恢复到另一个空根。

[完整的升级和回滚命令](usage.md#切换与回滚)

升级后新 Kimi 任务的 home 取 `KIMI_CODE_HOME` 或默认 `~/.kimi-code`。旧任务的冷续聊和用量归集使用原任务保存的 home。

# 让 Agent 配置机枢院

准备 Python 3.11+、`uv` 和所需的原生 Agent。跨项目使用，或接入 Kimi Code、DeepSeek Harness（DSH）和 Antigravity CLI，走[受管安装](#受管安装与程序切换)和[用户级 setup](#用户级-setup)。单个 Codex 或 Claude Code 项目可直接做[项目级安装](#安装并检查)。你可以请 Agent 操作，由你批准写入、完成登录和确认宿主信任。

## 添加 Grok Build 执行者

Grok Build 只作执行者，保留现有调用方的 `--client`。确认原生 `grok --version` 能运行并已完成登录。机枢院只查找 `grok`，不会尝试同名冲突的 `agent`。可在 `serve`、`agents probe` 和 `control` 用 `--grok-binary` 指定程序。原生目录依次取 `--grok-home`、`GROK_HOME` 和 `~/.grok`。无需复制凭据，子进程不使用 `GROK_CONFIG_PATH`，以保留原生认证和网关配置。

以 `grok 2.0.21` 为接入基准，机枢院关闭 Claude 和 Cursor 的 Agent、Hook、MCP、规则与技能导入，同时关闭工作流、自动更新和记忆。默认禁止原生子代理与反向调用机枢院。确需开放时分别设置 `delegation_options.native_subagent="allow"` 和 `nested_delegation="allow"`，仍受父级授权和深度上限约束。

在原调用方刷新 `info(section="agents", provider="grok", refresh=true)` 后，用模型 ID 试派。默认 `workspace-write`，其余档位为 `read-only`、`full-access` 和 `ask`。`ask` 继承 `~/.claude/settings.json` 和 `~/.grok/config.toml` 的放行规则，已允许的工具不会再次询问。菜单外模型需策略放行、原生声明支持并回读确认。详见[权限与模型选择](usage.md#grok-build-执行者)及[用量说明](usage.md)中 `grok-4.6` 单次输入超过 200K 的加价限制。

## 受管安装与程序切换

受管安装把各版本的独立虚拟环境放在 `<INSTALL>/releases/<VERSION>/`。MCP 和 hook 用稳定入口 `<INSTALL>/bin/chancery`，在启动时读取 `current` 选定版本。已运行的服务重开后才会换版。用户级 skill 链接到 `current/share/skills/` 下的 `agent-chancery` 和 `chancery-review`，项目级只链接前者。

获准后，将 wheel 安装到尚未占用的最终版本目录。用实际值替换占位符。

```sh
(
  set -eu
  install_root='<INSTALL>'
  release_root="$install_root/releases/<VERSION>"
  mkdir -p "$install_root/releases"
  test ! -e "$release_root"
  test ! -L "$release_root"
  uv venv --python '>=3.11' "$release_root"
  uv pip install --python "$release_root/bin/python" '<WHEEL_PATH>'
  "$release_root/bin/python" -I -B -m chancery.cli seal-source
  mkdir -p "$install_root/bin" "$install_root/libexec"
  install -m 755 "$release_root/share/agent-chancery/bootstrap/chancery" "$install_root/bin/chancery"
  install -m 644 "$release_root/share/agent-chancery/bootstrap/release.py" "$install_root/libexec/release.py"
  "$release_root/bin/chancery" release use '<VERSION>' --install-dir "$install_root" --dry-run
)
```

预览获准后，以相同入口和参数去掉 `--dry-run`，建立 `current`。运行稳定入口的 `guide`，检查两个 skill 的 `SKILL.md`。从源码准备版本时，可在对应检出用 `UV_PROJECT_ENVIRONMENT="$release_root" uv sync --locked --no-dev --no-editable --reinstall-package agent-chancery` 安装，并在封存前确认新目录已装入当前源码。

CPython 上的 `seal-source` 根据已安装 wheel 的 `RECORD` 核对源码，生成校验清单和预编译字节码，再把清单摘要写入安装根的 `source-cache-pins/`。安装根及其受管发布目录由部署者持有，其他用户没有写权限。安装后保留该版目录，更新时另建版本。省略封存步骤，或源码、缓存和解释器不再匹配时，MCP 启动会现场编译受影响的模块。

后续版本也各自装入 `releases/`。需要升级切换工具时，用新包的 `bootstrap/release.py` 更新 `<INSTALL>/libexec/release.py`。同代际换版或回切先预览。

```sh
'<INSTALL>/bin/chancery' release use '<TARGET_VERSION>' --project '<PROJECT>' --dry-run
```

核对受影响的注册与状态根。各手工配置项目都用 `--project` 纳入，并查清其他用户目录或自定义启动器是否共用安装。预检显示 `unverified` 时补查。若旧版缺 DSH 的 YAML 依赖，用候选入口加 `--install-dir '<INSTALL>'` 按原范围重查。只有用户明确接受未核范围，才用该次预检的 `--approve-unverified '<SNAPSHOT_SHA256>'` 执行。范围有变则重做预检。

批准后按原范围去掉 `--dry-run`，用 `readlink '<INSTALL>/current'` 核对指针，再[重开宿主](#在宿主里确认)。`release use` 只切程序指针。状态根要求见[用户级 setup](#用户级-setup)。完整选项见 `chancery release --help`。

## 用户级 setup

省略 `--client` 会规划五类宿主。可重复传入 `--client` 选定范围，Antigravity CLI 用 `--client agy`。DSH 默认用 Web profile，其他 profile 用 `--dsh-profile` 指定。完整选项见 `chancery setup --help`。

运行时只打开 `mode-b/2`。已有 `mode-b/1` 根请先停掉共用该根的服务和监听，再运行 `chancery state upgrade --state-dir <root>`。schema 4 等更早格式无法升级，请保留旧根和原版程序，为新安装另选空目录。

```sh
'<INSTALL>/bin/chancery' setup --scope user --state-dir '<STATE_ROOT>' --project '<PROJECT>' --dry-run
```

核对各宿主的 MCP、skill 和 hook 差异及目标根和权限。审阅并备份覆盖用户级入口的项目条目，同服务的 hook 只在一处启用。对预检判定可备份且获准移出的旧 skill，逐条传 `--backup-legacy-skill '<PATH>'`，备份保存在 `<INSTALL>/setup-backups/`。

由 `skm` 等外部 skill 管理器统一维护 skill 时，在预览和正式命令中都加 `--skip-skills`：setup 仍配置 MCP、hook 和权限，但跳过 `agent-chancery` 与 `chancery-review` 的安装，回执中的 skill 状态为 `skipped`（原因 `skip_skills_requested`）。目标 skill 若是指向受管安装之外的既有符号链接，不加 `--skip-skills` 时 setup 会报告 `external_managed` 并保留该外部管理方式，不覆盖其目标；同一外部管理器可继续负责更新。

除 Antigravity 外，用户级 setup 把两个 skill 链接到 `<INSTALL>/current/share/skills/` 下的受管目录。Antigravity 改为写入自包含的**校验本地副本**到 `~/.gemini/config/skills/agent-chancery` 和 `~/.gemini/config/skills/chancery-review`，并在每个目录生成 `.chancery-manifest.json`（记录其中全部 Markdown 的 SHA-256）。副本目录内不得出现符号链接；重复运行内容一致时不做改动，本地改动或缺失清单会让该 skill 进入 `needs_review` 且 setup 不覆盖用户修改。旧版指向受管发布的 Antigravity 符号链接经预检确认后可备份并迁移为本地副本。

用 nvm 管理 Node 时，先确认 `~/.local/bin/codex` 和 `~/.local/bin/dsh` 中需要的命令可以运行。项目级和用户级 setup 发现 nvm 版本目录下的同名命令，或在 `PATH` 中找不到命令时，会优先登记可执行的稳定入口，保留符号链接路径。使用 `#!/usr/bin/env node` 的脚本还需要可用的解释器。提供 `~/.local/bin/node` 可避免把 nvm 版本目录写入服务的 `PATH`。

升级已有注册时，先用上述预览核对 `--codex-binary`、`--codex-queue-binary`、`--dsh-binary` 和 `env.PATH`。用户级 setup 只替换当前用户 nvm 版本目录下的标准命令，保留自定义命令和无法确认用途的搜索路径。若没有可用的稳定入口，先保留旧版本。获准应用后重新连接宿主，再检查原生程序能否启动。

获准配置后以相同选项去掉 `--dry-run`。setup 会备份、写入并回读。失败时查恢复记录和 `recovery_pending`。完成后重开宿主，核对连接和状态根。

## 为已有 schema 4 状态根启用 Antigravity 提醒

此标题保留给旧发布说明的链接。v0.4.0 不再提供旧版订阅升级命令，也不支持原地改造 schema 4 旧根。`mode-b/2` 已原生支持 Antigravity 提醒，按上方用户级 setup 配置即可；旧根中的历史任务继续由原版程序与原入口核对。

## 跨代状态库切换与恢复

新建空根不会带入旧任务、回执或权限。保留历史请按[状态维护](usage.md#状态维护)离线升级。

维护 `mode-b/2` 时，先停掉共用该根的服务和监听。用 `chancery state backup` 在根外创建归档，再用 `chancery state verify` 校验。需要恢复时，按[状态维护](usage.md#状态维护)操作，恢复后核对根标识、原轮答案和待处理请求。

## 安装并检查

项目级 setup 支持 Codex 和 Claude Code。初装使用当前用户的空私有状态根，路径可尚未建立。

```sh
uv sync --locked --no-dev
.venv/bin/chancery setup --client codex --project '<PROJECT>' --state-dir '<STATE_ROOT>' --dry-run
```

Claude Code 用 `--client claude`。wheel 用所在虚拟环境的入口，受管安装用稳定入口。预检不写配置或读卡。核对 MCP 改动和权限范围。若用户要求跳过用户级 hook 盘点，两次命令均加 `--skip-user-hook-scan`，并留意两层 hook 可能重复触发。

## 确认读卡并写入配置

**Agent 必须在正式配置前向用户说明读卡范围，并等待明确选择。** 预检省略 `--cc-switch`。macOS 上，SQLite 读卡会经过含凭据的数据库页。写保护的子进程只查询应用类型、卡片 ID、名称、分类和当前卡标记，不取出凭据或复制数据库。卡片信息留在本机。跳过读卡仍可探测原生程序和认证。

用户明确同意用 `--cc-switch yes`，明确跳过用 `--cc-switch no`。未答复就停在预检。批准项目写入后，以预检的入口和参数执行。

```sh
.venv/bin/chancery setup --client codex --project '<PROJECT>' --state-dir '<STATE_ROOT>' --cc-switch '<YES_OR_NO>'
```

先备份需要移开的项目 skill。Claude 的同名 MCP 条目可识别且有差异时，经批准用 `--replace`。自定义启动器按[手动配置](usage.md#安装与配置)合并。setup 备份并迁移可识别的同服务、同根项目 hook。若 `hook_installation.pending` 列出冲突，处理后再试。失败时核对 MCP 配置与项目的 `.agent-chancery-setup-backups/`。

## 在宿主里确认

1. 重开宿主，按提示审阅项目信任和 MCP 命令。启用提醒时检查 hook，Codex CLI 用 `/hooks`，App 用 **Settings > Hooks**。Antigravity 见[后台监听指引](../resources/skills/agent-chancery/references/operation-details.md)。若 Antigravity 每次执行 `chancery hook watch` 都弹出审批，可在原对话的 `/permissions` 允许列表加入 `unsandboxed(<install-dir>/bin/chancery hook watch)`（将 `<install-dir>` 替换为实际受管安装根），再按回执重挂原命令。
2. 用 `info()` 和 `info(section="source")` 核对版本、`state_root_id` 和实际加载的 `chancery.cli`，检查宿主发现的 skill 来源。需要核对权限时用 `info(section="policy")`。本地 skill 文件不可读时，用 `info(section="guide")` 读取只读委派流程；需要核对内部程序探测记录时用 `info(section="calls", include_probes=true)`。
3. 选一个不同家族的候选做小任务，用 `wait` 和 `result` 读完整原轮。零候选时用 `info(section="agents")` 查原因，按需登录或刷新。切卡与撤回授权见[本机 Agent 清单](usage.md#本机-agent-清单)。

# 让 Agent 配置机枢院

在 Claude Code 或 Codex 中打开目标项目，告诉你的 Agent「读机枢院仓库，帮我配置这个项目」。Agent 从当前机枢院安装运行配置命令。登录、项目写入授权和宿主信任由你确认。

## 受管安装与程序切换

受管安装的固定入口是 `<INSTALL>/bin/chancery`。每个版本放在 `<INSTALL>/releases/` 下自己的虚拟环境里。固定入口启动时从 `current` 选定一次程序，已运行的服务会继续使用启动时读到的版本。注册和适用的 hook 用固定入口和明确的状态根，受管安装的用户级 skill 分别指向 `current/share/skills/agent-chancery` 与 `current/share/skills/chancery-review`，项目级 skill 指向 `current/share/skills/agent-chancery`。

首次从 wheel 建立受管安装时，将三个占位符换成安装目录、版本名及 wheel 路径。每个版本在最终位置新建虚拟环境。

```sh
(
  set -eu
  install_root='<INSTALL>'
  version='<VERSION>'
  wheel='<WHEEL_PATH>'
  release_root="$install_root/releases/$version"

  mkdir -p "$install_root/releases"
  test ! -e "$release_root"
  test ! -L "$release_root"
  uv venv --python '>=3.11' "$release_root"
  uv pip install --python "$release_root/bin/python" "$wheel"
  mkdir -p "$install_root/bin" "$install_root/libexec"
  install -m 755 "$release_root/share/agent-chancery/bootstrap/chancery" "$install_root/bin/chancery"
  install -m 644 "$release_root/share/agent-chancery/bootstrap/release.py" "$install_root/libexec/release.py"

  "$release_root/bin/chancery" release use "$version" --install-dir "$install_root" --dry-run
  "$release_root/bin/chancery" release use "$version" --install-dir "$install_root"

  readlink "$install_root/current"
  "$install_root/bin/chancery" guide
  test -f "$install_root/current/share/skills/agent-chancery/SKILL.md"
  test -f "$install_root/current/share/skills/chancery-review/SKILL.md"
)
```

从源码准备版本时，在对应检出里用 `UV_PROJECT_ENVIRONMENT="$release_root" uv sync --locked --no-dev --no-editable` 安装到这个虚拟环境。安装后检查同一份 skill。编辑源码用的虚拟环境留在开发检出里。

以后把目标版本装入 `releases/` 下的对应目录。升级切换工具时，按上面的安装步骤用新包附带的 `share/agent-chancery/bootstrap/release.py` 更新 `<INSTALL>/libexec/release.py`。同代际的程序换版或回切可以直接运行下面的命令。先核对 `affected_registrations` 和各自的状态根。命令会读取登记位置和当前调用方的用户配置，可重复加 `--project '<PROJECT>'` 纳入手工配置的项目。`registrations` 中的 `launch="fixed"` 表示固定版本入口，`unverified` 的配置需要在宿主核对。也请纳入其他用户目录、工作环境或自定义启动器中使用同一安装的注册。

```sh
install_root='<INSTALL>'
"$install_root/bin/chancery" release use '<TARGET_VERSION>' --project '<PROJECT>' --dry-run
"$install_root/bin/chancery" release use '<TARGET_VERSION>' --project '<PROJECT>'
readlink "$install_root/current"
"$install_root/bin/chancery" guide
```

如果预检返回 `impact_status="unverified"`，`affected_registrations` 为 `null`，`unverified_registrations` 会列出缺证的位置和原因。已识别的受影响登记在 `identified_affected_registrations`。这时实际执行会停在程序切换前。

旧版解释器缺少 DSH 的 YAML 依赖时，用带该依赖的候选版本直达程序重跑预检，保留相同的 `--project` 范围。

```sh
candidate='<STAGED_CHANCERY_BIN>'
"$candidate" release use '<TARGET_VERSION>' --install-dir "$install_root" --project '<PROJECT>' --dry-run
```

如果用户明确批准接受清单上的未核范围，在相同入口和参数下去掉 `--dry-run`，加 `--approve-unverified '<SNAPSHOT_SHA256>'`。摘要取自批准的预检。范围变动后要重新预检，成功回执的 `unverified_approval.scope` 会保留本次接受的位置和原因。

切换命令只替换程序指针。跨代际回滚按[失败阶段与回滚](#失败阶段与回滚)处理。回执会说明恢复出的旧根是否可以重开服务，或是否需要保持封存并离线读取。

重开后从宿主调用 `info()` 和 `info(section="source")`，比对 `server_version`、`state_root_id` 及实际加载的 `chancery.cli`。检查宿主发现的 skill 来源和 hook 审阅状态。Codex CLI 可用 `/hooks`，App 可用 **Settings > Hooks**。

## 用户级 setup

在受管安装里可以为已安装的 Claude Code、Codex、Kimi Code、DeepSeek Harness 和 Antigravity CLI 配置用户级入口。省略 `--client` 会规划这五类宿主，也可以重复传 `--client` 选定范围。DSH 默认配置 Web profile，使用其他 profile 时传 `--dsh-profile`。

```sh
install_root='<INSTALL>'
state_root='<STATE_ROOT>'
project='<PROJECT>'
"$install_root/bin/chancery" setup --scope user --state-dir "$state_root" --project "$project" --dry-run
```

在 `clients` 中逐宿主检查注册、skill 和 hook 的差异。当前项目如有同名 skill 或 MCP 条目，报告会列出可能覆盖用户级入口的位置。同服务的项目 hook 和用户 hook 可能同时触发，按报告核对项目配置，保留需回退的片段。Codex 的首次默认档按当前策略证据选择，具体组合及权限边界从 `chancery policy show --state-dir "$state_root"` 读取。

首次采用旧注册时，先按下节把 `policy_import.candidate_toml` 纳入批准的切换策略。预览列出候选策略和旧路由收窄的交集，以及每条旧路由的原默认。已有导入路由的根添加新注册时，预览也会列出需要纳入批准策略的绑定。用相同的选项移除 `--dry-run` 时，setup 会备份改动片段、写入并回读。在切换窗口的目标根仍暂停时，`readback.status="configuration_passed"` 只确认保存的配置。开服后才能从保存的注册启动服务自检。报告中的 `native_readback` 单独给出重开宿主后的检查入口，CLI 自检和宿主会话的实际载入各有自己的证据。

用户级注册位于 Codex 的 `$CODEX_HOME/config.toml`、Claude Code 的用户级 MCP 配置、Kimi 的 `$KIMI_CODE_HOME/mcp.json` 和选定 DSH profile 的 `cordis.patch.yml`。用户级 skill 使用各宿主发现的目录。Kimi 终端和 DSH 按派发回执使用原生后台通道，无需为这类通道安装 Codex 或 Claude 的 hook。 [Codex 与 Claude 的 skill 目录](https://developers.openai.com/api/reference/cli) · [Claude Code 用户设置](https://code.claude.com/docs/en/settings) · [Kimi MCP](https://www.kimi.com/code/docs/kimi-code-cli/customization/mcp.html) · [DSH profile](https://deepseek-harness.github.io/deepseek-harness/en/guide/mcp-memory)

用 `--client agy` 单独规划 Antigravity CLI。MCP 写入 `~/.gemini/config/mcp_config.json` 的 `mcpServers.agent_chancery`，skill 链接放在 `~/.gemini/config/skills/agent-chancery` 与 `~/.gemini/config/skills/chancery-review`。Antigravity 从原对话启动后台 watch。重开宿主后按[随包 skill 的 Antigravity 后台监听指引](../resources/skills/agent-chancery/references/operation-details.md)核对回执。

预检会列出旧的同名 skill。对报告认定可备份且用户已批准的条目，每条传一次 `--backup-legacy-skill '<PATH>'`。setup 会识别与发行内容一致的 wheel 副本和官方源码副本，也会核对旧源码副本里的生成器。获准条目保存在 `<INSTALL>/setup-backups/`。写入和最终自检都在同一安装锁内完成。失败时按逆序恢复配置、链接和移出的 skill。若其他程序已经改过某个位置，保留该程序的改动，并在 `recovery_pending` 列出需要核对的路径。手工修改和由 Git 跟踪的条目在预检中单列。仓库的打包源现在位于 `resources/skills/agent-chancery/` 与 `resources/skills/chancery-review/`，宿主从安装或项目 setup 生成的位置发现 skill。

## 为已有 schema 4 状态根启用 Antigravity 提醒

使用候选程序先做只读预检。若显示旧订阅结构，在维护窗口退出所有使用该状态根的服务和监听，再确认预检返回 `old_writer_barrier=exclusive`。用固定的 v0.2.6 程序在状态根外创建并校验备份。在升级命令中传入这份归档，回执会记录归档 SHA-256 和截点。

如果 macOS 重启后卷设备号发生变化，固定的 v0.2.6 可能在 `state backup` 时报告 `Task lock identity mismatch`。此时把下面备份命令中的 `"$previous"` 换成 `"$candidate"`，用候选 v0.2.7 创建备份，然后继续用固定的 v0.2.6 执行 `state verify`。回退时仍用固定的 v0.2.6 恢复到独立的空状态根。

```sh
candidate='<STAGED_CHANCERY_BIN>'
previous='<CHANCERY_V026_BIN>'
state_root='<STATE_ROOT>'
backup_dir='<BACKUP_DIR>'
"$candidate" state upgrade-agy-subscriptions --state-dir "$state_root" --dry-run
"$previous" state backup --state-dir "$state_root" --backup-dir "$backup_dir"
backup='<BACKUP_PATH_FROM_BACKUP_RECEIPT>'
"$previous" state verify --backup "$backup"
"$candidate" state upgrade-agy-subscriptions --state-dir "$state_root" --pre-upgrade-backup "$backup"
```

升级回执给出三个通知表变更前后的行数和主键摘要。核对两组结果相同，并确认 `foreign_key_check=ok`，再用候选程序重开原宿主，按原引用核对已有任务和票据。

需要回退时，再次停止共用状态根的服务和监听。对照升级回执的 `pre_upgrade_backup.sha256`，校验原归档，再用旧程序把它恢复到一个独立的空状态根。旧根恢复的是备份截点，升级后产生的任务仍需从升级根核对。

```sh
shasum -a 256 "$backup"
"$previous" state verify --backup "$backup"
"$previous" state restore --state-dir '<EMPTY_ROLLBACK_ROOT>' --backup "$backup"
```

用固定的旧程序指向恢复根。打开旧宿主后，按切前保存的任务、轮次和票据核对原记录。确认后再切回旧注册。

## v0.2.5 到 v0.2.6 切换与恢复

这次升级跨越状态库代际。先换程序或打开新根都可能影响共享安装中的其他注册。把候选和固定旧程序都放在受管安装的独立版本目录内，旧版的 skill 也放入对应版本的 `share/skills/agent-chancery`。为备份选择当前用户拥有的私有目录，已有目录的权限应为 `0700`。切换前把本节和全部命令参数带到终端，候选程序直达路径在机枢院服务停掉时仍可用。

### 查清范围再切换

先按旧配置生成策略候选。多项目使用同一旧根时，按项目重复 setup 预览，下一次可用 `--policy-file` 带上上次保存的候选 TOML。DSH 有多个旧 profile 时逐个预览。将经批准的完整 TOML 保存为 `APPROVED_POLICY`。

```sh
candidate='<CANDIDATE_BIN>'
install_root='<INSTALL>'
project='<PROJECT>'
old_root='<OLD_ROOT>'
new_root='<NEW_ROOT>'
approved_policy='<APPROVED_POLICY>'
cut_backup_dir='<CUT_BACKUP_DIR>'
candidate_version='<CANDIDATE_VERSION>'

"$candidate" setup --scope user --install-dir "$install_root" --project "$project" \
  --state-dir "$new_root" --from-state-dir "$old_root" --dry-run
"$candidate" state migrate --state-dir "$old_root" --target-state-dir "$new_root" \
  --backup-dir "$cut_backup_dir" --policy-file "$approved_policy" --project "$project" \
  --install-dir "$install_root" --release "$candidate_version" --dry-run
```

迁移预检直接读取用户注册、受管安装曾登记的注册和 `--project` 指定的项目配置。每个共享旧根的项目都传一次 `--project`，并在切换、回滚时保留这个范围。核对 `registrations`、`affected_registrations` 和 `routes`。逐条检查旧、新权限集合和默认项。准备保留旧版本的固定项目应使用独立根，预检在 `registrations` 标出启动方式和根。若有其他根共用 `current`、使用了其他用户目录或自定义配置，先让总控查清影响，再批准整个窗口。

等 `records.needs_finalize` 里的操作收尾。迁移会保留 `records.send_unknown` 的原键和占位。按照批准范围退出旧宿主和 watcher，包括同根的总控连接，然后重新预检。

在 macOS 上，如果旧轮用标准的 Codex 私有 stdio 或 Kimi ACP 写出，且能核实写出属于同机较早的一次启动，预检会在 `records.other` 里列出 `finalization.reason=original_host_reboot`。源根须在本机内置卷上，原任务锁须与旧库记下的身份一致并可独占。写后回执须严格落在系统登录记账里已经结束的较早区间内。本次启动的记账时间须与 `kern.boottime` 相差至多 2 秒。若在同一次启动中把时钟往回拨，写出后再拨回原来的时间，这套检查识别不出这种人为操作。

批准前逐条核对 `finalization.original_program` 里的原启动程序路径、路由和当前识别结果。只有确认原轮写出时用的是标准本机启动方式，且状态根未在原轮仍运行时被整卷克隆到另一台机器，才使用预检返回的 `approval_sha256` 批准。历史程序已搬走、登录记账时序异常或卷无法核对时，旧轮会留在 `needs_finalize`。

迁移取得源根独占锁后会重新核对。只要开机时间与记账仍在两秒容差内，内核读值的波动就不影响批准。证据实质变化时需要重新预检。新根会按原轮记原生中断并释放名额，保留原回执和原键，业务结局为 `unknown`。

```sh
approval='<APPROVAL_SHA256>'
"$candidate" state migrate --state-dir "$old_root" --target-state-dir "$new_root" \
  --backup-dir "$cut_backup_dir" --policy-file "$approved_policy" --project "$project" \
  --install-dir "$install_root" --release "$candidate_version" --approve "$approval"

"$candidate" state cutover-status --state-dir "$old_root"
```

### 改指并确认开服

回执为 `paused` 且阶段是 `registrations` 时，程序指针已经切换，两根仍暂停。只处理回执中标记 `rebind` 的注册。对于获准的用户级注册，用下列 setup 命令改指，按批准范围补充 `--client` 或 `--dsh-profile`，保存每次回执的备份路径。下一步以 `configuration_passed` 核对配置。

```sh
"$candidate" setup --scope user --install-dir "$install_root" --project "$project" \
  --state-dir "$new_root" --from-state-dir "$old_root" --dry-run
"$candidate" setup --scope user --install-dir "$install_root" --project "$project" \
  --state-dir "$new_root" --from-state-dir "$old_root"
```

项目级注册先保存旧片段。将命令改到 `<INSTALL>/bin/chancery`，将 `--state-dir` 改到新根，再按回执追加项目自己的 `--route-id`。适用的 hook 也使用该入口和新根。检查并备份覆盖用户级 skill 的旧副本，再移除遮盖或将项目 skill 链接到同一安装的 `current/share/skills/agent-chancery`。按 setup 的 `project_conflicts` 核对两层 hook，保留一个生效位置。

由总控按批准的窗口执行 `state activate`。它会重新核对 `current`、目标代际、策略和实际保存的注册、hook、skill。启用提醒的注册须具备安装器生成的全部 hook。Codex 核对 `UserPromptSubmit`、`Stop` 和 `Interrupt`，Claude 核对 `UserPromptSubmit`、`PreToolUse`、`Stop` 和 `PostToolUse` 下的两条处理器。某条改指未完成或 hook 缺项时，从 `registration_readback` 找到位置，目标根继续暂停。全部通过后回执变为 `activated`，再重开宿主并核对实际加载的版本、根和 hook 信任。窗口内没有待改指的注册时，迁移命令可以直接返回 `activated`。

```sh
cut_id='<CUT_ID>'
"$candidate" state activate --state-dir "$new_root" --cut-id "$cut_id"
"$candidate" state cutover-status --state-dir "$new_root"
```

### 失败阶段与回滚

用固定候选程序查看仍能找到的切换回执。回执会留下阶段、可用备份、已获准的注册范围和已经读回的指针。

- 在开始切换前返回 `failed` 时，先解决报出的输入或活动问题，重新预检。
- 旧根已加围栏，切换尚未开始更换程序指针时，以旧根为回滚来源。回执已有切前归档时用它。切前归档尚未生成或已缺失时，省略 `--pre-cut-backup`，命令会在独占下从暂停的 schema 3 旧根制作和校验归档。即使先前批准迁移的收尾证据已变化，也可以为回滚取得独立批准，恢复原轮的空终态。
- 已进入 `pointer`、`registrations` 或已开服时，使用新根作为回滚来源，并提供原切换回执的切前归档。如果只差改指，按上节核对配置后由总控确认开服。需要回退时停止共用根的宿主和 watcher，再封存新根。指针处于待证时，保留两根的围栏并按同一切点回退。
- 恢复目标始终使用独立空根。若刚才用作目标的路径已有准备标记或文件，为这次恢复选新的空路径，保留原件供核对。

以下示例从新根回滚。从已加围栏的旧根回滚时，把 `--state-dir` 改为 `"$old_root"`，由命令读取旧根记录的归档位置，预检和执行都可省略 `--pre-cut-backup`。两个阶段都先走预检，核对归档和磁盘空间。

```sh
old_archive='<OLD_ARCHIVE>'
restored_root='<RESTORED_OLD_ROOT>'
rollback_backup_dir='<ROLLBACK_BACKUP_DIR>'
old_version='<OLD_VERSION>'

"$candidate" state rollback --state-dir "$new_root" --target-state-dir "$restored_root" \
  --pre-cut-backup "$old_archive" --backup-dir "$rollback_backup_dir" --project "$project" \
  --install-dir "$install_root" --release "$old_version" --dry-run

rollback_approval='<ROLLBACK_APPROVAL_SHA256>'
"$candidate" state rollback --state-dir "$new_root" --target-state-dir "$restored_root" \
  --pre-cut-backup "$old_archive" --backup-dir "$rollback_backup_dir" --project "$project" \
  --install-dir "$install_root" --release "$old_version" --approve "$rollback_approval"
```

核对回执的 `changes`、`mode` 和封存备份。切后推进过的旧 Codex 会话无法靠 v0.2.5 的本地关闭标记阻止续写。这类回执给出 `mode="read_only"`。保持两根封存，停用受影响的 MCP、hook 和 watcher。按回执的 `readback.state_dir` 以及切前保存的原任务、轮 ID，使用固定候选程序读答案和用量。

```sh
task_id='<TASK_ID>'
turn_id='<PRE_CUT_TURN_ID>'

"$candidate" state read --state-dir "$restored_root" \
  --task-id "$task_id" --turn-id "$turn_id" --section answer
"$candidate" state read --state-dir "$restored_root" \
  --task-id "$task_id" --turn-id "$turn_id" --section usage
```

读取答案时，若 `eof` 为 `false`，在同一命令中加 `--offset` 和 `--snapshot-sha256`，分别使用上一页的 `next_offset` 和 `snapshot_sha256`，读到 `eof` 为 `true`。

`mode="closed"` 且阶段是 `registrations` 时，按回执重绑仍需改指的注册。已迁移的用户级配置使用当初 setup 保存的切前备份。仍指向旧根、尚未换过参数的注册，用 `--from-state-dir "$old_root"` 并省略 `--legacy-backup`。项目级注册使用保存的旧参数，并把 MCP 和适用的 hook 指向同一恢复根及稳定入口。

```sh
setup_backup='<SETUP_BACKUP_FROM_CUTOVER>'
"$candidate" setup --scope user --install-dir "$install_root" --project "$project" \
  --state-dir "$restored_root" --from-state-dir "$new_root" --legacy-backup "$setup_backup" --dry-run
"$candidate" setup --scope user --install-dir "$install_root" --project "$project" \
  --state-dir "$restored_root" --from-state-dir "$new_root" --legacy-backup "$setup_backup"
"$candidate" state activate --state-dir "$restored_root" --cut-id "$cut_id"
```

总控收到 `restored` 且恢复根可写的回执后，按备份恢复获准的偏好和项目片段，再重开宿主。在项目打开 `claude`、`codex` 或 `kimi`。Codex App 可用 `codex app "$project"`，DSH 可用 `dsh --profile '<PROFILE>'`。重开后回读身份、原轮和用量，并核对受保护的旧任务。若宿主加载失败，保持受影响宿主关闭，用回执定位注册和源根，再在获准的恢复窗口处理。

需要查切后记录时，把回执中 `backup.path` 指定的切后归档恢复到第三个独立空根。原新根保持封存。对新恢复的隔离副本使用固定候选程序，按原任务和轮 ID 读回结果。

```sh
post_cut_archive='<POST_CUT_ARCHIVE>'
post_cut_read_root='<POST_CUT_READ_ROOT>'
"$candidate" state restore --state-dir "$post_cut_read_root" --backup "$post_cut_archive"
```

## 安装并检查

准备 Python 3.11 或更高版本、`uv` 和要使用的原生 Agent。项目 setup 可以从源码检出或 wheel 安装运行。目标项目可以是另一个已存在的目录。初装选一个当前用户拥有的私有状态目录，路径可以还不存在，也可以是空目录。已有健康的 v0.2.4 状态根时，先按[升级步骤](#升级健康的-v024-状态根)操作。

```sh
uv sync --locked --no-dev
.venv/bin/chancery setup --client codex --project '<PROJECT>' --state-dir '<STATE_ROOT>' --dry-run
```

Claude Code 用 `--client claude`。`--project` 默认是当前目录，`--state-dir` 默认是 `~/.agent-chancery`。离线从源码安装时，提前用同一锁文件预热 `uv` 缓存，再用 `uv sync --offline --locked --no-dev`。从 wheel 固定安装时，用该虚拟环境中的 `chancery`。受管安装改用 `<INSTALL>/bin/chancery`，该项目随安装的 `current` 换版。已有同名项目 skill 时先检查和备份，再移开旧副本或旧链接。

`--dry-run` 检查状态根和程序。在 `planned_files` 看计划文件，在 `mcp_registration` 看机枢院注册字段的变化，遇到自定义启动器时看 `needs_review`。从 `permission_preflight` 核对所选根、策略 revision、路由的默认档和允许范围。各档分别列文件写入、联网、审批回调和按次提权的证据。缺证的维度显示 `unknown`。它不写状态根或项目，不读 CC Switch，也不启动 Kimi Web。程序失效或更换安装路径后，可先预检，核对新发现的入口、已探测到的解释器和版本。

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

用 `chancery policy show --state-dir '<STATE_ROOT>'` 查看根的权限策略，在宿主用 `info(section="policy")` 核对当前连接。需要新增批准项时修改根的策略。项目级 `--allow-permission '<SANDBOX>/<APPROVAL>'` 保留给旧注册兼容，在 schema 4 根只限制这条注册。[可用组合](usage.md#按任务选择-codex-权限)

配置会安装项目 skill 和适用的 hook。skill 在 Codex 项目放入 `.agents/skills/`，在 Claude 项目放入 `.claude/skills/`。Claude 检查 `.claude/settings.json` 和 `.claude/settings.local.json`。macOS 上的 Codex 检查 `.codex/config.toml` 和 `.codex/hooks.json`。可识别的同服务、同状态根项目 hook 会备份改动字段后迁移，无关项和可保留的 Codex 自定义时限继续保留。遇到同根用户级 hook 或需要人工核对的项目项时，配置暂停 hook 改动。请审阅 `hook_installation.pending` 列出的文件、位置和原因，处理后再重跑。从源码配置时，setup 从 `resources/skills/agent-chancery/` 安装 skill。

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

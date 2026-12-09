# 让 Agent 配置机枢院

准备 Python 3.11+、`uv` 和所需的原生 Agent。跨项目使用，或接入 Kimi Code、DeepSeek Harness（DSH）和 Antigravity CLI，走[受管安装](#受管安装与程序切换)和[用户级 setup](#用户级-setup)。单个 Codex 或 Claude Code 项目可直接做[项目级安装](#安装并检查)。你可以请 Agent 操作，由你批准写入、完成登录和确认宿主信任。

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

预览获准后，以相同入口和参数去掉 `--dry-run`，建立 `current`。运行稳定入口的 `guide`，检查两个 skill 的 `SKILL.md`。从源码准备版本时，可在对应检出用 `UV_PROJECT_ENVIRONMENT="$release_root" uv sync --locked --no-dev --no-editable` 安装。

CPython 上的 `seal-source` 根据已安装 wheel 的 `RECORD` 核对源码，生成校验清单和预编译字节码，再把清单摘要写入安装根的 `source-cache-pins/`。安装根及其受管发布目录由部署者持有，其他用户没有写权限。安装后保留该版目录，更新时另建版本。省略封存步骤，或源码、缓存和解释器不再匹配时，MCP 启动会现场编译受影响的模块。

后续版本也各自装入 `releases/`。需要升级切换工具时，用新包的 `bootstrap/release.py` 更新 `<INSTALL>/libexec/release.py`。同代际换版或回切先预览。

```sh
'<INSTALL>/bin/chancery' release use '<TARGET_VERSION>' --project '<PROJECT>' --dry-run
```

核对受影响的注册与状态根。各手工配置项目都用 `--project` 纳入，并查清其他用户目录或自定义启动器是否共用安装。预检显示 `unverified` 时补查。若旧版缺 DSH 的 YAML 依赖，用候选入口加 `--install-dir '<INSTALL>'` 按原范围重查。只有用户明确接受未核范围，才用该次预检的 `--approve-unverified '<SNAPSHOT_SHA256>'` 执行。范围有变则重做预检。

批准后按原范围去掉 `--dry-run`，用 `readlink '<INSTALL>/current'` 核对指针，再[重开宿主](#在宿主里确认)。`release use` 只切程序指针。跨代升级见[切换与恢复](#v025-到-v026-切换与恢复)。完整选项见 `chancery release --help`。

## 用户级 setup

省略 `--client` 会规划五类宿主。可重复传入 `--client` 选定范围，Antigravity CLI 用 `--client agy`。DSH 默认用 Web profile，其他 profile 用 `--dsh-profile` 指定。完整选项见 `chancery setup --help`。

```sh
'<INSTALL>/bin/chancery' setup --scope user --state-dir '<STATE_ROOT>' --project '<PROJECT>' --dry-run
```

核对各宿主的 MCP、skill 和 hook 差异及目标根和权限。审阅并备份覆盖用户级入口的项目条目，同服务的 hook 只在一处启用。对预检判定可备份且获准移出的旧 skill，逐条传 `--backup-legacy-skill '<PATH>'`，备份保存在 `<INSTALL>/setup-backups/`。

采用旧注册时，先[核准导入策略](#查清范围再切换)。获准配置后以相同选项去掉 `--dry-run`。setup 会备份、写入并回读。失败时查恢复记录和 `recovery_pending`。暂停期间的 `configuration_passed` 只确认保存的配置，激活后再查宿主连接。

## 为已有 schema 4 状态根启用 Antigravity 提醒

若候选程序预检显示旧订阅结构，退出同根服务和监听，重跑预检确认 `old_writer_barrier=exclusive`，再用固定的 v0.2.6 在根外备份并验包。

```sh
candidate='<STAGED_CHANCERY_BIN>'
previous='<CHANCERY_V026_BIN>'
state_root='<STATE_ROOT>'
"$candidate" state upgrade-agy-subscriptions --state-dir "$state_root" --dry-run
"$previous" state backup --state-dir "$state_root" --backup-dir '<BACKUP_DIR>'
backup='<BACKUP_PATH_FROM_RECEIPT>'
"$previous" state verify --backup "$backup"
```

若 macOS 重启后旧版备份报 `Task lock identity mismatch`，用候选 v0.2.7 备份，仍用 v0.2.6 验包和恢复。批准后执行升级。

```sh
"$candidate" state upgrade-agy-subscriptions --state-dir "$state_root" --pre-upgrade-backup "$backup"
```

保存归档 SHA-256 和截点。核对通知表行数和主键摘要升级前后相同，且 `foreign_key_check=ok`。重开宿主，按原引用核对任务和票据。

回退先停同根服务和监听。按 `pre_upgrade_backup.sha256` 核对归档，并恢复到独立空根。升级后的任务留在升级根。

```sh
shasum -a 256 "$backup"
"$previous" state verify --backup "$backup"
"$previous" state restore --state-dir '<EMPTY_ROLLBACK_ROOT>' --backup "$backup"
```

用旧程序核对恢复根中的原任务和票据，再切回获准的旧注册。

## v0.2.5 到 v0.2.6 切换与恢复

这次切换会迁移状态库。保留独立安装的候选和旧版程序、旧版 skill 与切前配置。备份使用当前用户私有目录，已有目录权限应为 `0700`。停服务前备妥候选程序的直达路径。

### 查清范围再切换

先用 setup 预览旧注册。逐项目或 DSH profile 核对原默认和允许范围，可用 `--policy-file` 接续保存的候选策略。保存获准的 `policy_import.candidate_toml` 供迁移使用。

```sh
candidate='<CANDIDATE_BIN>'
install_root='<INSTALL>'
project='<PROJECT>'
old_root='<OLD_ROOT>'
new_root='<NEW_ROOT>'
"$candidate" setup --scope user --install-dir "$install_root" --project "$project" \
  --state-dir "$new_root" --from-state-dir "$old_root" --dry-run
"$candidate" state migrate --state-dir "$old_root" --target-state-dir "$new_root" \
  --backup-dir '<CUT_BACKUP_DIR>' --policy-file '<APPROVED_POLICY>' --project "$project" \
  --install-dir "$install_root" --release '<CANDIDATE_VERSION>' --dry-run
```

迁移和回滚用 `--project` 纳入所有共用旧根的项目。核对注册、路由和共用 `current` 的其他根。固定旧版的项目用独立根。等待在途操作收尾，发送未知沿原键查证。若预检以 `original_host_reboot` 提议收尾，须核实原轮在同机上一次或更早的启动期间由标准本机程序写出，且运行期间没有整卷克隆。业务结局仍为 `unknown`。

在获准窗口停止相关宿主、MCP 和监听，包括同根总控。重跑预检，范围获准后以本次 `--approve '<APPROVAL_SHA256>'` 替换 `--dry-run`。用候选程序运行 `state cutover-status --state-dir "$old_root"` 回读阶段。

### 改指并确认开服

回执为 `paused` 且阶段是 `registrations` 时，只改指标为 `rebind` 的注册。按获准的宿主或 DSH profile 预览，去掉 `--dry-run` 执行。保存 setup 备份路径，确认 `configuration_passed`。

```sh
"$candidate" setup --scope user --install-dir "$install_root" --project "$project" \
  --state-dir "$new_root" --from-state-dir "$old_root" --dry-run
```

项目级注册先备份，再将 MCP 和 hook 改到稳定入口及新根，并给 MCP 加回执指定的 `--route-id`。处理遮盖用户级 skill 的副本。启用提醒时须保留安装器生成的整组 hook。

由总控在获准窗口激活。若 `registration_readback` 报缺项，按报告补齐后再激活。收到 `activated` 后重开宿主。无需改指时，迁移可能直接返回 `activated`。

```sh
"$candidate" state activate --state-dir "$new_root" --cut-id '<CUT_ID>'
"$candidate" state cutover-status --state-dir "$new_root"
```

### 失败阶段与回滚

用固定候选程序回读切换回执，按阶段选择来源。

| 回执或进度 | 下一步 |
| --- | --- |
| 切换开始前返回 `failed` | 处理报出的输入或活动问题，然后重新预检。 |
| 旧根已加围栏，尚未进入 `pointer` | 从旧根回滚。可省略 `--pre-cut-backup`，命令会采用旧根记录的归档，缺失时从暂停的旧根生成并校验。 |
| 已进入 `pointer`、`registrations`，或已经开服 | 仅差改指时可完成注册再激活。回退须停同根宿主和监听，从新根使用切前归档回滚。指针待核实时保持两根围栏，沿原截点回退。 |

恢复到独立空根。从旧根回滚时将示例的来源换成 `"$old_root"`，按表处理归档。核对预检的归档、空间和范围，经独立批准后以本次 `--approve '<ROLLBACK_APPROVAL_SHA256>'` 替换 `--dry-run`。

```sh
restored_root='<RESTORED_OLD_ROOT>'
"$candidate" state rollback --state-dir "$new_root" --target-state-dir "$restored_root" \
  --pre-cut-backup '<PRE_CUT_ARCHIVE>' --backup-dir '<ROLLBACK_BACKUP_DIR>' \
  --project "$project" --install-dir "$install_root" --release '<OLD_VERSION>' --dry-run
```

- `mode="read_only"` 时保持两根封存，停用相关 MCP、hook 和监听。用候选程序对 `readback.state_dir` 执行 `state read`，按原任务和轮 ID 查 `answer` 或 `usage`。将上一页的 `next_offset` 和 `snapshot_sha256` 传给 `--offset` 和 `--snapshot-sha256`，续读答案至 `eof=true`。
- `mode="closed"` 且处于 `registrations` 时，按回执改指到恢复根。已迁移的用户级注册以新根为来源，并加 `--legacy-backup '<CUTOVER_SETUP_BACKUP>'`。仍指向旧根的注册以旧根为来源，省略该参数。项目注册用保存的旧参数，MCP 和 hook 共用稳定入口和恢复根。预览并获准写入后，用回执的 `cut_id` 激活恢复根。

等回执确认 `restored` 且恢复根可写，再重开宿主核对旧任务、原轮和用量。需要查切后记录时，用候选程序把 `backup.path` 指向的归档恢复到第三个独立空根，按原引用读取。

## 安装并检查

项目级 setup 支持 Codex 和 Claude Code。初装使用当前用户的空私有状态根，路径可尚未建立。健康的 v0.2.4 根先[升级](#升级健康的-v024-状态根)。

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

1. 重开宿主，按提示审阅项目信任和 MCP 命令。启用提醒时检查 hook，Codex CLI 用 `/hooks`，App 用 **Settings > Hooks**。Antigravity 见[后台监听指引](../resources/skills/agent-chancery/references/operation-details.md)。
2. 用 `info()` 和 `info(section="source")` 核对版本、`state_root_id` 和实际加载的 `chancery.cli`，检查宿主发现的 skill 来源。需要核对权限时用 `info(section="policy")`。
3. 选一个不同家族的候选做小任务，用 `wait` 和 `result` 读完整原轮。零候选时用 `info(section="agents")` 查原因，按需登录或刷新。切卡与撤回授权见[本机 Agent 清单](usage.md#本机-agent-清单)。

## 升级健康的 v0.2.4 状态根

按[切换与回滚](usage.md#切换与回滚)从健康的 v0.2.4 根升级。先用旧版 `state backup` 和 `state verify` 保存并校验切前归档。回滚时按同一节保全切后记录，再把旧归档恢复到独立空根。

# 安装与升级

## 安装与配置

1. 用 `chancery setup --scope user --state-dir <STATE_ROOT> --dry-run` 预览注册、Skill 和状态根变更。用 `--client <CLIENT>` 只预览指定宿主。
2. 核对预览中的冲突和备份项。按用户授权执行 `chancery setup --scope user --state-dir <STATE_ROOT>`，会一并安装 `agent-chancery` 和 `chancery-review`。检查回执中的 `readback`。Antigravity 的专项预检和迁移见下节。
3. 用 `chancery policy posture <PROVIDER> <TIER> --state-dir <STATE_ROOT>` 预览产能姿态变更。`<TIER>` 可选 `workhorse`、`balanced`、`conserve` 或 `clear`。经用户授权后加 `--apply` 生效。
4. 需要按 Provider 隔离并发槽位或为无原生额度入口的 Provider 配置滚动预算时，分别用 `chancery policy concurrency --state-dir <STATE_ROOT> ...` 和 `chancery policy budget <PROVIDER> --state-dir <STATE_ROOT> ...` 预览，经授权后加 `--apply` 生效。终端可用 `chancery quota --provider <PROVIDER> --state-dir <STATE_ROOT>` 核查实时额度与预算状态。

## 项目配置

用 `chancery setup --scope project` 配置项目前，先说明 CC Switch 读卡范围、SQLite 按页读取会经过含凭据的数据页，以及跳过读卡的选项。用户明确同意后用 `--cc-switch yes`，明确选跳过后用 `--cc-switch no`。等答复期间停留在预览。用户要求跳过用户 hook 扫描时，预检和正式运行都加 `--skip-user-hook-scan`。

## Antigravity 安装和状态迁移

<!-- begin: agy_setup -->用 `chancery setup --scope user --client agy --dry-run` 预览 Antigravity CLI 的 MCP 和 Skill。经用户批准后，对预检标为可备份的每个旧 skill 路径分别传 `--backup-legacy-skill <PATH>`。已有 schema 4 根用 `chancery state upgrade-agy-subscriptions --state-dir <STATE_ROOT> --dry-run` 预检。需要升级时，先退出共用该根的服务和监听。用 `chancery state backup` 创建归档，再用 `chancery state verify` 校验。执行正式升级时用 `--pre-upgrade-backup` 关联归档。回退时用旧版 `chancery state restore` 恢复到独立状态根。<!-- end: agy_setup -->

## Antigravity 历史权限探针

<!-- begin: agy_permissions -->agy 1.5.23 权限探针中，native/default 的区内外试写均触发审批，auto-approve/accept-edits 的区外试写触发审批，skip/--dangerously-skip-permissions 的两项试写均无审批回调。当前范围见 info(section="policy", provider="agy")。<!-- end: agy_permissions -->

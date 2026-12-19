# 安装与升级

## 安装与配置

1. 用 `chancery setup --scope user --state-dir <STATE_ROOT> --dry-run` 预览注册、Skill 和状态根变更。用 `--client <CLIENT>` 只预览指定宿主。使用现有 `mode-b/2` 状态根或独立空目录。
2. 核对预览中的冲突和备份项。按用户授权执行 `chancery setup --scope user --state-dir <STATE_ROOT>`，会一并安装 `agent-chancery` 和 `chancery-review`。检查回执中的 `readback`。Antigravity 的专项预检和迁移见下节。
3. 用 `chancery policy posture <PROVIDER> <TIER> --state-dir <STATE_ROOT>` 预览产能姿态变更。`<TIER>` 可选 `workhorse`、`balanced`、`conserve` 或 `clear`。经用户授权后加 `--apply` 生效。
4. 需要按 Provider 隔离并发槽位或为无原生额度入口的 Provider 配置滚动预算时，分别用 `chancery policy concurrency --state-dir <STATE_ROOT> ...` 和 `chancery policy budget <PROVIDER> --state-dir <STATE_ROOT> ...` 预览，经授权后加 `--apply` 生效。终端可用 `chancery quota --provider <PROVIDER> --state-dir <STATE_ROOT>` 核查实时额度与预算状态。

## 项目配置

用 `chancery setup --scope project` 配置项目前，先说明 CC Switch 读卡范围、SQLite 按页读取会经过含凭据的数据页，以及跳过读卡的选项。用户明确同意后用 `--cc-switch yes`，明确选跳过后用 `--cc-switch no`。等答复期间停留在预览。用户要求跳过用户 hook 扫描时，预检和正式运行都加 `--skip-user-hook-scan`。

## v0.4.0 配置补充

- **外部 skill 管理器共存。** 由 `skm` 等工具统一维护 skill 时，用户级与项目级 setup 都加 `--skip-skills`；回执中 skill 状态为 `skipped`（原因 `skip_skills_requested`），setup 只写 MCP、hook 和权限。既有指向受管安装之外的 skill 符号链接会被识别为 `external_managed` 并保留，不覆盖其目标。
- **Antigravity 本地副本。** 用户级 setup 对 `agy` 不建符号链接，而是在 `~/.gemini/config/skills/agent-chancery` 与 `~/.gemini/config/skills/chancery-review` 写入校验本地副本，并为每个目录生成 `.chancery-manifest.json`（各 Markdown 的 SHA-256）。目录内不得有符号链接；重复运行内容一致不改动，本地改动或缺失清单使该 skill 进入 `needs_review`，setup 不覆盖用户修改。旧版受管符号链接经预检可备份后迁移为本地副本。
- **Antigravity 后台监听审批。** 若 `chancery hook watch` 每次触发审批，在 Antigravity 的 `/permissions` 允许列表加入 `unsandboxed(<install-dir>/bin/chancery hook watch)`（替换为实际受管安装根）；未获批准时遵循宿主审批，不绕过权限系统。
- **只读指南与探测审计。** 本地 skill 文件不可读时用 `info(section="guide")` 获取只读委派流程（无需调用方身份）；核对内部程序探测用 `info(section="calls", include_probes=true)`。
- **能力与模型配置。** 新策略使用 `policy.toml` 的 `[capabilities]` 节（`tiers`、`hard_bans`、`caveats`），不要继续沿用 `delegation.roles` 示例；`posture` 与 `[delegation.posture]` 是能力画像和完整预算可见性到位前的过渡偏好。模型与策略统一使用统一模型名（如 `deepseek-flash`、`deepseek-v4-pro`、`k3.1-pro`、`k3.1-pro-highspeed`、`gpt-6.3-astra`），原始 DSH／Kimi 协议名仅作兼容输入。
- **无需升级代码的模型与价格更新。** 在已初始化的 `mode-b/2` 根内可放置权限 `0600` 的 `<STATE_ROOT>/model-catalog.toml`（`schema = "agent-chancery-model-catalog/v1"`）与 `<STATE_ROOT>/pricing-override.json`（`schema = "agent-chancery-price-table/v1"`）；任何缺陷会拒绝整个文件，不部分生效，也不把空目录初始化为状态根。修改前备份状态根并确认无旧写者。
- **关闭清理。** 验收后确认无需续聊时及时 `close(task_id=...)` 或 `chancery close --state-dir <STATE_ROOT> <TASK_ID> --local-only --json`；用户自有、外部纳管或已接管会话只解除委托，不归档或删除原生会话。停止执行仍用 `cancel` 并核对原生终态。

## Antigravity 安装和状态维护

<!-- begin: agy_setup -->用 `chancery setup --scope user --client agy --dry-run` 预览 Antigravity CLI 的 MCP 和 Skill。经用户批准后，对预检标为可备份的每个旧 skill 路径分别传 `--backup-legacy-skill <PATH>`。运行时只支持 mode-b/2。mode-b/1 请先停服，再运行 chancery state upgrade --state-dir <root>。更早的格式请另选空目录。维护现役状态根前先退出共用该根的服务和监听，用 `chancery state backup` 创建归档，用 `chancery state verify` 校验。需要恢复时，用 `chancery state restore` 恢复到独立空目录。<!-- end: agy_setup -->

## Antigravity 当前权限

<!-- begin: agy_permissions -->用 info(section="policy", provider="agy") 核对当前连接的 Antigravity 默认权限与允许的模式。<!-- end: agy_permissions -->

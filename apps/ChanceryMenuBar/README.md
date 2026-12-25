# 机枢院原生 macOS 菜单栏应用 v0.4.0（`ChanceryMenuBar.app`）

基于原生 AppKit 壳（`NSStatusItem` + 懒创建且关闭即销毁的 `NSPopover` / `NSWindow`）与 SwiftUI 视图（macOS 14+）实现的机枢院用户管理面（见 [ADR-0006](../../docs/adr/0006-native-menubar-ui-and-agent-only-cli.md) 与 [控制面契约](../../docs/design/control-plane-and-capability-gate-contract.md)）。

## 核心特性

- **原生 macOS 视觉与交互**：借鉴 OrbStack、Little Snitch 6、CodexBar、Linear、Conductor 与 iStat Menus 7 的设计实践，采用分组画布与浮起卡片表面、圆角等宽 KPI 数字、统一**需关注收件箱**、全局 **`⌘K` 命令面板**、右侧原生 **`.inspector` 详情检查器（`⌘I`）**、可视化并发槽位矩阵、带生命周期衰减条的临时规则卡片，以及明暗双模高对比度配色。
- **双击图标即用 + 极简菜单栏微面板**：打包为原生 `.app`（含 Liquid Glass / Squircle 定制图标、`LSUIElement` 菜单栏常驻、单实例防重复启动、登录自启与完整快捷键 `⌘K` / `⌘I` / `⌘R` / `⇧⌘R` / `⌘N` / `⌘,` / `⌘1~5`）。菜单栏弹出 376pt 紧凑微仪表盘，重度管理在独立控制中心窗口内完成。
- **状态与路由**　应用通过受管 CLI 读取和修改状态，不直接访问 SQLite。启动时只读检查用户级注册及常用配置文件，包括 Codex 的 `~/.codex/config.toml`。只有启用的 `serve` 配置明确指向当前状态根时，才采用其路由、程序路径和权限参数。注册中的 PATH 只补充绝对路径，排在现有 PATH 和标准路径之后。手动指定不同路由时只传入路由 ID。
- **五大导航视图**：
  1. **总览**：统一需关注收件箱、全局 KPI 摘要带、Codex、AGY、Kimi、DSH 和 Grok Build 五个执行者的并发槽位与额度或预算、生效规则与当前在途任务/待关注委托动态。
  2. **临时规则**：带左侧语义色条与衰减进度条的实时秒级倒计时、支持按宿主/模型或跨宿主 `--model-origin` 禁用并附带备注、高频快捷模板、预检发布和历史规则回填。可同时限定宿主和模型厂商。
  3. **额度与预算**：自适应双列多模型池双窗口额度卡片（同时呈现 5h 与 7d 窗口、速率比、距重置倒计时与提前耗尽预警）、低额度暂停提醒横幅、支持定向刷新 Codex、AGY 和 Kimi 的原生额度。按量付费执行器支持**原生人民币 ¥ / 美元 $ 预算上限**与从 `¥0` 到配置上限的直观进度条（拆分已实结、缺日志估算、在途预留与未决敞口，并按渠道明细分解），附带 **API 渠道管理面板**（只读显示 CC Switch 绑定状态、一键绑定当前卡片、预览并认领未归属隔离桶、在线调整中转倍率而不改写历史账单），同时保留**订阅资产与产能参考**和**额度经济学与 7 天节奏**卡片。五个执行者都可设置调用次数、Token 与人民币/美元预算上限。
  4. **任务与委托**：并发槽位矩阵、始终置顶的当前在途任务区、待关注委托区、可按状态或执行者筛选、用显示名或原始 ID 搜索的分页历史委托记录，以及 ADR-0007 三段式停机断点保护卡片。
  5. **能力与偏差**：机器可读能力档位标签流、硬禁令、缺陷提示，以及模型体感偏差审核队列。

## 哪些操作会改变状态

- 当前 CLI 使用 `mode-b/2` 状态根。升级 `mode-b/1` 前，请先停止共用该目录的活跃会话、服务和监听进程，再运行 `chancery state upgrade --state-dir <路径>`。schema 4 等更早格式不支持原地升级，详见[状态根迁移说明](../../docs/usage.md)。
- Grok Build 只接受委派，不作为调用方宿主。能力档位来自 `capabilities.tiers`。任务页支持按执行状态和宿主筛选。点击「关闭会话」仅在本地关闭机枢院创建的已结束任务，保留原生会话。缺少任务 ID 或执行状态时无法关闭。
- 额度按压力从高到低展示。数据较旧时，应用用上次余量和当前窗口进度估算消耗节奏，请手动探测以确认最新余量。
- 新建或再次启用临时规则时，先预览再确认发布。编辑任一字段或预检失败后，需要重新预览。
- 预算编辑器会回填所选宿主的配置，支持原生人民币（CNY）或美元（USD）上限，支持按周期单独清除，留空保持原值；移除全部限制要点「预览清空」和红色的「确认清空预算」。发布及清空都校验预览时的策略修订号。服务端支持原生人民币预算时，预算上限直接以人民币存储并在 24h / 7d / 自然月统一硬控；旧版服务端不支持原生 CNY 预算时自动回退到美元配置。渠道管理面板仅只读跟踪 CC Switch 当前配置，支持绑定指纹、预览并认领历史隔离记录以及修改后续倍率，不会改动 CC Switch。
- 在命令面板、规则列表、详情检查器或菜单栏发起撤销后，控制中心会显示规则详情并要求确认。命令面板中选中的规则消失后，需要重新选择。偏差记录的「确认入档」和「忽略」也要在弹窗中确认。
- 刷新以状态目录只读元数据事件驱动（`StateRootWatcher` 明确排除 `-shm` 与属性事件），后台空闲时不重复拉起 CLI；默认请求 `--compact --delegation-limit 50` 精简快照，并在筛选或点击加载全部历史委托时按需拉全量、关窗后自动回收。显式刷新会调用额度探针，可能更新共享缓存。CLI 缺少 control 命令时，只能查看状态和手动探测额度。
- 演示模式只在内存中模拟修改。刷新额度会保留本次演示的规则和预算，切换数据源会结束本次演示。

## 构建并安装到应用程序目录

```bash
chmod +x apps/ChanceryMenuBar/scripts/build_app.sh
apps/ChanceryMenuBar/scripts/build_app.sh --install
```

打包产物位于 `apps/ChanceryMenuBar/dist/ChanceryMenuBar.app`（已被 `.gitignore` 忽略），加 `--install` 会自动安装到 `/Applications/ChanceryMenuBar.app` 并执行 `codesign --verify --deep --strict` 校验（可用 `--install-dir <DIR>` 指定其他目录）。

## 运行单元测试与演示模式

```bash
swift test --package-path apps/ChanceryMenuBar
swift run --package-path apps/ChanceryMenuBar ChanceryMenuBar --demo
```

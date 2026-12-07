# 机枢院 · Agent Chancery

[![v0.3.0 发布说明](https://img.shields.io/badge/release-v0.3.0-blue)](docs/releases/v0.3.0.md)
[![MIT 许可证](https://img.shields.io/badge/license-MIT-green)](LICENSE)

[English](README.md) · 简体中文

在你正在用的编程 Agent 里，像使用它自带的子代理一样，使用其他家的 Agent。

机枢院是一个 MCP 服务。调用方 Agent 通过它把任务交给另一家的原生 Agent，等对方做完，再把结果带回你原来的对话。

[愿景](#愿景) · [现在走到哪一步](#现在走到哪一步) · [快速上手](#快速上手) · [工作方式](#工作方式) · [文档](#文档)

## 愿景

机枢院的初衷，是让调用方在你无需操心的情况下，组织不同厂商的 Agent 一起完成任务。

- 你留在原来的对话里。照常讨论、安排工作、查看结果，体验和只用这一个 Agent 时一样。你可以指定由谁来做，也可以交给调用方决定；什么时候找外部 Agent，按调用方使用自带子代理的规则判断。
- 每家 Agent 都以原生方式工作，用它自己的程序、权限和配置。各家在订阅、认证、上下文、工具、消息和任务生命周期上的差异，由机枢院适配，不变成你要另学的流程。
- 机枢院不绑定某一家调用方。Antigravity CLI、Codex、Claude Code、Kimi Code 和 DeepSeek Harness 都可以调用它。
- 它的完成态是一个入口、多个原生执行器、明确的能力边界，而不是为每个请求组建一个团队。

## 现在走到哪一步

机枢院 v0.3.0 新增多源按需实时配额感知（`chancery quota` 与 `info(section="quota")` 覆盖 Codex、Kimi Code 与 Antigravity CLI，并为无原生接口的 Provider 提供 `[delegation.budget.<provider>]` 滚动本地预算）、可选的分 Provider 并发池（`[delegation.concurrency]` 与 `chancery policy concurrency`，支持防饿死首单突发与已确认阻塞交互释放执行槽并在满池时无死锁 `respond` 回占）、全面统一 Codex 到原生 `codex app-server --listen stdio://`（彻底移除独立 `codex-app-server` 支持），以及问题收集箱的“提报只收集（`report_issue` / `chancery issue add`）+ 维护期显式归并（`chancery issue merge`）”拆分。共用状态根的项目可沿用旧全局 `max_active` 或启用分 Provider 并发池，各宿主路由按配置使用获准的模型组合和权限默认值。用 `chancery policy show` 查看策略，用 `chancery policy edit`、`posture`、`budget`、`concurrency` 预览并发布改动，用 `chancery quota` 与 `chancery ps` 从终端巡检额度与槽位。

用户点名、需要独立复核或逐项核对多份材料时，调用方可以用只读 MCP 工具 `list_delegates` 查询当前连接的候选，并确认点名者能否接单。首次派发前可通过定向查询 `info(section="agents", provider=...)` 核对登录状态、原生模型菜单和同路由实跑证据。机枢院识别出同类委派时会拒绝受理且不产生业务记录，这类任务交由调用方自带的原生子代理完成。

派发回执允许结束当前轮时，调用方可以先停下，等宿主提醒或后台监听在任务完成或需要人工处理时自动唤醒原对话。待答和待批提醒会标出请求类型，并指向只读核对与允许的答复选项。完成提醒指向原轮结果，裁剪时也保留关键引用字段，并说明需要时怎样核对实际模型、推理强度、权限与用量。调用方可以沿同一原生会话续聊（含服务重启后的冷续）、在异常退出并核实进程结束后自动归还名额，并在执行者停用后继续回读或关闭历史任务。

进展摘录和过程页按原文截断、转义后引用执行者的公开文字，执行者写在公开文字里的命令也会随引文呈现。结构化命令字段、权限请求原件和工具结果由各自的专用入口提供。

已有 v0.2.6 的 schema 4 状态根可在备份和短暂停服后原地升级订阅布局以启用 Antigravity 提醒（并兼容 macOS 重启后 APFS 卷设备号变化）；从 v0.2.5 升级则需要停服并迁移到独立目标根。

v0.3.0 在 macOS 上覆盖了全部 3,255 项离线并行单元与合同门禁（原全量 3,192 通过，局部修正后全部 6 个受影响文件定向 100% 复通），完成 Codex、Kimi Code、Antigravity CLI 与 DeepSeek Harness 四家真实 CLI/MCP 配额实测，在独立隔离根上完成真实 `codex-cli 0.174.0` 并发池端到端验收（真实命令审批释放执行槽进入 `interaction_wait`、新任务准入与满池 `respond` 无死锁回占），并核验包含全部新模块及双 Skill 的 wheel 打包完整性。详细实测记录与边界见发布说明。 [v0.3.0 发布说明](docs/releases/v0.3.0.md)

## 快速上手

准备 Python 3.11 或更高版本、`uv`，以及要委派的原生 Agent。下面以 Kimi Code 为例。

1. 取得源码（或直接从 [v0.3.0 发布说明](docs/releases/v0.3.0.md) 对应的 Release 下载 wheel 安装包）。

   ```sh
   git clone --branch v0.3.0 https://github.com/MagicGeek2/agent-chancery.git
   ```

2. 在 Antigravity CLI、Codex 或 Claude Code 里打开你的项目，对 Agent 说：

   > 读 `<机枢院检出目录>` 里的配置指南，帮我在这个项目里配置机枢院。

   Agent 会先做只读预检，再问你是否允许读取 CC Switch、是否批准配置改动。之后按提示在原生界面完成登录和信任，重开宿主，让 Agent 核对连接。[配置指南](docs/agent-setup.md)

3. 在有 `README.md` 的项目里试一次：

   > 用机枢院让 Kimi Code 读一下这个项目的 `README.md`，用一句话概括项目。等结果出来后，把它的答案告诉我。

从 wheel 做用户级安装时，按配置指南走受管安装。用 Antigravity CLI、Kimi Code 或 DeepSeek Harness 作调用方时，按各自的宿主配置接入。[安装与配置](docs/usage.md#安装与配置) · [Antigravity CLI](docs/usage.md#antigravity-cli-调用方) · [Kimi Code](docs/usage.md#kimi-code-调用方) · [DeepSeek Harness](docs/usage.md#deepseek-harness-调用方)

## 工作方式

```text
调用方：Antigravity CLI、Codex、Claude Code、Kimi Code、DeepSeek Harness
   │  MCP 工具：list_delegates、dispatch、wait、result、followup……
   ▼
chancery serve ── 私有状态目录：任务、轮次、答案、用量、本机清单
   │  原生接口
   ▼
被调用方：codex、kimi、dsh、agy（你自己的程序、home、登录和权限设置）
```

每个宿主启动自己的 `chancery serve`，几个服务可以共用一个状态目录。机枢院用被调用方自己的程序和配置开启原生会话。任务记录保存在状态目录里，宿主重启后仍能读回旧答案与用量。

## 文档

详细文档以中文编写。

- 让 Agent 配置项目或用户级安装，或升级已有安装。[配置指南](docs/agent-setup.md)
- 本机清单、分工约定、权限与提醒、状态维护和用量报告。[使用说明](docs/usage.md)
- 实测范围、已知问题、升级与回滚。[v0.3.0 发布说明](docs/releases/v0.3.0.md) · [历版发布说明](docs/releases/)
- 调用方的操作指引。[机枢院 skill](resources/skills/agent-chancery/SKILL.md) · [阶段复盘 skill](resources/skills/chancery-review/SKILL.md)
- 开发项目并运行测试。[研发指南](docs/development.md)

## 许可证

[MIT](LICENSE)

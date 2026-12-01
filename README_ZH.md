# 机枢院 · Agent Chancery

[![v0.2.6 发布说明](https://img.shields.io/badge/release-v0.2.6-blue)](docs/releases/v0.2.6.md)
[![MIT 许可证](https://img.shields.io/badge/license-MIT-green)](LICENSE)

[English](README.md) · 简体中文

在你正在用的编程 Agent 里，像使用它自带的子代理一样，使用其他家的 Agent。

机枢院是一个 MCP 服务。调用方 Agent 通过它把任务交给另一家的原生 Agent，等对方做完，再把结果带回你原来的对话。

[愿景](#愿景) · [现在走到哪一步](#现在走到哪一步) · [快速上手](#快速上手) · [工作方式](#工作方式) · [文档](#文档)

## 愿景

机枢院的初衷，是让调用方在你无需操心的情况下，组织不同厂商的 Agent 一起完成任务。

- 你留在原来的对话里。照常讨论、安排工作、查看结果，体验和只用这一个 Agent 时一样。你可以指定由谁来做，也可以交给调用方决定；什么时候找外部 Agent，按调用方使用自带子代理的规则判断。
- 每家 Agent 都以原生方式工作，用它自己的程序、权限和配置。各家在订阅、认证、上下文、工具、消息和任务生命周期上的差异，由机枢院适配，不变成你要另学的流程。
- 机枢院不绑定某一家调用方。Codex、Claude Code、Kimi Code、DeepSeek Harness 都可以调用它。
- 它的完成态是一个入口、多个原生执行器、明确的能力边界，而不是为每个请求组建一个团队。

## 现在走到哪一步

v0.2.6 为 Codex、Claude Code、Kimi Code 和 DeepSeek Harness 增加受管用户级配置。共用状态根的项目共用任务名额，各连接沿自己的路由使用获准的模型组合和权限默认值。路由允许派发但策略缺少默认组合时，调用方可以查询该执行者当前的组合，再显式选择已获准的组合。用 `chancery policy show` 查看策略，用 `chancery policy edit` 预览改动。

派发回执允许结束本轮时，调用方可以先停下，等提醒唤醒原对话。待答和待批提醒会标出请求类型，并说明怎样核对当前请求和允许的答复。待办仍需核实时，提醒给出只读回查入口。完成提醒指向原轮结果，并说明需要时怎样核对实际模型或推理强度。调用方可以沿原生会话续聊、查看用量，并在宿主重开后读回旧结果。机枢院识别出同类委派时会拒绝受理。这类任务使用调用方自带的子代理。

用户点名、需要独立复核或逐项核对多份材料时，调用方可以用只读 MCP 工具 `list_delegates` 查本连接的候选，同时查看点名者能否接单。随包说明要求先查候选，再决定是否分工，逐位说明推荐或备选的范围、可验收交付物和限制。适合自办的任务可以在查询后自行完成。用户要求先确认方案时，等确认后再派发。

进展摘录和过程页按原文截断、转义后引用执行者的公开文字。执行者写在公开文字里的命令也会随引文呈现。结构化命令字段、权限请求原件和工具结果由各自的入口提供。

从 v0.2.5 升级已有状态根，需要停服并迁移到独立目标根。发布说明记录了迁移、回滚和原生证据的边界。

macOS 实测涵盖 Claude Code 项目级 CLI、Codex CLI、Kimi 终端和 DeepSeek Harness SDK 的派发及原会话续聊。Claude Code 项目 hook、Kimi 终端和 SDK 均在原对话收到提醒。用户级实测还覆盖 Claude Code CLI 的原会话唤醒，以及 Claude Code CLI、Codex CLI 和 Kimi 终端的原生续聊。信任用户级 hook 后，Codex CLI 在活动轮和空闲时都在原会话收到完成提醒。各入口的实测范围见发布说明。 [v0.2.6 发布说明](docs/releases/v0.2.6.md)

## 快速上手

准备 Python 3.11 或更高版本、`uv`，以及要委派的原生 Agent。下面以 Kimi Code 为例。

1. 取得源码。

   ```sh
   git clone --branch v0.2.6 https://github.com/MagicGeek2/agent-chancery.git
   ```

2. 在 Codex 或 Claude Code 里打开你的项目，对 Agent 说：

   > 读 `<机枢院检出目录>` 里的配置指南，帮我在这个项目里配置机枢院。

   Agent 会先预检，再问你是否允许读取 CC Switch、是否批准项目改动。之后按提示在原生界面完成登录和信任，重开宿主，让 Agent 核对连接。[配置指南](docs/agent-setup.md)

3. 在有 `README.md` 的项目里试一次：

   > 用机枢院让 Kimi Code 读一下这个项目的 `README.md`，用一句话概括项目。等结果出来后，把它的答案告诉我。

从 wheel 做用户级安装时，按配置指南走受管安装。用 Kimi Code 或 DeepSeek Harness 作调用方时，按各自的宿主配置接入。[安装与配置](docs/usage.md#安装与配置) · [Kimi Code](docs/usage.md#kimi-code-调用方) · [DeepSeek Harness](docs/usage.md#deepseek-harness-调用方)

## 工作方式

```text
调用方：Codex、Claude Code、Kimi Code、DeepSeek Harness
   │  MCP 工具：dispatch、wait、result……
   ▼
chancery serve ── 私有状态目录：任务、轮次、答案、用量、本机清单
   │  原生接口
   ▼
被调用方：kimi、dsh、codex（你自己的程序、home、登录和权限设置）
```

每个宿主启动自己的 `chancery serve`，几个服务可以共用一个状态目录。机枢院用被调用方自己的程序和配置开启原生会话。任务记录保存在状态目录里，宿主重启后仍能读回旧答案。

## 文档

详细文档以中文编写。

- 让 Agent 配置项目，或更新已有安装。[配置指南](docs/agent-setup.md)
- 本机清单、分工约定、权限与提醒、状态维护和用量报告。[使用说明](docs/usage.md)
- 实测范围、已知问题、升级与回滚。[v0.2.6 发布说明](docs/releases/v0.2.6.md) · [历版发布说明](docs/releases/)
- 调用方的操作指引。[机枢院 skill](.agents/skills/agent-chancery/SKILL.md)
- 开发项目并运行测试。[研发指南](docs/development.md)

## 许可证

[MIT](LICENSE)

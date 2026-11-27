# 机枢院 · Agent Chancery

[![v0.2.5 发布说明](https://img.shields.io/badge/release-v0.2.5-blue)](docs/releases/v0.2.5.md)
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

v0.2.4 要你按文档手动配置项目。配置后，调用方另调 `info()` 查看本机装了哪些 Agent、各自的版本和已知限制。v0.2.5 让 Agent 配置项目。建立本机清单后，机枢院在 MCP 握手时向调用方介绍当前连接的候选和主要限制。

- **让 Agent 配置。** 在 Codex 或 Claude Code 里，Agent 读这个仓库后先做预检，再安装项目级 MCP、skill 和适用的 hook。Codex 的提醒 hook 可在 macOS 上自动安装。重开宿主后，Agent 核对连接，再派一个小任务确认能用。登录、项目写入、读取 CC Switch 和宿主信任仍由你确认。
- **由调用方判断委派。** 机枢院探测已安装的程序，记录能确认的认证状态。MCP 握手向调用方介绍本机候选和主要限制。调用方结合项目约定里的分工，判断要不要委派、交给谁。你也可以点名；点名的 Agent 不可用时，调用方能说明原因和其他人选。
- **读取 CC Switch。** 经你同意，机枢院在 macOS 上检查卡片字段和值，并在写保护下读取一致的卡片引用。读不到卡片或你选择跳过时，照样用原生探测建立清单。
- **控制 Codex 任务。** 委派给 Codex 时，可以按任务选择你批准过的沙箱和审批组合，用 `steer` 给进行中的原轮补充指令，查看进展和逐轮用量。

v0.2.4 的能力都保留：同时等待多个任务，分页读回完整答案，在原生会话里续聊；在调用方的聊天里答复原生 Agent 的审批和提问；Claude Code 和 Codex 可以通过 hook 收到完成和待答提醒；读回旧答案，导出 token 用量。机枢院识别出调用方和被调用方同类时，会拒绝委派。这类任务用调用方自带的子代理。手动配置时，可以用 `--caller-family` 补齐身份。

v0.2.5 在 macOS 上用 Claude Code 和 Codex CLI 实测了自动配置、首次委派和主动分工。在 Codex App 内实测了自动配置和首次委派，主动分工未通过。各入口的实测范围、已知问题和升级步骤见[发布说明](docs/releases/v0.2.5.md)。

## 快速上手

准备 Python 3.11 或更高版本、`uv`，以及要委派的原生 Agent。下面以 Kimi Code 为例。

1. 取得源码。

   ```sh
   git clone --branch v0.2.5 https://github.com/MagicGeek2/agent-chancery.git
   ```

2. 在 Codex 或 Claude Code 里打开你的项目，对 Agent 说：

   > 读 `<机枢院检出目录>` 里的配置指南，帮我在这个项目里配置机枢院。

   Agent 会先预检，再问你是否允许读取 CC Switch、是否批准项目改动。之后按提示在原生界面完成登录和信任，重开宿主，让 Agent 核对连接。[配置指南](docs/agent-setup.md)

3. 在有 `README.md` 的项目里试一次：

   > 用机枢院让 Kimi Code 读一下这个项目的 `README.md`，用一句话概括项目。等结果出来后，把它的答案告诉我。

从 wheel 安装时走手动配置。用 Kimi Code 或 DeepSeek Harness 作调用方时，按各自的宿主配置接入。[安装与配置](docs/usage.md#安装与配置) · [Kimi Code](docs/usage.md#kimi-code-调用方) · [DeepSeek Harness](docs/usage.md#deepseek-harness-调用方)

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
- 实测范围、已知问题、升级与回滚。[v0.2.5 发布说明](docs/releases/v0.2.5.md) · [历版发布说明](docs/releases/)
- 调用方的操作指引。[机枢院 skill](.agents/skills/agent-chancery/SKILL.md)
- 开发项目并运行测试。[研发指南](docs/development.md)

## 许可证

[MIT](LICENSE)

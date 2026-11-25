# 机枢院 · Agent Chancery

[![v0.2.4 发布说明](https://img.shields.io/badge/release-v0.2.4-blue)](docs/releases/v0.2.4.md)
[![MIT 许可证](https://img.shields.io/badge/license-MIT-green)](LICENSE)

[English](README.md) · 简体中文

在你正在用的编程 Agent 里，像使用它自带的子代理一样，使用其他家的 Agent。

机枢院是一个 MCP 服务。调用方 Agent 通过它把任务交给另一家的原生 Agent，等对方做完，再把结果带回你原来的对话。

[愿景](#愿景) · [现在走到哪一步](#现在走到哪一步) · [下一步](#下一步) · [快速上手](#快速上手) · [工作方式](#工作方式) · [文档](#文档)

## 愿景

机枢院的初衷，是让调用方在你无需操心的情况下，组织不同厂商的 Agent 一起完成任务。

- 你留在原来的对话里。照常讨论、安排工作、查看结果，体验和只用这一个 Agent 时一样。你可以指定由谁来做，也可以交给调用方决定；什么时候找外部 Agent，按调用方使用自带子代理的规则判断。
- 每家 Agent 都以原生方式工作，用它自己的程序、权限和配置。各家在订阅、认证、上下文、工具、消息和任务生命周期上的差异，由机枢院适配，不变成你要另学的流程。
- 机枢院不绑定某一家调用方。Codex、Claude Code、Kimi Code、DeepSeek Harness 都可以调用它。
- 它的完成态是一个入口、多个原生执行器、明确的能力边界，而不是为每个请求组建一个团队。

## 现在走到哪一步

v0.2.4 在 macOS 上完成了下面五种组合的真机验收：

| 调用方 | 被调用方 |
| --- | --- |
| Claude Code | Kimi Code、DeepSeek Harness、Codex |
| Codex 桌面 | Kimi Code、DeepSeek Harness |

Kimi Code 和 DeepSeek Harness 也能作为调用方接入，方法见[使用说明](docs/usage.md#安装与配置)。

在这些组合里，你可以：

- 派发任务，同时等待多个任务，按页读回完整答案，再到原来的原生会话里续聊；
- 在调用方的聊天里答复原生 Agent 的审批和提问，Claude Code 和 Codex 桌面还可以通过 hook 收到完成和待答提醒；
- 读回旧答案和任务工作区里的文件，导出每轮自动采集的 token 用量。

同类委派（例如 Codex 委派 Codex）由机枢院拒绝，交给调用方自带的子代理。

## 下一步

v0.2.4 已经能用，但接入和委派都还靠你：接入要按文档手动配置，委派要你点名交给谁。v0.2.5 要把这两件事交给 Agent。

- 上手交给你的 Agent。新用户只要有这个 Git 仓库，就可以让自己正在用的 Agent 装好机枢院，接好本机已有的各家 Agent，并确认委派能用。你只需完成登录、信任 hook 这类必须由你本人确认的步骤。
- 委派的判断交给调用方。调用方要像了解自带子代理那样了解外部 Agent：本机有哪些可用，各自擅长什么、有什么限制，什么样的任务值得交出去。这样你只需交代任务。要不要委派、交给谁，由调用方判断；你也随时可以自己指定。
- Agent 清单交给 CC Switch。上手和委派都要先知道本机有哪些 Agent、各自登录的是哪个 profile。推荐用 CC Switch 管理这些，机枢院直接读取，不用你再配一遍；没有 CC Switch 时，机枢院自己探测，你也可以手动配置。

## 快速上手

### 1. 从源码安装

准备 Python 3.11+ 和 `uv`，并安装、登录要委派的原生 Agent，下面以 Kimi Code 为例。

```sh
git clone --branch v0.2.4 https://github.com/MagicGeek2/agent-chancery.git
cd agent-chancery
uv sync --locked --no-dev
.venv/bin/chancery --help
```

也可以下载 v0.2.4 的源码包，解压后在源码目录里运行后两条命令。

### 2. 接入 Codex 或 Claude Code

在同一个目录里运行对应宿主的命令。初次安装时，示例使用 `~/.agent-chancery` 作为私有状态目录。

#### Codex

```sh
.venv/bin/chancery config --client codex \
  --command "$(pwd -P)/.venv/bin/chancery" \
  --state-dir "$HOME/.agent-chancery"
```

把生成的 `[mcp_servers.agent_chancery]` 配置段合并到目标项目的 `.codex/config.toml`。

#### Claude Code

```sh
.venv/bin/chancery config --client claude \
  --command "$(pwd -P)/.venv/bin/chancery" \
  --state-dir "$HOME/.agent-chancery"
```

把生成的 `mcpServers.agent_chancery` 条目合并到该项目的 `.mcp.json`。

### 3. 委派第一个任务

重新加载宿主，在有 `README.md` 的项目里开一个聊天。先让调用方用 `agent_chancery` 服务的 `info()` 工具确认找得到 Kimi Code，再试着对它说下面这句话。

> 用机枢院让 Kimi Code 读一下这个项目的 `README.md`，用一句话概括项目。等结果出来后，把它的答案告诉我。

调用方会发出任务，等待原轮结束并读回答案。[委派与读取结果](docs/usage.md#委派与读取结果)

## 工作方式

```text
调用方：Codex、Claude Code、Kimi Code、DeepSeek Harness
   │  MCP 工具：dispatch、wait、result……
   ▼
chancery serve ── 私有状态目录：任务、轮次、答案、用量
   │  原生接口
   ▼
被调用方：kimi、dsh、codex（你自己的程序、home、登录和权限设置）
```

每个宿主启动自己的 `chancery serve`，几个服务可以共用一个状态目录。机枢院用被调用方自己的程序和配置开启原生会话。任务记录保存在状态目录里，宿主重启后仍能读回旧答案。

## 文档

详细文档以中文编写。

- 从 wheel 安装、指定原生程序路径，或配置其他调用方。[安装与配置](docs/usage.md#安装与配置) · [Kimi Code 调用方](docs/usage.md#kimi-code-调用方)
- 处理权限与提醒，维护状态目录并查看用量报告。[使用说明](docs/usage.md)
- 查看升级步骤、已知限制和每种组合的验收细节。[v0.2.4 发布说明](docs/releases/v0.2.4.md) · [历版发布说明](docs/releases/)
- 为调用方提供详细的操作指引。[机枢院 skill](.agents/skills/agent-chancery/SKILL.md)
- 开发项目并运行测试。[研发指南](docs/development.md)

## 许可证

[MIT](LICENSE)

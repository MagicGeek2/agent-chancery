<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
  <img alt="机枢院 · Agent Chancery — 在一个对话里委派其他受支持的原生编程 Agent" src="docs/assets/hero-dark.svg" width="100%">
</picture>

<br/>

[![v0.3.0 发布说明](https://img.shields.io/badge/release-v0.3.0-4F46E5?style=flat-square)](docs/releases/v0.3.0.md)
[![MCP 协议](https://img.shields.io/badge/protocol-MCP_stdio-0891B2?style=flat-square)](#架构设计)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-059669?style=flat-square)](pyproject.toml)
[![MIT 许可证](https://img.shields.io/badge/license-MIT-475569?style=flat-square)](LICENSE)

[English](README.md) · **简体中文**

<p>
  <strong>在你正在用的编程 Agent 里，像调用它自带的子代理一样，直接委派给其他受支持厂商的原生 Agent。</strong>
</p>

<p>
  <a href="#为什么是机枢院">为什么是机枢院</a> ·
  <a href="#实际使用长什么样">使用体验</a> ·
  <a href="#核心能力">核心能力</a> ·
  <a href="#快速上手">快速上手</a> ·
  <a href="#生态支持矩阵">支持矩阵</a> ·
  <a href="#架构设计">架构设计</a> ·
  <a href="#文档导航">文档</a>
</p>

</div>

---

## 为什么是机枢院？

许多开发者会同时使用多家编程 Agent —— **Antigravity CLI**、**Codex**、**Claude Code**、**Kimi Code** 或 **DeepSeek Harness** —— 因为各家各有长板，也有各自独立的订阅额度或 API 计费方式。想让它们一起干活，过去往往要在多个终端窗口间来回复制粘贴，或者通过 API 代理层绕开原生程序，顺带丢掉各家原本的登录态、工具链与权限沙箱。

**机枢院是一个本地 MCP 调度桥。** 你留在自己顺手的那个对话里照常工作；需要另一家的模型特长、独立交叉复核或更充裕的执行池时，调用方直接把任务委派给对方的**原生 CLI 程序**，等它做完，再把结果和证据带回当前对话。

| 维度 | **机枢院 · Agent Chancery** | API 代理型 MCP | 多窗终端 / 看板编排器 |
| :--- | :--- | :--- | :--- |
| **登录与计费** | 复用本机原生 CLI 登录、订阅或既有 API 计费 | 需单独配置代理 API Key 与计费 | 复用本地 CLI |
| **执行环境** | 原生协议（`codex app-server` / ACP），保留原生工具与沙箱 | 在原生 CLI 之外使用代理工具 | 原生 CLI |
| **交互入口** | 留在当前主对话里，通过 MCP 无感协作 | 留在当前主对话 | 切换到独立看板或 tmux 面板 |
| **长任务协作** | 启用唤醒后按回执收轮，审批或完工自动唤醒 | 通常阻塞等待当前轮 | 人工切窗查看进度 |
| **并发与额度感知** | 可选分 Provider 并发池、突发名额与多源参考配额 | 较有限 | 较少内置 |
| **同类分工边界** | 拒绝同类委派，由调用方交回自带原生子代理 | 统一经代理转发 | 人工指定 |

---

## 实际使用长什么样

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/workflow-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/workflow-light.svg">
  <img alt="机枢院实战视图：Claude Code 委派 Codex 与 Kimi 并异步唤醒，右侧为终端 ps 与 quota 输出示意" src="docs/assets/workflow-dark.svg" width="100%">
</picture>

> **完整链路：** 在已启用唤醒 Hook 的 Claude Code 对话里，调用方先通过 `list_delegates` 查看候选的槽位与配额缓存，分别把任务派给 Codex 和 Kimi；回执确认 `can_end_turn: true` 后直接收轮（通道未就绪时沿原引用 `wait`）。当 Codex 停下来请求命令审批，且状态根已启用分 Provider 并发池时，该任务会自动释放执行槽进入 `interaction_wait`；你通过 `respond` 答复后继续执行直至双方收尾，宿主自动唤醒原对话并带回结果与用量证据。在终端里，随时可用 `chancery ps` 与 `chancery quota` 做只读巡检。

---

## 核心能力

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>原生执行，保留完整工具与权限</h3>
      每个被调用方都运行你本机已安装、已登录的原生程序，沿用它自己的权限规则、工具集与原生会话历史。识别到同类委派时，机枢院在受理和原生写出前直接拒绝（拒绝仍留存审计记录），由调用方改用自带的原生子代理。
    </td>
    <td width="50%" valign="top">
      <h3>异步自动唤醒与交互接力</h3>
      派发或续聊回执允许结束当前轮时，宿主 Hook 或后台监听会在任务完工、提问或需要权限审批时唤醒原对话；待答提醒附带只读核对入口与合法答复选项，避免盲目放行或丢失上下文。
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>多源参考配额与产能姿态</h3>
      在 <code>list_delegates</code> 中查看配额摘要与时效，或通过 <code>chancery quota</code> 与 <code>info(section="quota", provider=..., refresh=true)</code> 按需实时探测 Codex、Kimi Code 与 Antigravity CLI 的剩余窗口；对 DSH 支持本地滚动预算，并可配置 <code>workhorse / balanced / conserve</code> 姿态引导分工。所有配额仅作参考，不硬性拒绝派发。
    </td>
    <td width="50%" valign="top">
      <h3>可选分 Provider 并发池</h3>
      按 Provider 隔离执行槽位并支持首单突发名额，避免单一执行者占满全局。启用并发池后，经确证进入阻塞审批或提问的任务会自动释放执行槽（<code>interaction_wait</code>），答复 <code>respond</code> 时即使满池也可无死锁回占。
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>跨重启续聊与崩溃安全回收</h3>
      支持沿同一原生会话连续追问（<code>followup</code>）与服务重启后的冷续聊。子进程异常退出时先核实进程结束再归还名额；即便后续在策略里停用某个执行者，历史答案与用量依然可读可关。
    </td>
    <td width="50%" valign="top">
      <h3>终端巡检、用量对账与阶段复盘</h3>
      提供只读槽位巡检（<code>chancery ps</code>）、基于本地证据的用量报告（<code>chancery usage report</code>）、离线诊断取证（<code>chancery review</code>），以及“提报只收集 + 维护期显式归并”的用户级问题收集箱。
    </td>
  </tr>
</table>

---

## 快速上手

**环境要求：** Python `3.11+`、[`uv`](https://docs.astral.sh/uv/)，一个受支持的调用方宿主，以及至少一个**不同厂商家族**、已安装并登录的原生执行者（下文以 Claude Code 或 Codex 调用 Kimi Code 为例）。

### 1. 获取机枢院

克隆对应版本源码（或直接从 [v0.3.0 Release](https://github.com/MagicGeek2/agent-chancery/releases/tag/v0.3.0) 下载打包好的 wheel）：

```sh
git clone --branch v0.3.0 https://github.com/MagicGeek2/agent-chancery.git
```

### 2. 让你的 Agent 自己帮你配好

不需要手工拼写 MCP JSON 或 Hook 配置：

- **项目级接入（Codex 或 Claude Code）：** 在宿主里打开你的项目，直接对 Agent 说：

  > 读 `<机枢院检出目录>` 里的配置指南，帮我在这个项目里配置机枢院。

- **用户级受管安装（推荐用于 Antigravity CLI、Kimi Code、DeepSeek Harness，或跨项目复用所有 5 类宿主）：** 按 [配置指南 · 用户级 setup](docs/agent-setup.md#用户级-setup) 由 Agent 引导完成。

Agent 会先做只读预检，征得你确认后再读取 CC Switch 或写入任何配置改动，引导你完成原生登录与目录信任，并在重载宿主后核验连接。

### 3. 跑通第一次跨厂商委派

在任意包含 `README.md` 的项目里试试这句话：

> 用机枢院让 Kimi Code 读一下这个项目的 `README.md`，用一句话概括项目。等结果出来后，把它的答案告诉我。

<details>
<summary><strong>展开查看：手动安装 wheel 与日常终端命令速查</strong></summary>

```sh
# 从下载好的 wheel 创建独立环境安装
uv venv --python '>=3.11'
uv pip install --python .venv/bin/python "<WHEEL_PATH>"

# 打印对应宿主的 MCP 配置模板
.venv/bin/chancery config --client codex --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
.venv/bin/chancery config --client claude --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"

# 常用终端巡检与运维命令（默认只读，策略修改需显式加 --apply）
.venv/bin/chancery ps --state-dir "<STATE_ROOT>"
.venv/bin/chancery quota --provider codex --state-dir "<STATE_ROOT>"
.venv/bin/chancery policy show --state-dir "<STATE_ROOT>"
.venv/bin/chancery usage report --state-dir "<STATE_ROOT>"
.venv/bin/chancery review --state-dir "<STATE_ROOT>"
```

Kimi Code、DeepSeek Harness 与 Antigravity CLI 的独立接入方式，见 [使用说明 · 安装与配置](docs/usage.md#安装与配置)。

</details>

---

## 生态支持矩阵

机枢院不绑定某一家调用方 —— 任一受支持宿主都能调动其他家族的原生执行器；识别到同类请求时会直接拒绝，由调用方使用自带的原生子代理。

| Provider | 作为调用方 | 作为被调用方 | 配额 / 预算感知（分工参考） | 异步唤醒方式 |
| :--- | :---: | :---: | :--- | :--- |
| **Antigravity CLI (`agy`)** | 支持 | 支持 | 按需原生探测（`agy usage --json`，分 `gemini` 与 `claude_gpt`） | 后台 `chancery hook watch` |
| **Codex** | 支持 | 支持 | 按需原生探测（`codex app-server` 限流窗口） | 桌面同步 Hook（`UserPromptSubmit` / `Stop` / `Interrupt`） |
| **Claude Code** | 支持 | — *（仅调用方）* | — | 异步 Hook + 会话补交 |
| **Kimi Code (`kimi`)** | 支持 | 支持 | 按需原生探测（托管登录 OAuth 5h / 7d 窗口） | 后台 `watch`（降级或读回走 `wait`） |
| **DeepSeek Harness (`dsh`)** | 支持 | 支持 | 可配本地滚动预算（5h / 24h token 与次数） | 后台 `watch` / Web 定时回查 |

---

## 架构设计

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img alt="机枢院系统架构：调用方宿主 -> chancery serve 与共享 SQLite -> 原生被调用方" src="docs/assets/architecture-dark.svg" width="100%">
</picture>

每个宿主通过 `stdio` 启动自己的 `chancery serve`，多个宿主可以安全共用同一个私有状态目录（集中存放 `policy.toml` 以及任务、轮次、答案、用量与审计记录）。即使宿主或服务重启，历史答案、实际模型/推理强度证据和用量账本依然完整可查。

<details>
<summary><strong>展开查看：暴露给调用方的 14 个 MCP 工具</strong></summary>

| 分组 | 工具 | 用途 |
| :--- | :--- | :--- |
| **发现与配额** | `info`、`list_delegates` | 查询策略、缓存或按需刷新的配额、产能姿态、并发池余量与定向就绪探测 |
| **派发与生命周期** | `dispatch`、`followup`、`steer` *（仅 Codex）*、`cancel`、`close` | 发起原生任务、沿原会话续聊、向运行中的 Codex 插话、安全取消与关闭释放 |
| **观测与交互** | `tasks`、`status`、`wait`、`respond` | 查看在途任务、等待事件通知，并答复原生权限审批或提问回调 |
| **结果与复盘** | `result`、`artifact`、`report_issue` | 读取结构化答案、实际配置与用量证据、产物，以及提报脱敏复盘问题 |

</details>

---

## 文档导航

| 文档 | 内容说明 |
| :--- | :--- |
| [配置指南](docs/agent-setup.md) | 让 Agent 自动完成项目接入、用户级受管安装、宿主 Hook 与版本升级 |
| [使用说明](docs/usage.md) | 本机清单、委派策略、并发池、实时配额与滚动预算、权限审批和用量报告 |
| [v0.3.0 发布说明](docs/releases/v0.3.0.md) | 新特性详解、升级与回滚时序、macOS 实测范围与已知局限（[历版发布说明](docs/releases/)） |
| [内置 Agent Skill](resources/skills/agent-chancery/SKILL.md) | 调用方日常操作指引（`agent-chancery`）与阶段复盘工作流（[`chancery-review`](resources/skills/chancery-review/SKILL.md)） |
| [研发指南](docs/development.md) | 架构约定、离线并行测试套件与真实 Provider 验收规范 |

---

<div align="center">

基于 [MIT 许可证](LICENSE) 开源。

</div>

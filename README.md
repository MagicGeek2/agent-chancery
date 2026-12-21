<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
  <img alt="Agent Chancery · 机枢院 — One conversation. Multi-provider native agents." src="docs/assets/hero-dark.svg" width="100%">
</picture>

<br/>

[![Release v0.4.0](https://img.shields.io/badge/release-v0.4.0-4F46E5?style=flat-square)](docs/releases/v0.4.0.md)
[![Protocol MCP](https://img.shields.io/badge/protocol-MCP_stdio-0891B2?style=flat-square)](#architecture)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-059669?style=flat-square)](pyproject.toml)
[![MIT License](https://img.shields.io/badge/license-MIT-475569?style=flat-square)](LICENSE)

**English** · [简体中文](README_ZH.md)

<p>
  <strong>Delegate to other providers' native coding agents right from the conversation you are already in — as naturally as calling a built-in subagent.</strong>
</p>

<p>
  <a href="#why-agent-chancery">Why Chancery</a> ·
  <a href="#see-it-in-action">In Action</a> ·
  <a href="#core-capabilities">Capabilities</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#provider-matrix">Providers</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#documentation">Docs</a>
</p>

</div>

---

## Why Agent Chancery?

Many engineers work across more than one coding agent — **Antigravity CLI**, **Codex**, **Claude Code**, **Kimi Code**, **DeepSeek Harness**, or **Grok Build** — because each excels at different tasks and carries its own quota or billing setup. Combining them usually forces a trade-off: copy-pasting prompts across separate terminals, or routing through API wrappers that give up native CLIs, logins, tools, and sandboxes.

**Agent Chancery is a local MCP bridge.** Stay in whichever supported host you prefer. When a task calls for another provider's strengths, an independent cross-vendor review, or extra execution capacity, your caller delegates straight to that provider's **real native CLI** and brings the result and evidence back to your conversation.

| Dimension | **Agent Chancery** | API-Wrapper MCPs | Multi-Pane / Kanban Runners |
| :--- | :--- | :--- | :--- |
| **Auth & Billing** | Reuses your existing CLI logins, subscriptions, or API billing | Separate API keys & wrapper config | Reuses local CLIs |
| **Execution Environment** | Native protocols (`codex app-server` / ACP), tools & sandboxes | Custom proxy tools outside native CLIs | Native CLIs |
| **Workflow Surface** | Inside your current conversation via MCP | Inside your current conversation | Separate dashboard or tmux workspace |
| **Long-Running Tasks** | Receipt-driven async wakeup & approval relay when hooks are enabled | Usually blocks the active turn | Manual pane / card switching |
| **Capacity & Quota Control** | Optional per-provider pools, burst & advisory multi-source quota | Minimal | Minimal |
| **Same-Provider Boundary** | Defaults to native subagents with bounded, opt-in same-family delegation | Wraps every model uniformly | Manual selection |

---

## See It in Action

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/workflow-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/workflow-light.svg">
  <img alt="Agent Chancery workflow: Claude Code delegating to Codex and Kimi with async wakeup, plus illustrative terminal ps and quota views" src="docs/assets/workflow-dark.svg" width="100%">
</picture>

> **End-to-end flow:** From Claude Code (with wake hooks enabled), your caller checks cached capacity and quota via `list_delegates`, dispatches tasks to Codex and Kimi, and ends its turn once the receipt confirms `can_end_turn: true` (or reads via `wait` if hooks are inactive). When Codex pauses for a command approval, an enabled concurrency pool frees its execution slot into `interaction_wait`; after you approve via `respond`, the turn resumes and settles, waking your original chat with results and usage evidence. Use `chancery control --json` with the state root to read active pools and cached advisory quotas.

---

## Core Capabilities

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>Native Execution, Zero Wrapper Drift</h3>
      Every delegate runs its own installed binary, auth state, permission rules, and session history over native protocols. Recognized same-provider requests are rejected before acceptance by default. An explicit policy can admit them under the existing execution limits and a shared depth cap.
    </td>
    <td width="50%" valign="top">
      <h3>Async Wakeup &amp; Approval Relay</h3>
      When the dispatch receipt allows ending the turn, host hooks or background watchers reopen your original conversation on completion, questions, or permission prompts — carrying read-only inspection links and valid response choices.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>Advisory Quota &amp; Capacity Postures</h3>
      <code>chancery quota</code>, <code>list_delegates</code>, and <code>chancery control --json</code> read cached quota by default. MCP <code>info(section="quota")</code> serves fresh 5-minute shared cache hits and automatically refreshes unobserved or stale Codex, Kimi Code, and Antigravity CLI quotas (use <code>refresh=false</code> for zero-probe cold reads or <code>refresh=true</code> for a blocking coalescing refresh), and completed subscription turns also update shared quota under cooldown. Use <code>chancery quota --refresh</code> or <code>chancery quota --watch</code> from the CLI. Local budgets cover tokens, runs, and DSH costs in USD (24h / 7d / month). Check both 5h and 7d windows before dispatching. Quota guidance and the transitional <code>workhorse / balanced / conserve</code> postures never bypass capability gates.
    </td>
    <td width="50%" valign="top">
      <h3>Optional Per-Provider Concurrency Pools</h3>
      Isolate execution slots per provider with configurable burst capacity so a busy provider cannot starve others. With pools enabled, tasks paused on confirmed approvals release their execution slot into <code>interaction_wait</code> and reclaim it deadlock-free on <code>respond</code>.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>Session Continuity &amp; Crash Recovery</h3>
      Continue work on the same native thread with <code>followup</code> — including cold resume across service restarts. Executor crashes reclaim slots only after process exit is verified, and past answers stay readable even after disabling a provider in policy.
    </td>
    <td width="50%" valign="top">
      <h3>Terminal Ops, Usage Ledger &amp; Review Inbox</h3>
      Check active slots with <code>chancery ps</code>, close finished delegations with <code>close(task_id=...)</code> or <code>chancery close --state-dir &lt;state-dir&gt; &lt;task-id&gt; --local-only --json</code>, audit token usage with <code>chancery usage report</code>, extract offline evidence with <code>chancery review</code>, and log friction into a collect-then-merge user issue inbox. Read-only <code>info(section="guide")</code> serves as a fallback when local skills are unreadable, and <code>info(section="calls", include_probes=true)</code> exposes internal program-probe audit rows.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>Capability Gates &amp; Independent Review</h3>
      Machine-readable <code>[capabilities]</code> tiers, hard bans, and caveats in <code>policy.toml</code> enforce competence gates before quota ranking with zero silent downgrade. Independent reviews use <code>purpose="review"</code> with <code>reviewed_task_id</code> or <code>author_model_origin</code>, exclude the single author, require an isolated session, and keep follow-up contracts monotonic (tighter only).
    </td>
    <td width="50%" valign="top">
      <h3>Canonical Models &amp; 2026 Pricing Baseline</h3>
      Policy, docs, and subjects use canonical model IDs such as <code>deepseek-flash</code>, <code>deepseek-v4-pro</code>, <code>k3.1-pro-highspeed</code>, and <code>gpt-6.3-astra</code> (raw wire IDs stay accepted for compatibility), with a 2026 context-window and pricing baseline. Optional <code>&lt;state-dir&gt;/model-catalog.toml</code> and <code>&lt;state-dir&gt;/pricing-override.json</code> (mode <code>0600</code>) update models and prices without upgrading code.
    </td>
  </tr>
</table>

---

## Quick Start

**Prerequisites:** Python `3.11+`, [`uv`](https://docs.astral.sh/uv/), a supported caller host, and at least one native delegate from a **different provider family** installed and signed in (the example below uses Claude Code or Codex calling Kimi Code).

### 1. Get Agent Chancery

Clone the release tag (or download the pre-built wheel from the [latest Release](https://github.com/MagicGeek2/agent-chancery/releases)):

```sh
git clone --branch v0.4.0 https://github.com/MagicGeek2/agent-chancery.git
```

### 2. Let Your Agent Configure It

You do not need to hand-edit MCP JSON or hook configs.

- **Project-level setup (Codex or Claude Code):** Open your project and tell your agent:

  > Read the setup guide in `<agent-chancery checkout>` and configure Agent Chancery for this project.

- **Managed user-level setup (recommended for Antigravity CLI, Kimi Code, DeepSeek Harness, or multi-project use across all 5 hosts):** Follow the user-level workflow in the [Agent Setup Guide](docs/agent-setup.md#用户级-setup). Add `--skip-skills` when an external skill manager such as `skm` owns skill installation; for Antigravity, setup writes verified local skill copies with `.chancery-manifest.json` instead of symlinks.

Your agent runs a read-only preflight first, asks for your approval before reading CC Switch or writing any configuration changes, guides you through native sign-in or trust prompts, and verifies the live MCP connection after reload.

### 3. Run Your First Cross-Provider Delegation

In any project with a `README.md`, try:

> Use Agent Chancery to ask Kimi Code to read this project's `README.md` and summarize it in one sentence. Wait for the answer and bring it back here.

<details>
<summary><strong>Manual wheel install &amp; terminal CLI cheat sheet</strong></summary>

```sh
# Install from a downloaded wheel into an isolated environment
uv venv --python '>=3.11'
uv pip install --python .venv/bin/python "<WHEEL_PATH>"

# Print a host MCP config template
.venv/bin/chancery config --client codex --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"
.venv/bin/chancery config --client claude --command "<CHANCERY_BIN>" --state-dir "<STATE_ROOT>"

# Inspect local activity and cached quotas
.venv/bin/chancery ps --state-dir "<STATE_ROOT>"
.venv/bin/chancery control --state-dir "<STATE_ROOT>" --json
.venv/bin/chancery quota --provider codex --state-dir "<STATE_ROOT>" --json
.venv/bin/chancery policy show --state-dir "<STATE_ROOT>"
.venv/bin/chancery usage report --state-dir "<STATE_ROOT>"
.venv/bin/chancery review --state-dir "<STATE_ROOT>"

# Explicit live probes save sanitized observations in Mode B
.venv/bin/chancery control --state-dir "<STATE_ROOT>" --refresh-quota all --json
.venv/bin/chancery quota --provider codex --state-dir "<STATE_ROOT>" --refresh --json

# Close a finished local delegation without touching a user-owned native session
.venv/bin/chancery close --state-dir "<STATE_ROOT>" "<TASK_ID>" --local-only --json
```

Codex threads created by Chancery are archived on idle by default. Use `keep_visible=true` on dispatch to keep a task visible. See [Codex session policy and historical cleanup](docs/usage.md#codex-app-会话归档).

For Kimi Code, DeepSeek Harness, and Antigravity CLI host setup, see [Installation & Configuration](docs/usage.md#安装与配置).

</details>

---

## Provider Matrix

Any supported host can orchestrate delegates from other families. [Same-family delegation](docs/usage.md#同类派发和实际模型) requires an explicit policy. Verify each turn’s effective model before counting a review as independent.

Policy and docs use canonical model IDs (for example `deepseek-flash`, `deepseek-v4-pro`, `k3.1-pro-highspeed`, `gpt-6.3-astra`, `claude-opus-5-5`, `gemini-4-neon`); harness wire IDs remain accepted for backward compatibility. In Antigravity CLI, add `unsandboxed(<install-dir>/bin/chancery hook watch)` to the `/permissions` allowlist so the background hook watcher does not prompt on every launch.

| Provider | As Caller | As Delegate | Quota / Budget Awareness (Advisory) | Async Wakeup |
| :--- | :---: | :---: | :--- | :--- |
| **Antigravity CLI (`agy`)** | Yes | Yes | On-demand live probe (`agy usage --json`, `gemini` & `claude_gpt`) | Background `chancery hook watch` |
| **Codex** | Yes | Yes | On-demand live probe (`codex app-server` rate limits) | Desktop hooks (`UserPromptSubmit` / `Stop` / `Interrupt`) |
| **Claude Code** | Yes | — *(caller only)* | — | Async hooks + session backfill |
| **Kimi Code (`kimi`)** | Yes | Yes | On-demand live probe (OAuth 5h / 7d usage windows) | Background `watch` (fallback / readback via `wait`) |
| **DeepSeek Harness (`dsh`)** | Yes | Yes | Rolling local token/run budgets (5h / 24h) and USD cost budgets (24h / 7d / month) | Background `watch` / Web scheduled check |
| **Grok Build (`grok`)** | — *(delegate only)* | Yes | Rolling local token/run budgets and USD cost budgets (7d / month) | Readback via `wait` |

---

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img alt="Agent Chancery system architecture: Caller Hosts -> chancery serve + shared SQLite -> Native Delegates" src="docs/assets/architecture-dark.svg" width="100%">
</picture>

Each host runs its own `chancery serve` process over `stdio`, while multiple hosts share one private SQLite state directory (`policy.toml` + task, turn, usage, and audit records). Answers, model/effort evidence, and usage remain readable across host restarts. The runtime requires `mode-b/2`. For a `mode-b/1` root, stop all writers and run `chancery state upgrade --state-dir <root>` before reconnecting. Earlier formats including schema 4 remain unsupported.

<details>
<summary><strong>Explore the 14 MCP tools exposed to callers</strong></summary>

| Group | Tools | Purpose |
| :--- | :--- | :--- |
| **Discovery & Quota** | `info`, `list_delegates` | Inspect policy, cached or live-refreshed quota, postures, pools, and directed provider readiness |
| **Dispatch & Lifecycle** | `dispatch`, `followup`, `steer` *(Codex only)*, `cancel`, `close` | Start native tasks, continue threads, steer active Codex runs, cancel safely, and close records |
| **Observation & Interaction** | `tasks`, `status`, `wait`, `respond` | Track active work, await events, and answer native permission or question callbacks |
| **Results & Feedback** | `result`, `artifact`, `report_issue` | Read structured answers, config/usage evidence, artifacts, and file sanitized review issues |

</details>

---

## Documentation

Detailed guides are maintained in Chinese alongside the packaged agent skills:

| Guide | What it covers |
| :--- | :--- |
| [Agent Setup Guide](docs/agent-setup.md) | Agent-assisted project setup, managed user-level installation, host hooks, and upgrades |
| [Usage Guide](docs/usage.md) | Local inventory, delegation policy, concurrency pools, quota & budgets, permissions, and usage reports |
| [v0.4.0 Release Notes](docs/releases/v0.4.0.md) | New capabilities, single-generation upgrade & rollback steps, measured verification matrix, and known limits ([all releases](docs/releases/)) |
| [Bundled Agent Skills](resources/skills/agent-chancery/SKILL.md) | Calling-agent operating guide (`agent-chancery`) and stage review workflow ([`chancery-review`](resources/skills/chancery-review/SKILL.md)) |
| [Development Guide](docs/development.md) | Architecture conventions, offline parallel test suite, and real-provider acceptance practices |

---

<div align="center">

Released under the [MIT License](LICENSE).

</div>

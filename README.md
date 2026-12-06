# Agent Chancery · 机枢院

[![Release v0.2.8](https://img.shields.io/badge/release-v0.2.8-blue)](docs/releases/v0.2.8.md)
[![MIT License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

English · [简体中文](README_ZH.md)

Use other providers' agents from the coding agent you already work in, the same way it uses its own subagents.

Agent Chancery is an MCP server. The calling agent hands a task to another provider's native agent through it, waits for the work to finish, and brings the result back to your conversation.

[Vision](#vision) · [Where it stands](#where-it-stands) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Documentation](#documentation)

## Vision

Agent Chancery exists so that a calling agent can organize agents from different providers to get your work done, without you having to manage the handoff.

- You stay in the conversation you started. You discuss, assign work and review results as if you were using that one agent. You can name the agent that does the work or leave the choice to the caller, which decides when to bring in an outside agent by the same rules it uses for its own subagents.
- Every agent works natively, with its own program, permissions and configuration. Agent Chancery absorbs the differences in subscriptions, authentication, context, tools, messages and task lifecycles, so they don't become a new workflow for you to learn.
- No single caller is special. Antigravity CLI, Codex, Claude Code, Kimi Code and DeepSeek Harness can all call it.
- The end state is one entry point, several native executors and clear capability boundaries, not a team assembled for every request.

## Where it stands

Agent Chancery v0.2.8 builds on v0.2.7's user-level managed installation, shared delegation policy, and bidirectional integration across Antigravity CLI, Codex, Kimi Code and DeepSeek Harness (with Claude Code supported as a caller), adding major idle-CPU and Codex evidence storage optimizations, callee subprocess isolation, active-task attention filtering (`tasks(state_filter="active")`), and read-only same-workspace concurrency advisories (`workspace_in_flight` on `dispatch`). Projects sharing a state root share a concurrency limit, and each host route uses its allowed model combinations and permission defaults. Use `chancery policy show` to inspect policy and `chancery policy edit` to preview changes.

When the user names an executor, asks for an independent review, or needs an item-by-item check across several sources, the caller can use the read-only MCP tool `list_delegates` to inspect candidates on the current connection and check whether a named executor can accept the work. Directed lookups (`info(section="agents", provider=...)`) check authentication, native model menus and per-route execution evidence before the first delegation. Recognized same-provider delegation is rejected with zero task writes so callers use their own native subagents instead.

When the dispatch receipt allows it, the caller can end its turn and let a native reminder or background watch reopen the original conversation when work finishes or needs input. Question and approval reminders identify the request type and point to read-only verification and allowed responses. Completion reminders point to the original turn's result, preserve the key reference fields even under truncation, and show how to check actual model, reasoning effort, permissions and usage. Callers can follow up on the same native session (including cold resume after service restarts), reclaim slots after executor crashes once process exit is verified, and keep reading or closing historical tasks even after an executor is disabled in policy.

Progress excerpts and process views quote the executor's public text with truncation and escaping, including any command text the executor writes. Structured command fields, original permission requests and tool results stay behind their dedicated read views.

Upgrading an existing v0.2.6 schema 4 state root to add Antigravity subscriptions runs in place after a pre-upgrade backup and brief stop window (tolerating macOS APFS volume device ID changes across reboots once inode, same-volume and lock-token checks pass). Upgrading from v0.2.5 requires a separate target root.

In v0.2.8, macOS real-environment and isolated testing verified switching the daily managed installation to `0.2.8` and running Codex App desktop delegation to Antigravity with automatic idle wake-up, uncommitted input draft preservation, `tasks(state_filter="active")`, and clean native close; idle CPU dropping from 11.6%–13.7% to 0.1% on an 819 MiB / 154-task real database snapshot and offline `state compact` shrinking it to 487.7 MiB (-40.45%) with a v0.2.7-verified pre-compact backup; and isolated real-entry checks covering live Codex `gpt-6.1-terra` turns with v3 compact evidence and `TMPDIR` callee isolation, `workspace_in_flight` advisories, Codex `untrusted` approval round-trips, owner-crash recovery, and Antigravity multi-conversation `hook watch` attribution. Earlier daily-host coverage across Antigravity CLI, Codex CLI, Claude Code CLI, Kimi terminal and DeepSeek Harness SDK is documented alongside v0.2.8 results in the release notes. [v0.2.8 release notes](docs/releases/v0.2.8.md)

## Quick start

You need Python 3.11 or later, `uv`, and the native agent you want to delegate to. This example uses Kimi Code.

1. Get the source (or download the wheel from the [v0.2.8 release](docs/releases/v0.2.8.md)).

   ```sh
   git clone --branch v0.2.8 https://github.com/MagicGeek2/agent-chancery.git
   ```

2. Open your project in Antigravity CLI, Codex or Claude Code and tell your agent:

   > Read the setup guide in `<agent-chancery checkout>` and configure Agent Chancery for this project.

   Your agent runs a dry run first, then asks whether it may read CC Switch and whether you approve the configuration changes. Sign in and grant trust in the native prompts, reopen the host, and let your agent verify the connection. [Agent setup guide](docs/agent-setup.md)

3. Try it in a project with a `README.md`:

   > Use Agent Chancery to ask Kimi Code to read this project's `README.md` and summarize it in one sentence. Wait for the answer and bring it back here.

For a user-level installation from a wheel, follow the managed setup guide. For Antigravity CLI, Kimi Code or DeepSeek Harness as the caller, follow the corresponding host setup. [Installation and configuration](docs/usage.md#安装与配置) · [Antigravity CLI](docs/usage.md#antigravity-cli-调用方) · [Kimi Code](docs/usage.md#kimi-code-调用方) · [DeepSeek Harness](docs/usage.md#deepseek-harness-调用方)

## How it works

```text
Caller: Antigravity CLI, Codex, Claude Code, Kimi Code, DeepSeek Harness
   │  MCP tools: list_delegates, dispatch, wait, result, followup, ...
   ▼
chancery serve ── private state directory: tasks, turns, answers, usage, local inventory
   │  native interface
   ▼
Delegate: codex, kimi, dsh, agy (your own programs, homes, sign-ins and permission settings)
```

Each host starts its own `chancery serve`, and several servers can share one state directory. Agent Chancery starts native sessions with each delegate's own program and configuration. Task records live in the state directory, so earlier answers and usage remain readable after the host restarts.

## Documentation

The detailed guides are in Chinese.

- Have your agent configure a project or user-level install, or upgrade an existing installation. [Agent setup guide](docs/agent-setup.md)
- Local inventory, delegation rules, permissions and reminders, state maintenance and usage reports. [Usage guide](docs/usage.md)
- Measured coverage, known issues, upgrade and rollback. [v0.2.8 release notes](docs/releases/v0.2.8.md) · [All release notes](docs/releases/)
- Operating instructions for the calling agent. [Agent Chancery skill](resources/skills/agent-chancery/SKILL.md)
- Develop and test the project. [Development guide](docs/development.md)

## License

[MIT](LICENSE)

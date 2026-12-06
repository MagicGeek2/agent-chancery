# Agent Chancery · 机枢院

[![Release v0.2.9](https://img.shields.io/badge/release-v0.2.9-blue)](docs/releases/v0.2.9.md)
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

Agent Chancery v0.2.9 builds on v0.2.8's idle-CPU and Codex storage optimizations, adding compact summary views (`view="summary"` on `info(section="policy")` and `tasks`), cached catalog reads (`refresh=false` with timeout cooldown), actionable refusal hints, shared capacity postures (`[delegation.posture]` and `chancery policy posture`) with recent 5h/24h local usage heat and optional read-only Codex quota snapshots, a read-only terminal inspector (`chancery ps`), a slimmer main skill, and a user-level issue inbox closed loop (`chancery review`, `chancery issue`, MCP `report_issue`, and the `chancery-review` skill). Projects sharing a state root share a concurrency limit, and each host route uses its allowed model combinations and permission defaults. Use `chancery policy show` to inspect policy, `chancery policy edit` to preview changes, and `chancery policy posture` to adjust capacity posture.

When the user names an executor, asks for an independent review, or needs an item-by-item check across several sources, the caller can use the read-only MCP tool `list_delegates` to inspect candidates on the current connection and check whether a named executor can accept the work. Directed lookups (`info(section="agents", provider=...)`) check authentication, native model menus and per-route execution evidence before the first delegation. Recognized same-provider delegation is rejected with zero task writes so callers use their own native subagents instead.

When the dispatch receipt allows it, the caller can end its turn and let a native reminder or background watch reopen the original conversation when work finishes or needs input. Question and approval reminders identify the request type and point to read-only verification and allowed responses. Completion reminders point to the original turn's result, preserve the key reference fields even under truncation, and show how to check actual model, reasoning effort, permissions and usage. Callers can follow up on the same native session (including cold resume after service restarts), reclaim slots after executor crashes once process exit is verified, and keep reading or closing historical tasks even after an executor is disabled in policy.

Progress excerpts and process views quote the executor's public text with truncation and escaping, including any command text the executor writes. Structured command fields, original permission requests and tool results stay behind their dedicated read views.

Upgrading an existing v0.2.6 schema 4 state root to add Antigravity subscriptions runs in place after a pre-upgrade backup and brief stop window (tolerating macOS APFS volume device ID changes across reboots once inode, same-volume and lock-token checks pass). Upgrading from v0.2.5 requires a separate target root.

In v0.2.9, macOS verification passed 315 offline unit and contract tests (including Unix-socket peers, WAL race safety, and transactional two-skill user setup rollback), confirmed zero-write read-only execution of `chancery ps` and `chancery review` against the 487.8 MiB live state root, measured 79.76% policy-summary and 71.82% 50-task-summary payload reductions on a real-database snapshot, verified real Codex catalog caching and graceful quota fallback, and confirmed end-to-end issue-inbox redaction, idempotency, merging, and wheel packaging of both `agent-chancery` and `chancery-review` skills. [v0.2.9 release notes](docs/releases/v0.2.9.md)

## Quick start

You need Python 3.11 or later, `uv`, and the native agent you want to delegate to. This example uses Kimi Code.

1. Get the source (or download the wheel from the [v0.2.9 release](docs/releases/v0.2.9.md)).

   ```sh
   git clone --branch v0.2.9 https://github.com/MagicGeek2/agent-chancery.git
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
- Local inventory, delegation rules, capacity postures, terminal inspection, review inbox, permissions, state maintenance and usage reports. [Usage guide](docs/usage.md)
- Measured coverage, known issues, upgrade and rollback. [v0.2.9 release notes](docs/releases/v0.2.9.md) · [All release notes](docs/releases/)
- Operating instructions for the calling agent. [Agent Chancery skill](resources/skills/agent-chancery/SKILL.md) · [Review skill](resources/skills/chancery-review/SKILL.md)
- Develop and test the project. [Development guide](docs/development.md)

## License

[MIT](LICENSE)

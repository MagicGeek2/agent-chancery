# Agent Chancery · 机枢院

[![Release v0.2.6](https://img.shields.io/badge/release-v0.2.6-blue)](docs/releases/v0.2.6.md)
[![MIT License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

English · [简体中文](README_ZH.md)

Use other providers' agents from the coding agent you already work in, the same way it uses its own subagents.

Agent Chancery is an MCP server. The calling agent hands a task to another provider's native agent through it, waits for the work to finish, and brings the result back to your conversation.

[Vision](#vision) · [Where it stands](#where-it-stands) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Documentation](#documentation)

## Vision

Agent Chancery exists so that a calling agent can organize agents from different providers to get your work done, without you having to manage the handoff.

- You stay in the conversation you started. You discuss, assign work and review results as if you were using that one agent. You can name the agent that does the work or leave the choice to the caller, which decides when to bring in an outside agent by the same rules it uses for its own subagents.
- Every agent works natively, with its own program, permissions and configuration. Agent Chancery absorbs the differences in subscriptions, authentication, context, tools, messages and task lifecycles, so they don't become a new workflow for you to learn.
- No single caller is special. Codex, Claude Code, Kimi Code and DeepSeek Harness can all call it.
- The end state is one entry point, several native executors and clear capability boundaries, not a team assembled for every request.

## Where it stands

v0.2.6 adds managed user-level setup for Codex, Claude Code, Kimi Code and DeepSeek Harness. Projects on the same state root share a task limit. Each connection uses the model combinations and permission defaults allowed by its route. If the route allows dispatch but the policy has no default combination, the caller can look up the executor’s current combinations and explicitly select an allowed one. Use `chancery policy show` to see the policy and `chancery policy edit` to preview changes.

When the dispatch receipt allows it, the caller can end its turn and let a reminder reopen the original conversation. Question and approval reminders identify the request type and show where to check the current request and allowed responses. While the request is still being verified, the reminder points to a read-only check. Completion reminders point to the original turn’s result and show how to verify its actual model or reasoning effort when needed. The caller can follow the same native session, check usage, and reread results after a restart. Agent Chancery rejects recognised same-provider delegation. Use the caller's native subagents for those tasks.

When the user names an executor, asks for an independent review, or needs an item-by-item check across several sources, the caller can use the read-only MCP tool `list_delegates` to see candidates on the current connection and check whether a named executor can take the task. The bundled guide asks the caller to check candidates first, then explain each recommendation’s scope, deliverables and limits. The caller can do suitable work itself after checking the candidates. If the user asks to approve the plan first, the caller waits for confirmation before dispatching.

Progress excerpts and process views quote the executor’s public text with truncation and escaping, including any command text the executor writes. Structured command fields, original permission requests and tool results are available through their dedicated views.

Upgrading an existing v0.2.5 state root requires a maintenance window and a separate target root. The release notes cover migration, rollback and the limits of native evidence.

On macOS, testing covered delegation and native follow-up from the Claude Code project CLI, Codex CLI, Kimi terminal and DeepSeek Harness SDK. Claude Code project hooks, Kimi terminal and the SDK received reminders in the original conversation. User-level tests also covered Claude Code CLI wake-up in the original conversation and native follow-up from Claude Code CLI, Codex CLI and Kimi terminal. Once its user-level hooks were trusted, Codex CLI received completion reminders in the original conversation both during an active turn and while idle. The release notes detail coverage by entry point. [v0.2.6 release notes](docs/releases/v0.2.6.md)

## Quick start

You need Python 3.11 or later, `uv`, and the native agent you want to delegate to. This example uses Kimi Code.

1. Get the source.

   ```sh
   git clone --branch v0.2.6 https://github.com/MagicGeek2/agent-chancery.git
   ```

2. Open your project in Codex or Claude Code and tell your agent:

   > Read the setup guide in `<agent-chancery checkout>` and configure Agent Chancery for this project.

   Your agent runs a dry run first, then asks whether it may read CC Switch and whether you approve the project changes. Sign in and grant trust in the native prompts, reopen the host, and let your agent verify the connection. [Agent setup guide](docs/agent-setup.md)

3. Try it in a project with a `README.md`:

   > Use Agent Chancery to ask Kimi Code to read this project's `README.md` and summarize it in one sentence. Wait for the answer and bring it back here.

For a user-level installation from a wheel, follow the managed setup guide. For Kimi Code or DeepSeek Harness as the caller, use its host configuration. [Installation and configuration](docs/usage.md#安装与配置) · [Kimi Code](docs/usage.md#kimi-code-调用方) · [DeepSeek Harness](docs/usage.md#deepseek-harness-调用方)

## How it works

```text
Caller: Codex, Claude Code, Kimi Code, DeepSeek Harness
   │  MCP tools: dispatch, wait, result, ...
   ▼
chancery serve ── private state directory: tasks, turns, answers, usage, local inventory
   │  native interface
   ▼
Delegate: kimi, dsh, codex (your own programs, homes, sign-ins and permission settings)
```

Each host starts its own `chancery serve`, and several servers can share one state directory. Agent Chancery starts native sessions with each delegate's own program and configuration. Task records live in the state directory, so earlier answers remain readable after the host restarts.

## Documentation

The detailed guides are in Chinese.

- Have your agent configure a project, or update an existing installation. [Agent setup guide](docs/agent-setup.md)
- Local inventory, delegation rules, permissions and reminders, state maintenance and usage reports. [Usage guide](docs/usage.md)
- Measured coverage, known issues, upgrade and rollback. [v0.2.6 release notes](docs/releases/v0.2.6.md) · [All release notes](docs/releases/)
- Operating instructions for the calling agent. [Agent Chancery skill](.agents/skills/agent-chancery/SKILL.md)
- Develop and test the project. [Development guide](docs/development.md)

## License

[MIT](LICENSE)

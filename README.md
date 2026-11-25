# Agent Chancery · 机枢院

[![Release v0.2.4](https://img.shields.io/badge/release-v0.2.4-blue)](docs/releases/v0.2.4.md)
[![MIT License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

English · [简体中文](README_ZH.md)

Use other providers' agents from the coding agent you already work in, the same way it uses its own subagents.

Agent Chancery is an MCP server. The calling agent hands a task to another provider's native agent through it, waits for the work to finish, and brings the result back to your conversation.

[Vision](#vision) · [Where it stands](#where-it-stands) · [What's next](#whats-next) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Documentation](#documentation)

## Vision

Agent Chancery exists so that a calling agent can organize agents from different providers to get your work done, without you having to manage the handoff.

- You stay in the conversation you started. You discuss, assign work and review results as if you were using that one agent. You can name the agent that does the work or leave the choice to the caller, which decides when to bring in an outside agent by the same rules it uses for its own subagents.
- Every agent works natively, with its own program, permissions and configuration. Agent Chancery absorbs the differences in subscriptions, authentication, context, tools, messages and task lifecycles, so they don't become a new workflow for you to learn.
- No single caller is special. Codex, Claude Code, Kimi Code and DeepSeek Harness can all call it.
- The end state is one entry point, several native executors and clear capability boundaries, not a team assembled for every request.

## Where it stands

v0.2.4 passed real-machine acceptance on macOS for these five combinations:

| Caller | Delegates |
| --- | --- |
| Claude Code | Kimi Code, DeepSeek Harness, Codex |
| Codex desktop | Kimi Code, DeepSeek Harness |

Kimi Code and DeepSeek Harness can also connect as callers. See the [setup guide](docs/usage.md#安装与配置).

In these combinations you can:

- dispatch tasks, wait for several at once, read complete answers page by page, and send follow-ups in the original native session;
- answer the native agent's approvals and questions from the calling chat, and receive completion and pending-request reminders in Claude Code and Codex desktop through hooks;
- read earlier answers and files from the task workspace, and export token usage that is collected for every turn.

Agent Chancery rejects same-provider delegation, such as Codex delegating to Codex. The caller's built-in subagents handle that.

## What's next

v0.2.4 works, but you still drive both setup and delegation: you configure it by hand from the docs, and you tell the caller which agent to hand a task to. v0.2.5 hands both jobs to the agents.

- Setup goes to your agent. A new user with this Git repository can ask the agent they already use to install Agent Chancery, connect the agents installed on the machine, and confirm that delegation works. You only handle the steps that need you in person, such as signing in and trusting hooks.
- The decision to delegate goes to the caller. The caller should know outside agents the way it knows its own subagents: which ones are available on this machine, what each is good at, what limits it has, and which tasks are worth handing off. Then you just describe the task. The caller decides whether to delegate and to whom, and you can still name an agent yourself.
- The agent list comes from CC Switch. Setup and delegation both start from knowing which agents are on this machine and which profile each one is signed in with. We recommend managing them with CC Switch. Agent Chancery reads that list directly, so you don't configure anything twice. Without CC Switch, Agent Chancery detects the agents itself, or you can configure them by hand.

## Quick start

### 1. Install from source

You need Python 3.11+ and `uv`. Install and sign in to the native agent you want to delegate to. This example uses Kimi Code.

```sh
git clone --branch v0.2.4 https://github.com/MagicGeek2/agent-chancery.git
cd agent-chancery
uv sync --locked --no-dev
.venv/bin/chancery --help
```

You can also download the v0.2.4 source archive, extract it, and run the last two commands in the source directory.

### 2. Connect Codex or Claude Code

Run the command for your host from the same directory. For a fresh installation, the examples use `~/.agent-chancery` as the private state directory.

#### Codex

```sh
.venv/bin/chancery config --client codex \
  --command "$(pwd -P)/.venv/bin/chancery" \
  --state-dir "$HOME/.agent-chancery"
```

Merge the generated `[mcp_servers.agent_chancery]` table into `.codex/config.toml` in the project where you want to use it.

#### Claude Code

```sh
.venv/bin/chancery config --client claude \
  --command "$(pwd -P)/.venv/bin/chancery" \
  --state-dir "$HOME/.agent-chancery"
```

Merge the generated `mcpServers.agent_chancery` entry into `.mcp.json` in that project.

### 3. Delegate your first task

Reload the host and open a chat in a project that contains a `README.md`. Ask your agent to check for Kimi Code with the `agent_chancery` server's `info()` tool, then try this prompt.

> Use Agent Chancery to ask Kimi Code to read this project's `README.md` and summarize it in one sentence. Wait for the result and bring it back here.

The calling agent sends the task, waits for that run and retrieves its answer. [Delegation and results](docs/usage.md#委派与读取结果)

## How it works

```text
Caller: Codex, Claude Code, Kimi Code, DeepSeek Harness
   │  MCP tools: dispatch, wait, result, ...
   ▼
chancery serve ── private state directory: tasks, turns, answers, usage
   │  native interface
   ▼
Delegate: kimi, dsh, codex (your own programs, homes, sign-ins and permission settings)
```

Each host starts its own `chancery serve`, and several servers can share one state directory. Agent Chancery opens native sessions with the delegate's own program and configuration. Task records stay in the state directory, so earlier answers remain readable after the host restarts.

## Documentation

The detailed guides are in Chinese.

- Install from a wheel, set native executable paths, or configure another caller. [Installation and configuration](docs/usage.md#安装与配置) · [Kimi Code as a caller](docs/usage.md#kimi-code-调用方)
- Work with approvals and reminders, maintain state, and read usage reports. [Usage guide](docs/usage.md)
- Check upgrade steps, known limits, and acceptance details for each combination. [v0.2.4 release notes](docs/releases/v0.2.4.md) · [All release notes](docs/releases/)
- Give the calling agent detailed operating instructions. [Agent Chancery skill](.agents/skills/agent-chancery/SKILL.md)
- Develop and test the project. [Development guide](docs/development.md)

## License

[MIT](LICENSE)

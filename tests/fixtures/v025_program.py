"""Synthetic native CLIs used by the inventory and setup contracts."""

import json
import os
from pathlib import Path
import signal
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer


SENTINEL = "sk-offline-v025-7a2a4876d1c1"
VERSIONS = {
    "claude": "2.1.332 (Claude Code)", "codex": "codex-cli 0.172.0",
    "dsh": "dsh 0.2.2-rc.5", "kimi": "kimi 2.8.0", "zstd": "*** Zstandard CLI v1.5.7 ***",
}


def log(program, args):
    with Path(os.environ["CHANCERY_V025_PROBE_LOG"]).open("a", encoding="utf-8") as file:
        row = {"program": program, "argv": args, "pid": os.getpid()}
        if program == "kimi" and args == ["acp"]:
            row["fixture_home"] = os.environ.get("KIMI_CODE_HOME")
        file.write(json.dumps(row) + "\n")


def kimi_web(args):
    host = args[args.index("--host") + 1]
    port = int(args[args.index("--port") + 1])
    assert host == "127.0.0.1"
    status = os.environ.get("CHANCERY_V025_KIMI_STATUS", "authenticated")
    managed = None if status == "absent" else {"status": status, "name": "offline-managed"}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            log("kimi-http", [self.path])
            if self.path != "/api/v1/auth" or self.headers.get("Authorization") != f"Bearer {SENTINEL}":
                self.send_error(404)
                return
            body = json.dumps({"code": 0, "data": {
                "managed_provider": managed, "models_ready": status == "authenticated", "token": SENTINEL,
            }, "msg": ""}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with HTTPServer((host, port), Handler) as server:
        origin = f"http://{host}:{server.server_port}"
        print(json.dumps({"type": "ready", "origin": origin, "port": server.server_port,
                          "ws_url": f"ws://{host}:{server.server_port}/ws", "token": SENTINEL,
                          "kimi_agent_protocol_version": "1"}), flush=True)
        server.serve_forever()


def claude_mcp_add(args):
    options, command = args[args.index("add") + 1:args.index("--")], args[args.index("--") + 1:]
    assert options[options.index("--scope") + 1] == "project"
    env = dict(options[i + 1].split("=", 1) for i, arg in enumerate(options) if arg in {"--env", "-e"})
    option_positions = {i for i, arg in enumerate(options) if arg.startswith("-")}
    [name] = [arg for i, arg in enumerate(options) if i not in option_positions and i - 1 not in option_positions]
    path = Path(".mcp.json")
    project = json.loads(path.read_text()) if path.exists() else {"mcpServers": {}}
    if name in project["mcpServers"]:
        print("MCP server already exists", file=sys.stderr)
        return 1
    project["mcpServers"][name] = {"type": "stdio", "command": command[0], "args": command[1:], "env": env}
    path.write_text(json.dumps(project), encoding="utf-8")
    return 0


def main():
    program, *args = sys.argv
    program = Path(program).name
    log(program, args)
    if args == ["--version"]:
        print(VERSIONS[program])
    elif program == "codex" and args == ["login", "status"]:
        mode = os.environ.get("CHANCERY_V025_CODEX_AUTH", "configured")
        if mode == "configured":
            print(f"Logged in using an API key - {SENTINEL}", file=sys.stderr)
        elif mode == "logged_out":
            print("Not logged in", file=sys.stderr)
            return 1
        elif mode == "timeout":
            signal.pause()
        else:
            print("Logged in using ChatGPT", file=sys.stderr)
    elif program == "claude" and args == ["auth", "status", "--json"]:
        print(json.dumps({"loggedIn": True, "authMethod": "claude.ai", "email": "offline@example.invalid",
                          "token": SENTINEL}))
    elif program == "kimi" and args and args[0] == "web":
        kimi_web(args)
    elif program == "claude" and args[:2] == ["mcp", "add"]:
        return claude_mcp_add(args)
    elif program in {"codex", "kimi", "dsh"} and args[:1] in [["app-server"], ["acp"], ["--profile"]]:
        if program == "codex" and os.environ.get("CHANCERY_V025_CODEX_REJECT_APP_SERVER") == "1":
            return 17
        peers = Path(os.environ["CHANCERY_V025_PEERS"])
        os.execv(sys.executable, [sys.executable, "-S", str(peers / program), *args])
    else:
        print(f"Unexpected synthetic {program} command: {args}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

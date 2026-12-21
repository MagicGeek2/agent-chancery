"""Run a test driver's native protocol steps through a real stdio connection."""

from __future__ import annotations

import json
import os
import selectors
import sys
import time
from collections import deque
from hashlib import sha256
from pathlib import Path

from control import POLL_SECONDS, ROOT_ENV, _name, connection_paths


PROVIDERS = {
    "kimi": ("kimi 2.6.3", ["acp"]),
    "dsh": ("dsh 0.2.2-rc.1", ["--profile", "acp"]),
    "agy": ("1.5.18", ["acp", "--stdio"]),
    "codex": ("codex-cli 0.171.0", ["app-server", "--listen", "stdio://"]),
}
OPERATIONS = {"recv", "send", "gate", "mark", "hold_ms", "raw", "raw_hex", "stderr",
              "close_stdout", "exit", "configure", "respond_to"}


class ScriptError(Exception):
    pass


def rpc_id(value):
    if type(value) not in (int, str):
        raise ScriptError(f"expected an integer or string RPC ID, got {value!r}")
    return value


def matches(expected, actual, *, exact):
    if type(expected) is not type(actual):
        return False
    if isinstance(expected, dict):
        return (not exact or expected.keys() == actual.keys()) and all(
            key in actual and matches(value, actual[key], exact=exact) for key, value in expected.items()
        )
    if isinstance(expected, list):
        return len(expected) == len(actual) and all(
            matches(left, right, exact=exact) for left, right in zip(expected, actual)
        )
    return expected == actual


class CodexThreads:
    """Keep thread/read in sync with the settings acknowledged by the script."""

    def __init__(self):
        self.threads = {}
        self.requests = {}

    def requested(self, message):
        if (type(message.get("id")) in (int, str) and isinstance(method := message.get("method"), str) and method in {
            "thread/start", "thread/resume", "thread/read", "thread/settings/update", "turn/start",
        }):
            self.requests[message["id"]] = message

    def sent(self, message):
        if "method" in message:
            params = message.get("params") or {}
            if not isinstance(params, dict) or not isinstance(params.get("threadId"), str):
                return
            if (thread := self.threads.get(params["threadId"])) is None:
                return
            if message["method"] == "thread/settings/updated" and isinstance(settings := params.get("threadSettings"), dict):
                self.apply(thread, settings)
            elif message["method"] == "thread/status/changed" and isinstance(status := params.get("status"), dict):
                thread["status"] = status
            return
        if type(message.get("id")) not in (int, str):
            return
        request = self.requests.pop(message["id"], None)
        if request is None or "error" in message or not isinstance(result := message.get("result"), dict):
            return
        method = request["method"]
        params = request.get("params") or {}
        if not isinstance(params, dict):
            return
        if method in {"thread/start", "thread/resume", "thread/read"}:
            thread = result.get("thread")
            if not isinstance(thread, dict) or not isinstance(thread.get("id"), str):
                return
            if method != "thread/start" and params.get("threadId") != thread["id"]:
                return
            settings = {key: result[key] for key in ("model", "reasoningEffort") if key in result}
            self.threads[thread["id"]] = thread | settings
        elif isinstance(thread_id := params.get("threadId"), str) and (thread := self.threads.get(thread_id)) is not None:
            self.apply(thread, params)

    @staticmethod
    def apply(thread, settings):
        if isinstance(model := settings.get("model"), str):
            thread["model"] = model
        if "effort" in settings and (isinstance(settings["effort"], str) or settings["effort"] is None):
            thread["reasoningEffort"] = settings["effort"]

    def reply(self, message):
        method = message.get("method")
        if method == "account/rateLimits/read":
            return {"error": {"code": -32601, "message": "Method not found"}}
        params = message.get("params")
        if not isinstance(params, dict) or not isinstance(thread_id := params.get("threadId"), str):
            return None
        if (thread := self.threads.get(thread_id)) is None:
            return None
        if method == "thread/archive":
            return {"error": {"code": -32601, "message": "Method not found"}}
        if method == "thread/read" and params.get("includeTurns") is False:
            return {"result": {"thread": {**thread, "turns": []}}}
        # Legacy scripts set the model and effort on turn/start. The managed
        # writer now sets and reads back those same fields before turn/start.
        if method == "thread/settings/update":
            settings = {key: value for key, value in params.items() if key != "threadId"}
            if settings and settings.keys() <= {"model", "effort"} and all(
                isinstance(value, str) and value for value in settings.values()
            ):
                return {"result": {}}
        return None


class Peer:
    def __init__(self, ledger, selector, gates, *, jsonrpc):
        self.ledger = ledger
        self.selector = selector
        self.selector.register(sys.stdin.fileno(), selectors.EVENT_READ)
        self.gates = gates
        self.pending = deque()
        self.buffer = bytearray()
        self.ids = {}
        self.parameters = {}
        self.envelope = {"jsonrpc": "2.0"} if jsonrpc else {}
        self.codex = None if jsonrpc else CodexThreads()
        self.scripted_methods = deque()
        self.responders = []
        self.seq = 0
        self.closed = False
        self.step_index = None

    def record(self, event, **fields):
        self.seq += 1
        row = {"event": event, "seq": self.seq, "monotonic_ns": time.monotonic_ns(), **fields}
        self.ledger.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")

    def read_ready(self, timeout):
        if self.closed or not self.selector.select(timeout):
            return False
        data = os.read(sys.stdin.fileno(), 65536)
        if not data:
            self.closed = True
            self.selector.unregister(sys.stdin.fileno())
            if self.buffer:
                self.record("recv_raw", data=self.buffer.decode("utf-8", errors="backslashreplace"))
                raise ScriptError("incomplete native input line at EOF")
            self.record("eof")
            return False
        lines = (self.buffer + data).split(b"\n")
        self.buffer = lines.pop()
        for line in lines:
            try:
                message = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                self.record("recv_raw", data=line.decode("utf-8", errors="backslashreplace") + "\n")
                raise ScriptError("invalid native input JSON line") from error
            if not isinstance(message, dict):
                self.record("recv_raw", data=line.decode("utf-8") + "\n")
                raise ScriptError("native input line is not an object")
            self.record("recv", message=message)
            if self.codex is not None:
                self.codex.requested(message)
            self.pending.append(message)
        return True

    def next_message(self):
        while True:
            if self.pending:
                message = self.pending.popleft()
                if not self.respond(message):
                    return message
            elif self.closed:
                return None
            else:
                self.read_ready(None)

    def respond(self, message):
        for rule in reversed(self.responders):
            expected = self.envelope | rule["recv"]
            if self.accepts(rule, expected, message):
                self.send(rule, response_id=rpc_id(message.get("id")))
                return True
        # The scripted requests and responders still control fault injection.
        # Only fill the settings traffic absent from older Codex scripts.
        if (self.codex is not None and (not self.scripted_methods or self.scripted_methods[0] != message.get("method"))
                and type(message.get("id")) in (int, str) and (reply := self.codex.reply(message)) is not None):
            self.send({"send": reply}, response_id=message["id"])
            return True
        return False

    def respond_to_pending(self):
        if self.responders or self.codex is not None:
            self.pending = deque(message for message in self.pending if not self.respond(message))

    def wait_gate(self, gate):
        marker = self.gates / _name(gate)
        self.record("gate_waiting", gate=gate)
        while not marker.exists() and not self.closed:
            self.read_ready(POLL_SECONDS)
            self.respond_to_pending()
        # Include input already available at release in the observed gate prefix.
        while self.read_ready(0):
            pass
        self.respond_to_pending()
        if self.closed and not marker.exists():
            raise ScriptError(f"input closed while waiting for gate {gate!r}")
        self.record("gate_open", gate=gate, pending_frames=len(self.pending), pending_bytes=len(self.buffer))

    def hold(self, milliseconds):
        deadline = time.monotonic() + milliseconds / 1000
        self.record("hold_waiting", milliseconds=milliseconds)
        while (remaining := deadline - time.monotonic()) > 0 and not self.closed:
            self.read_ready(remaining)
            self.respond_to_pending()
        if self.closed:
            raise ScriptError("input closed during timed hold")
        self.record("hold_done", milliseconds=milliseconds)

    def bind(self, label, value):
        if label in self.ids:
            raise ScriptError(f"RPC binding already exists: {label!r}")
        self.ids[label] = rpc_id(value)

    @staticmethod
    def accepts(step, expected, message):
        if ("jsonrpc" in message) != ("jsonrpc" in expected):
            return False
        params = message.get("params", {})
        return matches(expected, message, exact=step.get("exact", False)) and all(
            key not in params for key in step.get("params_absent", ())
        )

    def receive(self, step):
        actual = self.next_message()
        if actual is None:
            raise ScriptError(f"input closed before scripted receive: {step['recv']!r}")
        expected = self.envelope | step["recv"]
        if "capture_id" in step:
            self.bind(step["capture_id"], actual.get("id"))
            expected["id"] = self.ids[step["capture_id"]]
        if "reply_to" in step:
            expected["id"] = self.ids[step["reply_to"]]
        if not self.accepts(step, expected, actual):
            self.record("unexpected", expected=expected, message=actual)
            raise ScriptError("native input did not match the scripted step")
        for field, label in step.get("capture_params", {}).items():
            value = actual.get("params", {}).get(field)
            if not isinstance(value, str) or not value or label in self.parameters:
                raise ScriptError(f"could not capture native string parameter {field!r} as {label!r}")
            self.parameters[label] = value

    def substitute_parameters(self, value):
        if isinstance(value, dict):
            if value.keys() == {"$peer_parameter"}:
                label = value["$peer_parameter"]
                try:
                    return self.parameters[label]
                except KeyError as error:
                    raise ScriptError(f"no native parameter was captured as {label!r}") from error
            return {key: self.substitute_parameters(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self.substitute_parameters(item) for item in value]
        return value

    def send(self, step, *, response_id=None):
        message = self.envelope | self.substitute_parameters(step["send"])
        if response_id is not None:
            message["id"] = response_id
        if "reply_to" in step:
            message["id"] = self.ids[step["reply_to"]]
        if "capture_id" in step:
            self.bind(step["capture_id"], message.get("id"))
        wire = json.dumps(message, ensure_ascii=False, separators=(",", ":")) + "\n"
        self.write(wire.encode("utf-8"))
        self.record("send", message=message, **({"source": step["source"]} if "source" in step else {}))
        if self.codex is not None:
            self.codex.sent(message)
        if fault := step.get("fault"):
            self.record("fault_hit", fault=fault, rpc_id=message.get("id"))

    @staticmethod
    def write(data):
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()

    def configure(self, config):
        options = config["options"]
        while (request := self.next_message()) is not None:
            if request.get("method") != "session/set_config_option":
                self.pending.appendleft(request)
                return
            rpc = rpc_id(request.get("id"))
            params = request.get("params", {})
            if request.get("jsonrpc") != "2.0" or params.get("sessionId") != config["session_id"]:
                raise ScriptError(f"configuration request belongs to the wrong connection: {request!r}")
            option = next((item for item in options if item["id"] == params.get("configId")), None)
            value = params.get("value")
            if not option or value not in choice_values(option["options"]):
                self.send({"send": {"id": rpc, "error": {"code": -32602, "message": "Unknown config option or value"}}})
            else:
                option["currentValue"] = value
                self.send({"send": {"id": rpc, "result": {"configOptions": options}}})

    def run(self, steps):
        self.scripted_methods.extend(step["recv"].get("method") for step in steps if "recv" in step)
        for index, step in enumerate(steps):
            self.step_index = index
            keys = OPERATIONS.intersection(step)
            if len(keys) != 1:
                raise ScriptError(f"each step needs one operation: {step!r}")
            operation = keys.pop()
            if operation == "recv":
                self.receive(step)
                self.scripted_methods.popleft()
            elif operation == "send":
                self.send(step)
            elif operation == "gate":
                if fault := step.get("fault"):
                    self.record("fault_hit", fault=fault, gate=step["gate"])
                self.wait_gate(step["gate"])
            elif operation == "mark":
                self.record("mark", name=step["mark"])
            elif operation == "hold_ms":
                self.hold(step["hold_ms"])
            elif operation == "raw":
                self.write(step["raw"].encode("utf-8"))
                self.record("raw", data=step["raw"])
            elif operation == "raw_hex":
                self.write(bytes.fromhex(step["raw_hex"]))
                self.record("raw", hex=step["raw_hex"])
            elif operation == "stderr":
                sys.stderr.write(step["stderr"])
                sys.stderr.flush()
                self.record("stderr", data=step["stderr"])
            elif operation == "close_stdout":
                fd = sys.stdout.fileno()
                sys.stdout.close()
                os.close(fd)
                self.record("stdout_closed")
            elif operation == "configure":
                self.configure(step["configure"])
            elif operation == "respond_to":
                rule = step["respond_to"]
                if "method" not in rule["recv"] or not {"result", "error"}.intersection(rule["send"]):
                    raise ScriptError("respond_to needs a request method and a corresponding result or error")
                self.responders.append(rule | ({"fault": step["fault"]} if "fault" in step else {}))
            elif operation == "exit":
                if fault := step.get("fault"):
                    self.record("fault_hit", fault=fault, code=step["exit"])
                return step["exit"]
            if operation not in {"send", "respond_to", "gate"} and (fault := step.get("fault")):
                self.record("fault_hit", fault=fault, step=operation)

        self.record("done")
        unexpected = False
        while (message := self.next_message()) is not None:
            self.record("unexpected", message=message, reason="script already finished")
            unexpected = True
        return 1 if unexpected else 0


def choice_values(options):
    for option in options:
        if "options" in option:
            yield from choice_values(option["options"])
        else:
            yield option["value"]


def claim(root, provider):
    (root / provider).mkdir(parents=True, exist_ok=True)
    connection = 1
    while True:
        plan, run = connection_paths(root, provider, connection)
        try:
            run.mkdir()
        except FileExistsError:
            connection += 1
        else:
            return connection, plan, run


def codex_home_snapshot(root):
    home = Path(os.environ.get("CODEX_HOME") or Path(os.environ["HOME"]) / ".codex").resolve()
    files = {}
    for name in ("config.toml", "hooks.json"):
        path = (home / name).resolve()
        if path.is_relative_to(root.resolve().parent) and path.is_file():
            files[name] = sha256(path.read_bytes()).hexdigest()
    return {"home": str(home), "files": files}


def main(provider, *, peer_factory=None):
    version, server_args = PROVIDERS[provider]
    argv = sys.argv[1:]
    if argv in (["--version"], ["-V"]):
        if provider == "codex" and (fixture_version := os.environ.get("CHANCERY_PEER_CODEX_VERSION")):
            version = f"codex-cli {fixture_version}"
        print(version)
        return 0
    if argv in (["--help"], ["-h"], [*server_args, "--help"]):
        print(f"Usage: {provider} {' '.join(server_args)}")
        return 0
    extra = argv[len(server_args):]
    codex_without_nested_mcp = (provider == "codex" and argv[:len(server_args)] == server_args
                                and len(extra) % 2 == 0 and all(
        flag == "-c" and value.startswith("mcp_servers.") and value.endswith(".enabled=false")
        for flag, value in zip(extra[::2], extra[1::2])
    ))
    if argv != server_args and not codex_without_nested_mcp:
        print(f"{provider} test peer expected {' '.join(server_args)}, got {argv!r}", file=sys.stderr)
        return 2
    if ROOT_ENV not in os.environ:
        print(f"{ROOT_ENV} must point to an isolated test control directory", file=sys.stderr)
        return 2

    root = Path(os.environ[ROOT_ENV])
    connection, plan, run = claim(root, provider)
    gates = run.parent / f"{connection}-gates"
    factory = Peer if peer_factory is None else peer_factory
    with (run / "ledger.jsonl").open("w", encoding="utf-8", buffering=1) as ledger, selectors.DefaultSelector() as selector:
        peer = factory(ledger, selector, gates, jsonrpc=provider != "codex")
        diagnostic = None
        try:
            peer.record("start", provider=provider, connection=connection, pid=os.getpid(), argv=argv, cwd=os.getcwd())
            if provider == "codex" and os.environ.get("CHANCERY_PEER_WITNESS_CODEX_HOME") == "1":
                peer.record("codex_home", **codex_home_snapshot(root))
            steps = json.loads(plan.read_text(encoding="utf-8"))
            code = peer.run(steps)
        except (ScriptError, OSError, KeyError, ValueError, TypeError) as error:
            peer.record("error", step=peer.step_index, detail=str(error))
            code = 1
            diagnostic = f"{provider} peer connection {connection}, step {peer.step_index}: {error}"
        peer.record("exit", code=code)
        if diagnostic is not None:
            try:
                os.write(sys.stderr.fileno(), (diagnostic + "\n").encode("utf-8", "backslashreplace"))
            except OSError:
                pass
        return code

"""Synthetic ACP stdio peer. All prompt actions are protocol data."""

import json
from pathlib import Path
import sys

MARKER = "CHANCERY_BENCH "
PERMISSION_COMMAND = "printf 'offline permission sample'"
PERMISSION_OPTION = "approve_once"
OPTIONS = [
    {"optionId": PERMISSION_OPTION, "kind": "allow_once", "name": "Approve once"},
    {"optionId": "approve_always", "kind": "allow_always", "name": "Approve for this session"},
    {"optionId": "reject", "kind": "reject_once", "name": "Reject"},
]


def answer(size):
    phrase = "Offline answer, section 0123456789. "
    return (phrase * (size // len(phrase) + 1))[:size]


def chunks(size, count):
    text = answer(size)
    count = min(size, count)
    for index in range(count):
        yield text[index * size // count:(index + 1) * size // count]


def partition(events, provider):
    # Match the daily mix of answer chunks, thoughts, tool calls and updates.
    ratios = (61, 381, 3, 555) if provider == "kimi" else (11, 215, 232, 232)
    return [events * ratio // 1000 for ratio in ratios]


class Peer:
    def __init__(self, provider):
        self.provider = provider
        self.session = "bench-session-" + Path.cwd().name
        self.config = [
            {"id": key, "currentValue": value, "options": [{"name": value, "value": value}]}
            for key, value in [("mode", "default"), ("model", "offline"), ("reasoning_effort", "high")]
        ]
        self.prompt_id = None

    @staticmethod
    def send(value):
        print(json.dumps({"jsonrpc": "2.0", **value}, ensure_ascii=False,
                         separators=(",", ":")), flush=True)

    def response(self, identity, result):
        self.send({"id": identity, "result": result})

    def update(self, update_type, **value):
        self.send({"method": "session/update", "params": {"sessionId": self.session,
                   "update": {"sessionUpdate": update_type, **value}}})

    def message(self, text, kind="agent_message_chunk"):
        self.update(kind, content={"type": "text", "text": text})

    def complete(self, reason="end_turn"):
        self.response(self.prompt_id, {"stopReason": reason})
        self.prompt_id = None

    def bulk(self, case, events, size):
        messages, thoughts, calls, updates = partition(events, self.provider)
        messages, calls = max(messages, 1), max(calls, 1)
        remainder = events - messages - thoughts - calls - updates
        if self.provider == "kimi":
            updates += remainder
            remainder = 0
        for index in range(thoughts):
            self.message(f"Synthetic progress {index:05d}", "agent_thought_chunk")
        for tool in range(calls):
            identity = f"tool-{case}-{tool}"
            self.update("tool_call", toolCallId=identity, title="Offline operation",
                        kind="other", status="in_progress")
            for index in range(tool * updates // calls, (tool + 1) * updates // calls):
                self.update("tool_call_update", toolCallId=identity, status="in_progress",
                            rawInput={"step": index, "range": f"{index:05d}"})
        for index in range(remainder):
            self.update("usage_update", used=index, size=64000)
        for text in chunks(size, messages):
            self.message(text)
        self.complete()

    def ask_permission(self, case):
        identity = "permission-tool-" + case
        scope = {"command": PERMISSION_COMMAND, "cwd": str(Path.cwd()), "timeout": 60}
        encoded = json.dumps(scope)
        self.update("tool_call", toolCallId=identity, title="Bash", kind="execute", status="pending",
                    content=[{"type": "content", "content": {"type": "text", "text": ""}}])
        for index in range(1, 13):
            self.update("tool_call_update", toolCallId=identity, title="Bash", kind="execute",
                        content=[{"type": "content",
                                  "content": {"type": "text", "text": encoded[:index * len(encoded) // 12]}}])
        self.send({"id": "permission-" + case, "method": "session/request_permission", "params": {
            "sessionId": self.session, "options": OPTIONS,
            "toolCall": {"toolCallId": identity, "title": "Bash", "content": [
                {"type": "content", "content": {"type": "text",
                 "text": "Requesting approval to Running: " + PERMISSION_COMMAND}}]}}})

    def handle(self, frame):
        method = frame.get("method")
        identity, params = frame.get("id"), frame.get("params", {})
        if method == "initialize":
            name = "Kimi Code CLI" if self.provider == "kimi" else "offline DSH ACP"
            self.response(identity, {"protocolVersion": 1, "agentInfo": {"name": name, "version": "2.6.1"},
                                      "agentCapabilities": {"loadSession": True,
                                                            "sessionCapabilities": {"resume": {}}}})
        elif method in {"session/new", "session/load", "session/resume"}:
            if method != "session/new" and params["sessionId"] != self.session:
                raise ValueError("offline native session mismatch")
            self.response(identity, {"sessionId": self.session, "configOptions": self.config})
        elif method == "session/set_config_option":
            setting = next(option for option in self.config if option["id"] == params["configId"])
            setting["currentValue"] = params["value"]
            self.response(identity, {"configOptions": self.config})
        elif method == "session/prompt":
            self.prompt_id = identity
            joined = "\n".join(item.get("text", "") for item in params["prompt"])
            scenario = json.JSONDecoder().raw_decode(joined.split(MARKER, 1)[1])[0]
            mode = scenario["mode"]
            if mode == "bulk":
                self.bulk(scenario["case"], scenario["events"], scenario["size"])
            elif mode == "permission":
                self.ask_permission(scenario["case"])
            elif mode == "current":
                for text in chunks(scenario["size"], scenario["chunks"]):
                    self.message(text)
            elif mode == "hold" and not scenario.get("quiet"):
                self.message("Offline control prompt is running.")
            elif mode == "hold":
                pass
            else:
                raise ValueError("unknown offline prompt")
        elif method == "session/cancel":
            self.complete("cancelled")
        elif method == "session/close":
            self.response(identity, {})
        elif method is None and isinstance(identity, str) and identity.startswith("permission-"):
            option = frame["result"]["outcome"]["optionId"]
            self.message("Offline permission selected " + option)
            self.complete()


if __name__ == "__main__":
    peer = Peer(sys.argv[1])
    if "--version" in sys.argv:
        print("offline ACP 1")
    else:
        for line in sys.stdin:
            peer.handle(json.loads(line))

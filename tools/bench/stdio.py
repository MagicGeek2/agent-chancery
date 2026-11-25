"""Small JSON-RPC client that can keep more than one MCP call in flight."""

import json
import os
import queue
import signal
import subprocess
import threading
import time

SHUTDOWN_TIMEOUT_S = 150


class Client:
    def __init__(self, command, cwd, environment, log, adapter):
        self.adapter = adapter
        self.frames = queue.Queue()
        self.received = {}
        self.sent = {}
        self.tool_routes = {}
        self.samples = []
        self.serial = 0
        self.spawn_ns = time.monotonic_ns()
        with log.open("wb") as stderr:
            self.process = subprocess.Popen(command, cwd=cwd, env=environment, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=stderr, start_new_session=True)
        self.reader = threading.Thread(target=self.read_frames, daemon=True)
        self.reader.start()

    def read_frames(self):
        try:
            for raw in self.process.stdout:
                self.frames.put((time.monotonic_ns(), raw))
        finally:
            self.frames.put(None)

    def write(self, frame):
        stamp = time.monotonic_ns()
        self.process.stdin.write(json.dumps({"jsonrpc": "2.0", **frame}, separators=(",", ":")).encode() + b"\n")
        self.process.stdin.flush()
        return stamp

    def send(self, method, params):
        self.serial += 1
        self.sent[self.serial] = self.write({"id": self.serial, "method": method, "params": params})
        return self.serial

    def receive(self, rpc, *, timeout=300):
        deadline = time.monotonic() + timeout
        while rpc not in self.received:
            try:
                item = self.frames.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                raise TimeoutError(f"MCP reply {rpc} timed out") from None
            if item is None:
                raise EOFError(f"MCP closed before responding to {rpc}")
            arrived, raw = item
            frame = json.loads(raw)
            identity = frame.get("id")
            if identity is not None:
                if identity not in self.sent or identity in self.received:
                    raise ValueError("unexpected JSON-RPC response identity")
                self.received[identity] = (arrived, raw, frame)
        arrived, raw, frame = self.received.pop(rpc)
        wall = arrived - self.sent.pop(rpc)
        if "error" in frame:
            raise RuntimeError(f"MCP error at {rpc}: {frame['error']}")
        return frame["result"], raw, wall, arrived

    def discover(self):
        init = self.send("initialize", {"protocolVersion": "2024-11-05", "capabilities": {},
            "clientInfo": {"name": "offline-benchmark", "version": "1"}})
        init_sent = self.sent[init]
        metadata, _, init_wall, _ = self.receive(init)
        self.write({"method": "notifications/initialized", "params": {}})
        tools, raw, list_wall, ready = self.receive(self.send("tools/list", {}))
        instructions = len(metadata["instructions"].encode("utf-8"))
        return {"server": metadata["serverInfo"], "tools": [tool["name"] for tool in tools["tools"]],
                "tools_list_frame_bytes": len(raw), "instructions_bytes": instructions,
                "initialize_ns": init_wall, "tools_list_ns": list_wall,
                "initialize_to_tools_list_ns": ready - init_sent, "spawn_to_tools_list_ns": ready - self.spawn_ns}

    def send_tool(self, name, provider, **args):
        rpc = self.send("tools/call", {"name": name, "arguments": self.adapter.args(name, provider, args)})
        self.tool_routes[rpc] = (name, provider)
        return rpc

    def receive_tool(self, rpc, *, label=None, condition=None, intentional_wait=0, timeout=300):
        response, raw, wall, arrived = self.receive(rpc, timeout=timeout)
        name, provider = self.tool_routes.pop(rpc)
        self.last_reply_ns = arrived
        sample = None
        if label is not None:
            sample = {"rpc": rpc, "label": label, "condition": condition, "response_bytes": len(raw),
                      "client_ns": wall, "client_sent_ns": arrived - wall, "client_reply_ns": arrived,
                      "intentional_wait_ns": round(intentional_wait * 1e9)}
            self.samples.append(sample)
        try:
            value = self.adapter.unwrap(name, provider, response)
        except RuntimeError as error:
            if sample is not None:
                sample["tool_error"] = True
            raise RuntimeError(f"MCP tool request {rpc}: {error}") from error
        return value

    def tool(self, name, provider, **args):
        return self.receive_tool(self.send_tool(name, provider, **args))

    def measure(self, label, condition, name, provider, **args):
        return self.receive_tool(self.send_tool(name, provider, **args), label=label, condition=condition)

    def close(self):
        started = time.monotonic_ns()
        try:
            self.process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            code = self.process.wait(timeout=SHUTDOWN_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(self.process.pid, signal.SIGKILL)
            except PermissionError:
                self.process.kill()
            except ProcessLookupError:
                pass
            self.process.wait()
            raise
        finally:
            self.reader.join(timeout=3)
            self.process.stdout.close()
        if code:
            raise RuntimeError(f"MCP exited with code {code}")
        if self.sent:
            raise RuntimeError("unconsumed MCP requests at shutdown")
        return started, time.monotonic_ns()

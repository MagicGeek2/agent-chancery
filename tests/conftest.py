"""Run the installed command and its offline children in a fresh project and home."""

import json
import os
import select
import subprocess
import sys
import time
from array import array
from contextlib import ExitStack
from fcntl import ioctl
from pathlib import Path
from tempfile import mkdtemp
from termios import FIONREAD

import pytest

from peers.control import EVENT_TIMEOUT, PeerControl

TESTS = Path(__file__).resolve().parent
COMMAND = Path(sys.executable).with_name("chancery")
ANY_ID = object()
ACTIVE_LAB = pytest.StashKey()
_WRITE_METER = "CHANCERY_TEST_WRITE_METER"


@pytest.fixture(scope="session", autouse=True)
def isolated_chancery_environment():
    """Child CLIs must never inherit a running installation or a real delegation."""
    with pytest.MonkeyPatch.context() as patch:
        for key in ("CHANCERY_INSTALL_DIR", "CHANCERY_CALLEE_SUBPROCESS", "CHANCERY_DELEGATION_DEPTH",
                    "CHANCERY_DELEGATION_GRANT", "CHANCERY_NESTED_DELEGATION", "CHANCERY_PARENT_TASK_ID"):
            patch.delenv(key, raising=False)
        yield


def pytest_addoption(parser):
    parser.addoption(
        "--v024", action="append", choices=("a", "b", "integration"), default=[],
        help="select a v0.2.4 contract group (default: all groups)",
    )
    parser.addoption("--check-write-hold", action="store_true", help="SQLite hold checks are enabled by default")


@pytest.fixture(autouse=True)
def state_write_durations():
    from state_write_meter import check, install

    samples = []
    restore = install(samples=samples)
    try:
        yield samples
    finally:
        restore()
        check(samples)


@pytest.fixture(autouse=True)
def current_command_write_durations(monkeypatch, tmp_path_factory):
    """Also measure tests that invoke the candidate CLI without a Lab."""
    original = subprocess.Popen.__init__
    directory = tmp_path_factory.getbasetemp()
    checks = []

    def launch(process, args, *options, **kwargs):
        if isinstance(args, (list, tuple)) and args and isinstance(args[0], (str, Path)) and Path(args[0]) == COMMAND:
            env = kwargs["env"] if kwargs.get("env") is not None else os.environ
            if _WRITE_METER not in env:
                kwargs["env"] = _write_meter_env(directory, env, checks)
        original(process, args, *options, **kwargs)

    monkeypatch.setattr(subprocess.Popen, "__init__", launch)
    yield
    for check in checks:
        check()


def pytest_collection_modifyitems(config, items):
    enabled = set(config.getoption("--v024")) or {"a", "b", "integration"}
    deselected = [
        item for item in items
        if (marker := item.get_closest_marker("v024")) and marker.args[0] not in enabled
    ]
    if deselected:
        excluded = set(deselected)
        items[:] = [item for item in items if item not in excluded]
        config.hook.pytest_deselected(items=deselected)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_makereport(item, call):
    report = yield
    instance = item.stash.get(ACTIVE_LAB, None)
    if instance is not None and report.when in {"setup", "call"} and not report.passed:
        instance.primary_interrupted = True
        try:
            unreached = instance.unreached_faults()
        except (OSError, ValueError) as exc:
            report.sections.append(("故障注入", f"首个错误后无法读取注入见证\n{exc}"))
        else:
            if unreached:
                report.sections.append(("故障注入", "首个错误或跳过时未到达\n" + "\n".join(unreached)))
    return report


class WireClosed(AssertionError):
    pass


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"


class Mcp:
    def __init__(self, process, stderr, workspace, *, input_reader=None):
        self.process = process
        self.stderr = stderr
        self.workspace = workspace
        self.input_reader = input_reader
        self.buffer = bytearray()
        self.pending = []
        self.wire_sizes = {}
        self.raw_frames = {}
        self.next_id = 1
        self.greeting = None

    def error_output(self):
        with open(self.stderr, "rb") as stream:
            # Bound diagnostics on a live wire. Once reaped, keep the complete
            # record for assertions even if a later traceback filled the tail.
            if self.process.returncode is None:
                stream.seek(max(0, self.stderr.stat().st_size - 4000))
            return stream.read().decode("utf-8", "replace").strip()

    def start(self, name, version):
        reply = self.request("initialize", {
            "protocolVersion": version,
            "capabilities": {},
            "clientInfo": name,
        })
        assert "result" in reply, reply
        self.greeting = reply["result"]
        self.notify("notifications/initialized")

    def send(self, wire):
        pipe = self.process.stdin
        os.set_blocking(pipe.fileno(), False)
        deadline = time.monotonic() + EVENT_TIMEOUT
        remaining = memoryview(wire)
        while remaining:
            _, writable, _ = select.select([], [pipe], [], max(0, deadline - time.monotonic()))
            if not writable:
                raise TimeoutError(f"MCP stdin timed out. stderr: {self.error_output()}")
            try:
                size = os.write(pipe.fileno(), remaining)
            except BlockingIOError:
                continue
            assert size > 0
            remaining = remaining[size:]

    def unread_input(self):
        assert self.input_reader is not None
        assert self.process.poll() is None, self.error_output()
        count = array("i", [0])
        ioctl(self.input_reader.fileno(), FIONREAD, count, True)
        return count[0]

    def notify(self, method, params=None):
        self._send_message(method, params=params)

    def _send_message(self, method, *, params=None, rpc_id=ANY_ID):
        frame = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            frame["params"] = params
        if rpc_id is not ANY_ID:
            frame["id"] = rpc_id
        self.send(encode(frame))

    def begin(self, method, params=None, *, rpc_id=ANY_ID):
        if rpc_id is ANY_ID:
            rpc_id = f"mcp-{self.next_id}"
            self.next_id += 1
        self._send_message(method, params=params, rpc_id=rpc_id)
        return rpc_id

    def request(self, method, params=None, *, timeout=EVENT_TIMEOUT, rpc_id=ANY_ID):
        return self.receive(self.begin(method, params, rpc_id=rpc_id), timeout=timeout)

    def receive(self, rpc_id=ANY_ID, *, timeout=EVENT_TIMEOUT):
        def matches(reply):
            return rpc_id is ANY_ID or (
                type(reply["id"]) is type(rpc_id) and reply["id"] == rpc_id
            )

        for index, reply in enumerate(self.pending):
            if matches(reply):
                return self.pending.pop(index)

        deadline = time.monotonic() + timeout
        while True:
            reply = self._read_frame(deadline)
            if matches(reply):
                return reply
            self.pending.append(reply)

    def _read_frame(self, deadline):
        pipe = self.process.stdout
        while True:
            end = self.buffer.find(b"\n")
            if end >= 0:
                line = bytes(self.buffer[:end])
                del self.buffer[:end + 1]
                reply = json.loads(line.decode("utf-8"))
                assert reply["jsonrpc"] == "2.0" and "id" in reply, reply
                key = type(reply["id"]), reply["id"]
                self.wire_sizes[key] = len(line) + 1
                if key in self.raw_frames:
                    self.raw_frames[key] = line + b"\n"
                return reply
            readable, _, _ = select.select([pipe], [], [], max(0, deadline - time.monotonic()))
            if not readable:
                raise TimeoutError(f"MCP stdout timed out. stderr: {self.error_output()}")
            chunk = os.read(pipe.fileno(), 65536)
            if not chunk:
                assert not self.buffer, f"truncated MCP reply: {bytes(self.buffer[:160])!r}"
                raise WireClosed(
                    f"MCP stdout closed (exit={self.process.poll()}). stderr: {self.error_output()}"
                )
            self.buffer.extend(chunk)

    def begin_call(self, tool, *, meta=None, rpc_id=ANY_ID, **arguments):
        params = {"name": tool, "arguments": arguments}
        if meta is not None:
            params["_meta"] = meta
        return self.begin("tools/call", params, rpc_id=rpc_id)

    def wire_size(self, rpc_id):
        return self.wire_sizes[(type(rpc_id), rpc_id)]

    def capture_wire(self, *rpc_ids):
        self.raw_frames.update({(type(rpc_id), rpc_id): None for rpc_id in rpc_ids})

    def raw_frame(self, rpc_id):
        frame = self.raw_frames[(type(rpc_id), rpc_id)]
        assert frame is not None, rpc_id
        return frame

    def receive_call(self, rpc_id, *, timeout=EVENT_TIMEOUT):
        envelope = self.receive(rpc_id, timeout=timeout)
        assert "result" in envelope and "error" not in envelope, envelope
        result = envelope["result"]
        assert type(result["isError"]) is bool, result
        content = result["content"][0]
        assert content["type"] == "text", result
        body = json.loads(content["text"])
        assert isinstance(body, dict), body
        if result["isError"]:
            assert isinstance(body["code"], str) and isinstance(body["message"], str), body
            assert type(body["this_call_may_have_sent"]) is bool, body
        else:
            assert "this_call_may_have_sent" not in body or "code" not in body, result
        return body

    def call(self, tool, *, meta=None, timeout=EVENT_TIMEOUT, **arguments):
        return self.receive_call(self.begin_call(tool, meta=meta, **arguments), timeout=timeout)

    def dispatch(self, provider="kimi", *, key="first", instruction="offline prompt", **overrides):
        fields = {
            "provider": provider,
            "workspace": str(self.workspace),
            "instruction": instruction,
            "request_key": key,
        }
        fields.update(overrides)
        return self.call("dispatch", **fields)

    def send_eof(self):
        self.process.stdin.close()

    def close(self, *, timeout=EVENT_TIMEOUT):
        self.send_eof()
        deadline = time.monotonic() + timeout
        try:
            while True:
                self.pending.append(self._read_frame(deadline))
        except WireClosed:
            return self.process.wait(timeout=max(0.1, deadline - time.monotonic()))

    def kill(self):
        self.process.kill()
        return self.process.wait(timeout=4)


class Lab:
    def __init__(self, directory):
        self.directory = directory
        self.root = directory / "state"
        self.workspace = self.cwd = directory / "project"
        self.home = directory / "home"
        self.command = COMMAND
        self.peers = PeerControl(directory / "peers")
        self.processes = []
        self.input_readers = []
        self.checks = []
        self.fault_checks = []
        self.primary_interrupted = False
        self.measure_writes = False
        private_dirs = {
            "HOME": self.home,
            "XDG_CONFIG_HOME": self.home / ".config",
            "XDG_STATE_HOME": self.home / ".local" / "state",
            "XDG_DATA_HOME": self.home / ".local" / "share",
            "DSH_HOME": self.home / ".dsh",
            "CODEX_HOME": self.home / ".codex",
            "CLAUDE_CONFIG_DIR": self.home / ".claude",
            "TMPDIR": directory / "tmp",
        }
        for location in [*private_dirs.values(), self.workspace]:
            location.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.env = {
            **{key: str(path) for key, path in private_dirs.items()},
            "PATH": os.pathsep.join((str(COMMAND.parent), str(TESTS / "peers"), os.defpath)),
            "PYTHONUTF8": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
            "TZ": "UTC",
            "CHANCERY_PEER_ROOT": str(directory / "peers"),
        }

    def _check_command(self):
        assert self.command.is_file(), "installed chancery entry point is missing beside the pytest interpreter"

    def cli(self, *args, input=None, env=None, timeout=EVENT_TIMEOUT):
        self._check_command()
        if self.measure_writes and self.command == COMMAND:
            env = self._write_meter_env(env)
        if isinstance(input, (dict, list)):
            input = json.dumps(input, ensure_ascii=False)
        return subprocess.run(
            [self.command, *map(str, args)], input=input, encoding="utf-8",
            capture_output=True, cwd=self.cwd, env={**self.env, **(env or {})},
            timeout=timeout, check=False,
        )

    def start(self, *argv, env=None, stdin=subprocess.PIPE, stderr=subprocess.PIPE, text=False, pass_fds=()):
        if self.measure_writes and Path(argv[0]) == COMMAND:
            env = self._write_meter_env(env)
        process = subprocess.Popen(
            argv, stdin=stdin, stdout=subprocess.PIPE, stderr=stderr, bufsize=0,
            cwd=self.cwd, env={**self.env, **(env or {})}, start_new_session=True,
            text=text, encoding="utf-8" if text else None, pass_fds=pass_fds,
        )
        self.processes.append(process)
        return process

    def approve_legacy_permissions(self, *args, root=None):
        """Approve the legacy values used by a test registration in its isolated policy."""
        from argparse import ArgumentParser
        from contextlib import closing

        import tomlkit

        from chancery.policy.config import parse_policy
        from chancery.policy.store import publish_policy, read_file
        from chancery.state.generation import open_state

        parser = ArgumentParser(add_help=False, allow_abbrev=False)
        parser.add_argument("--codex-allow-permission", dest="codex", action="append", default=[])
        parser.add_argument("--kimi-permission-mode", dest="kimi")
        parser.add_argument("--dsh-permission-policy", dest="dsh")
        flags, _ = parser.parse_known_args([str(arg) for arg in args])
        modes = {"codex": flags.codex, "kimi": [flags.kimi] if flags.kimi else [],
                 "dsh": [flags.dsh] if flags.dsh else []}
        if not any(modes.values()):
            return
        with closing(open_state(root or self.root)) as state:
            current = read_file(state.root)
            policy = parse_policy(current.data)
            document = tomlkit.parse(current.data.decode())
            for provider, extras in modes.items():
                allowed = policy.permissions[provider].allowed
                approved = tuple(dict.fromkeys((*allowed, *extras)))
                if approved != allowed:
                    table = document.setdefault("permissions", tomlkit.table()).setdefault(provider, tomlkit.table())
                    table["allowed"] = list(approved)
            updated = tomlkit.dumps(document).encode()
            if updated != current.data:
                publish_policy(state, updated, expected_revision=current.revision, source="policy_edit")

    def serve_legacy(self, *args, **options):
        self.approve_legacy_permissions(*args, root=options.get("root"))
        return self.serve(*args, **options)

    def serve(
        self, *args, root=None, env=None, ready=True, client_name="contract-test",
        client_version="0.0.0", protocol_version="2024-11-05", observe_input=False,
    ):
        self._check_command()
        stderr = self.directory / f"mcp-{len(self.processes) + 1}.stderr"
        reader = None
        with stderr.open("wb") as stream, ExitStack() as pipes:
            if observe_input:
                read_fd, write_fd = os.pipe()
                reader = pipes.enter_context(os.fdopen(read_fd, "rb", buffering=0))
                writer = pipes.enter_context(os.fdopen(write_fd, "wb", buffering=0))
            process = self.start(
                self.command, "serve", "--state-dir", root or self.root,
                "--kimi-binary", TESTS / "peers" / "kimi",
                "--dsh-binary", TESTS / "peers" / "dsh",
                "--dsh-home", self.env["DSH_HOME"], *map(str, args),
                env=env, stdin=reader if reader is not None else subprocess.PIPE, stderr=stream,
            )
            if reader is not None:
                self.input_readers.append(reader)
                process.stdin = writer
                pipes.pop_all()
        mcp = Mcp(process, stderr, self.workspace, input_reader=reader)
        if ready:
            mcp.start({"name": client_name, "version": client_version}, protocol_version)
        return mcp

    def _write_meter_env(self, env):
        # Keep recorder files outside the lab tree used by config snapshots.
        return _write_meter_env(self.directory.parent, {**self.env, **(env or {})}, self.checks)

    def close(self):
        for process in reversed(self.processes):
            if process.poll() is None:
                # The peers exit when their owner's pipe closes.
                # Signal direct children only. The sandbox can deny a group signal
                # after a fault has already exited the group leader.
                process.kill()
            process.wait(timeout=4)
            for stream in (process.stdin, process.stdout, process.stderr):
                if stream is not None:
                    stream.close()
        for reader in self.input_readers:
            reader.close()

    def unreached_faults(self):
        missing = [f"{provider} 连接 {connection} / {', '.join(labels)}"
                   for (provider, connection), labels in self.peers.unreached_faults().items()]
        for _, unreached in self.fault_checks:
            missing.extend(unreached())
        return missing


def _write_meter_env(root, env, checks):
    env = dict(env)
    previous = env.get("PYTHONPATH", "")
    directory = Path(mkdtemp(prefix="write-meter-", dir=root))
    log, ready = directory / "hold.txt", directory / "ready"
    (directory / "sitecustomize.py").write_text(
        "from pathlib import Path\n"
        "from runpy import run_path\n"
        "from state_write_meter import install\n"
        f"install({str(log)!r})\n"
        f"Path({str(ready)!r}).touch()\n"
        f"for location in {previous.split(os.pathsep)!r}:\n"
        "    source = Path(location) / 'sitecustomize.py'\n"
        "    if location and source.is_file():\n"
        "        run_path(str(source))\n"
        "        break\n",
        encoding="utf-8",
    )
    env["PYTHONPATH"] = os.pathsep.join(path for path in (str(directory), str(TESTS), previous) if path)
    env[_WRITE_METER] = str(ready)
    checks.append(lambda: _check_write_hold(ready, log))
    return env


def _check_write_hold(ready, log):
    from state_write_meter import check

    assert ready.exists(), "offline candidate did not install the write duration check"
    if log.exists():
        samples = [(int(held), site.strip()) for held, site in
                   (line.split(" ", 1) for line in log.read_text().splitlines())]
        check(samples)


@pytest.fixture
def default_lab(tmp_path, request):
    instance = Lab(tmp_path)
    instance.measure_writes = True
    request.node.stash[ACTIVE_LAB] = instance
    try:
        yield instance
    finally:
        instance.close()
        if not instance.primary_interrupted:
            instance.peers.check_faults()
            for check, _ in instance.fault_checks:
                check()
        for check in instance.checks:
            check()


@pytest.fixture
def lab(default_lab):
    return default_lab


@pytest.fixture
def enable_agy(lab, monkeypatch):
    monkeypatch.setenv("CHANCERY_DEV_ENABLE_AGY", "1")
    lab.env["CHANCERY_DEV_ENABLE_AGY"] = "1"


@pytest.fixture
def short_codex_start_receipt(monkeypatch):
    def install(driver):
        wait = driver._wait_rpc_reply

        def wait_for_reply(prompt):
            # Only the scripted, unanswered turn/start should time out quickly.
            if prompt is not None:
                prompt.receipt_deadline = time.monotonic() + 0.2
            return wait(prompt)

        monkeypatch.setattr(driver, "_wait_rpc_reply", wait_for_reply)

    return install

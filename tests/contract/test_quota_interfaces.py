"""Exercise quota using the MCP and CLI entries and disposable native peers."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
import errno
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from textwrap import dedent
from threading import Event
from time import monotonic, sleep
from types import SimpleNamespace

import pytest

from chancery.agents import probe
from chancery.agents.codex_catalog import read_codex_quota
from chancery.agents.routes import Route
from chancery.common import dumps, utc_microseconds
from chancery.native.codex import connection
from chancery.native.env import CALLEE_SUBPROCESS, clean_child_env
from chancery.native.process import DarwinStdioProcess
from chancery.state.generation import open_state
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.fixtures.platform import require_loopback as _permit_loopback
from chancery.state.modeb_store import TerminalEvidence, UsageUnit
from tests.unit.test_modeb_cli_inspectors import _bind, _reserve
from tests.contract.mcp_cases import accepted, eventually, retired, settled
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v026_catalogs import _GUARD_PROBES
from tests.contract.v024_cases import plan_acp


PRIVATE = "fixture-quota-private-marker"
CODEX_METHODS = ["initialize", "initialized", "account/rateLimits/read"]
AGY_RESPONSE = {
    "status": "SUCCESS",
    "command": {"name": "usage", "data": {"groups": [
        {"name": "Gemini Models", "buckets": [
            {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0},
            {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.81},
        ]},
        {"name": "Claude and GPT models", "buckets": [
            {"id": "3p-5h", "window": "5h", "remaining_fraction": 1, "reset_at": "1970-01-01T00:00:00Z"},
            {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 0.92},
        ]},
        {"name": PRIVATE, "buckets": []},
    ], "email": PRIVATE}},
}


@pytest.fixture(name="lab")
def _lab_with_checkout_source(lab):
    lab.env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    return lab


def _offline_env(lab, code=_GUARD_PROBES):
    env = _child_patch(lab, code)
    env["PYTHONPATH"] = os.pathsep.join((env["PYTHONPATH"], lab.env["PYTHONPATH"]))
    return env


def _program(path, constants, source):
    path.parent.mkdir(parents=True, exist_ok=True)
    assignments = "\n".join(f"{key} = {value!r}" for key, value in constants.items())
    path.write_text(f"#!{sys.executable}\n{assignments}\n{dedent(source)}", encoding="utf-8")
    path.chmod(0o700)
    return path


def _codex(lab, path=None, *, mode="ok"):
    path = path or lab.directory / "quota-codex"
    return _program(path, {"MODE": mode, "PRIVATE": PRIVATE}, """
        import json
        import os
        from pathlib import Path
        import sys
        from time import monotonic, sleep

        if sys.argv[1:] == ["--version"]:
            print("codex 1.0.0")
            raise SystemExit(0)
        assert sys.argv[1:] == ["app-server", "--listen", "stdio://"]
        root = Path.cwd().parent
        me = Path(__file__)
        me.with_suffix(".pid").write_text(str(os.getpid()))
        print(PRIVATE, file=sys.stderr)
        with me.with_suffix(".wire").open("a", encoding="utf-8", buffering=1) as wire:
            for line in sys.stdin:
                wire.write(line)
                request = json.loads(line)
                method = request["method"]
                if method == "initialized":
                    continue
                frame = {"id": request["id"]}
                if method == "initialize":
                    frame["result"] = {"userAgent": "quota-peer", "codexHome": os.environ["CODEX_HOME"]}
                elif method == "account/rateLimits/read":
                    assert "params" not in request and request["id"] > 1
                    if MODE == "timeout":
                        continue
                    if MODE == "gate":
                        limit = monotonic() + 6
                        while not (root / "release-quota").exists() and monotonic() < limit:
                            sleep(0.02)
                    if MODE in ("unsupported", "auth"):
                        frame["error"] = {"code": -32601 if MODE == "unsupported" else 401, "message": PRIVATE}
                    else:
                        print(json.dumps({"method": "account/updated", "params": {"token": PRIVATE}}), flush=True)
                        frame["result"] = {
                            "rateLimitsByLimitId": {"codex": {"primary": {"remainingPercent": 15, "windowDurationMins": 300},
                                                             "secondary": None, "planType": PRIVATE,
                                                             "spendControlReached": False}},
                            "ordinaryUsageAllowed": True, "email": PRIVATE,
                        }
                else:
                    raise AssertionError("unexpected Codex method")
                print(json.dumps(frame), flush=True)
    """)


def _wire(binary):
    path = binary.with_suffix(".wire")
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def _codex_route(lab, binary):
    return Route("codex", lab.env["CODEX_HOME"], "", str(binary), "fixture")


def _assert_codex_wire(binary):
    frames = _wire(binary)
    assert [message["method"] for message in frames] == CODEX_METHODS
    assert [message["id"] for message in frames if "id" in message] == [1, 2]
    assert "params" not in frames[-1]


def _assert_reaped(pid):
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def _ready_peer(monkeypatch, request, marker, argv, *, release=None, **options):
    """Separate the real peer's startup from the protocol or pipe timeout under test."""
    spawn = subprocess.Popen
    child = spawn(argv, **options)

    def cleanup():
        # After the assertions only, or if setup failed before handoff.
        if child.returncode is None:
            probe.stop_probe_group(child)
            child.wait(timeout=4)
        for stream in (child.stdin, child.stdout, child.stderr):
            if stream is not None:
                stream.close()

    request.addfinalizer(cleanup)
    eventually(lambda: marker.stat().st_size if marker.exists() else 0, lambda size: size > 0)
    pending = [child]

    def handoff(command, *args, **kwargs):
        if command[0] != argv[0]:
            return spawn(command, *args, **kwargs)
        assert command == argv and not args and kwargs == options
        if release is not None:
            assert child.poll() is None
            release.touch(exist_ok=False)
        return pending.pop()

    monkeypatch.setattr(subprocess, "Popen", handoff)


@pytest.mark.parametrize("mode,reason", [
    ("ok", None), ("timeout", "rpc_timeout"), ("auth", "auth_required"), ("unsupported", "method_unsupported"),
])
def test_codex_cli_reads_quota_once_and_preserves_native_failure_reasons(
    lab, mode, reason, capfd, monkeypatch, request,
):
    cli = _codex(lab, mode=mode)
    if mode == "timeout":
        directory = connection.callee_temp_directory(lab.env)
        request.addfinalizer(directory.cleanup)
        monkeypatch.setattr(connection, "callee_temp_directory", lambda env: directory)
        _ready_peer(monkeypatch, request, cli.with_suffix(".pid"), [str(cli), "app-server", "--listen", "stdio://"],
                    env={**clean_child_env(lab.env), CALLEE_SUBPROCESS: "1", "TMPDIR": directory.name}, cwd=str(lab.cwd),
                    start_new_session=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    bufsize=0)
    result = read_codex_quota(_codex_route(lab, cli), env=lab.env, cwd=lab.cwd,
                             timeout=1.5 if mode == "timeout" else 3.0)
    assert result.reason == reason and result.probed
    assert (result.snapshot is None) == (reason is not None)
    if result.snapshot is not None:
        assert result.snapshot.spend_control_reached is False
    _assert_codex_wire(cli)
    _assert_reaped(int(cli.with_suffix(".pid").read_text()))
    assert PRIVATE not in repr(result) + capfd.readouterr().err


def test_missing_codex_cli_leaves_quota_unobserved(lab):
    result = read_codex_quota(_codex_route(lab, lab.directory / "missing-cli"), env=lab.env, cwd=lab.cwd)
    assert result.reason == "program_unavailable" and result.snapshot is None and not result.probed


def _agy(lab, *, mode="ok", wait_for_probe=False):
    constants = {"MODE": mode, "RESULT": AGY_RESPONSE, "PRIVATE": PRIVATE, "WAIT_FOR_PROBE": wait_for_probe}
    return _program(lab.directory / "quota-agy", constants, r"""
        import json
        import os
        from pathlib import Path
        import subprocess
        import sys
        from time import monotonic, sleep

        if sys.argv[1:] == ["--version"]:
            print("agy 1.0.0")
            raise SystemExit(0)
        assert sys.argv[1:] == ["usage", "--json"]
        me = Path(__file__)
        me.with_suffix(".pid").write_text(str(os.getpid()))
        with me.with_suffix(".calls").open("a") as log:
            print("usage --json", file=log)
        if WAIT_FOR_PROBE:
            release = me.with_suffix(".release")
            deadline = monotonic() + 10
            while not release.exists() and monotonic() < deadline:
                sleep(0.01)
            assert release.exists()
        print(PRIVATE, file=sys.stderr)
        if MODE == "long":
            print("x" * 65537, flush=True)
        elif MODE == "stall":
            sleep(12)
        elif MODE == "bad-exit":
            print(json.dumps(RESULT))
            raise SystemExit(1)
        elif MODE in ("pipe-holder", "background"):
            holder = (
                "from pathlib import Path\n"
                "import sys\n"
                "from time import sleep\n"
                "with Path(sys.argv[1]).open('w', buffering=1) as stream:\n"
                "    for _ in range(750):\n"
                "        print('still running', file=stream)\n"
                "        sleep(0.02)\n"
            )
            heartbeat = me.with_suffix(".heartbeat")
            subprocess.Popen([sys.executable, "-c", holder, str(heartbeat)],
                             stdout=subprocess.DEVNULL if MODE == "background" else None)
            if MODE == "background":
                deadline = monotonic() + 10
                while (not heartbeat.exists() or not heartbeat.stat().st_size) and monotonic() < deadline:
                    sleep(0.01)
                assert heartbeat.stat().st_size
                print(json.dumps(RESULT), flush=True)
                os.close(sys.stdout.fileno())
                sleep(0.03)
        else:
            print(json.dumps(RESULT))
    """)


@pytest.mark.parametrize("mode,reason", [
    ("ok", None), ("long", "response_too_large"), ("pipe-holder", "timeout"), ("background", None),
    ("bad-exit", "transport_error"), ("stall", "timeout"),
])
def test_agy_usage_parses_groups_bounds_output_and_reaps_the_process_group(
    lab, mode, reason, capfd, monkeypatch, request,
):
    uses_descendant = mode in ("pipe-holder", "background")
    # Keep a cold-start timeout. For ordinary responses, only release output inside the timed probe.
    wait_for_probe = not uses_descendant and mode != "stall"
    binary = _agy(lab, mode=mode, wait_for_probe=wait_for_probe)
    if uses_descendant or wait_for_probe:
        ready = binary.with_suffix(".heartbeat" if uses_descendant else ".calls")
        release = binary.with_suffix(".release") if wait_for_probe else None
        _ready_peer(monkeypatch, request, ready, [str(binary), "usage", "--json"],
                    release=release, env=clean_child_env(lab.env), cwd=lab.cwd, start_new_session=True,
                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    start = monotonic()
    result = probe.probe_agy_quota(str(binary), env=lab.env, cwd=lab.cwd, timeout=2.0)
    assert monotonic() - start < 3.0
    assert result.reason == reason and result.probed
    assert (result.snapshot is None) == (reason is not None)
    assert binary.with_suffix(".calls").read_text().splitlines() == ["usage --json"]
    _assert_reaped(int(binary.with_suffix(".pid").read_text()))
    if uses_descendant:
        marker = binary.with_suffix(".heartbeat")
        size = marker.stat().st_size
        sleep(0.1)
        assert size > 0 and marker.stat().st_size == size
    if result.snapshot:
        assert [group.group for group in result.snapshot.groups] == ["gemini", "claude_gpt"]
        assert result.snapshot.groups[1].windows[0].reset_state == "not_started"
    assert PRIVATE not in repr(result) + capfd.readouterr().err


def _kimi(lab, mode):
    home = lab.home / ".kimi-fixture"
    home.mkdir()
    path = _program(lab.directory / "quota-kimi", {"MODE": mode, "PRIVATE": PRIVATE}, """
        from http.server import BaseHTTPRequestHandler, HTTPServer
        import json
        import os
        from pathlib import Path
        import sys
        from time import sleep

        assert sys.argv[1:4] == ["web", "--host", "127.0.0.1"]
        assert sys.argv[4] == "--port" and sys.argv[6:] == ["--json"]
        assert Path(os.environ["KIMI_CODE_HOME"]).name == ".kimi-fixture"
        port = int(sys.argv[5])
        path = Path(__file__)
        path.with_suffix(".endpoint").write_text(f"{os.getpid()} {port}")

        class Usage(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                assert self.headers["Authorization"] == f"Bearer {PRIVATE}"
                with path.with_suffix(".requests").open("a") as log:
                    print(self.path, file=log)
                if MODE == "redirect" and self.path != "/redirected":
                    self.send_response(307)
                    self.send_header("Location", f"http://127.0.0.1:{port}/redirected")
                    self.end_headers()
                    return
                if MODE == "auth":
                    payload = {"code": 0, "data": {"managed_provider": {"status": "authenticated"}}}
                else:
                    payload = {"code": 0, "data": {"kind": "ok", "quota": {"usages": {
                        "limit5h": {"usedRatio": 0.85}, "limit7d": {"usedRatio": 0.1},
                    }}, "nickname": PRIVATE}}
                body = json.dumps(payload).encode()
                self.send_response(200)
                if MODE != "oversized_stream":
                    self.send_header("Content-Length", str(65537 if MODE == "oversized" else len(body)))
                self.end_headers()
                if MODE == "slow_body":
                    for byte in body:
                        self.wfile.write(bytes([byte]))
                        self.wfile.flush()
                        sleep(0.08)
                elif MODE in ("oversized", "oversized_stream"):
                    self.wfile.write(b"x" * 65537)
                else:
                    self.wfile.write(body)

        with HTTPServer(("127.0.0.1", port), Usage) as server:
            origin = f"http://{'localhost' if MODE == 'wrong_origin' else '127.0.0.1'}:{port}"
            print(json.dumps({"origin": origin, "token": PRIVATE}), flush=True)
            server.serve_forever()
    """)
    return Route("kimi", str(home), "", str(path), "fixture")


@pytest.mark.parametrize("mode,reason", [
    ("ok", None), ("wrong_origin", "route_mismatch"), ("redirect", "invalid_response"),
    ("oversized", "response_too_large"), ("oversized_stream", "response_too_large"), ("slow_body", "timeout"),
])
def test_kimi_loopback_usage_limits_and_releases_the_listener(lab, mode, reason, capfd):
    _permit_loopback()
    route = _kimi(lab, mode)
    env = {**lab.env, "HTTP_PROXY": "http://127.0.0.1:1", "KIMI_CODE_HOME": str(lab.home)}
    start = monotonic()
    result = probe.probe_kimi_quota(route, env=env, timeout=2.2)
    assert monotonic() - start < 2.9
    assert result.probed and result.reason == reason
    binary = Path(route.path)
    pid, port = map(int, binary.with_suffix(".endpoint").read_text().split())
    _assert_reaped(pid)
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), timeout=0.15)
    log = binary.with_suffix(".requests")
    if mode == "wrong_origin":
        assert not log.exists()
    else:
        assert log.read_text().splitlines() == ["/api/v1/oauth/usage"]
    if mode == "ok":
        assert result.snapshot.groups[0].windows[0].remaining_percent == 15
    assert PRIVATE not in repr(result) + capfd.readouterr().err


def test_kimi_existing_auth_still_uses_auth_endpoint(lab):
    _permit_loopback()
    route = _kimi(lab, "auth")
    result = probe._kimi_web(route, {**lab.env, "KIMI_CODE_HOME": route.home}, monotonic() + 2)
    assert result == {"status": "logged_in", "method": "managed_oauth", "native_status": "authenticated"}
    assert Path(route.path).with_suffix(".requests").read_text().splitlines() == ["/api/v1/auth"]


@pytest.mark.parametrize("origin,status,body,reason", [
    ("127.0.0.1", "200 OK", {"code": 0, "data": {"kind": "ok", "quota": {"usages": {
        "limit5h": {"usedRatio": 0.85}, "limit7d": {"usedRatio": 0.25},
    }}}}, None),
    ("localhost", "200 OK", {}, "route_mismatch"),
    ("127.0.0.1", "307 Temporary Redirect", {}, "invalid_response"),
    ("127.0.0.1", "200 OK", "x" * 65537, "response_too_large"),
], ids=("success", "wrong-origin", "redirect", "oversized"))
def test_kimi_quota_process_ready_and_response_without_a_bound_socket(lab, monkeypatch, origin, status, body, reason):
    binary = _program(lab.directory / "kimi-ready", {"ORIGIN": origin, "PRIVATE": PRIVATE}, r"""
        import json
        import os
        from pathlib import Path
        import sys
        from time import sleep

        assert sys.argv[1:5] == ["web", "--host", "127.0.0.1", "--port"]
        assert Path(os.environ["KIMI_CODE_HOME"]).name == "quota-home"
        Path(__file__).with_suffix(".pid").write_text(str(os.getpid()))
        print(json.dumps({"origin": f"http://{ORIGIN}:{sys.argv[5]}", "token": PRIVATE}), flush=True)
        sleep(5)
    """)
    route = Route("kimi", str(lab.home / "quota-home"), "", str(binary), "fixture")
    connects = []

    @contextmanager
    def reservation():
        def bind(address):
            assert address == ("127.0.0.1", 0)

        yield SimpleNamespace(bind=bind, getsockname=lambda: ("127.0.0.1", 12345))

    with ThreadPoolExecutor(max_workers=1) as pool, _socket_pair() as sockets:
        client, peer = sockets
        response = json.dumps(body).encode()
        requests = []
        # Use the real HTTP wire reader and real subprocess pipes. Only the
        # reservation and socket connection are supplied by the fixture.
        def respond():
            peer.settimeout(2)
            request = bytearray()
            while b"\r\n\r\n" not in request:
                if not (part := peer.recv(4096)):
                    return
                request.extend(part)
            requests.append(bytes(request))
            peer.sendall(f"HTTP/1.1 {status}\r\nContent-Length: {len(response)}\r\n"
                         "Location: http://127.0.0.1:12345/redirected\r\n\r\n".encode())
            if reason is None:
                peer.sendall(response)

        def connect(address, *, timeout):
            assert 0 < timeout <= 4
            connects.append(address)
            return client

        monkeypatch.setattr(probe, "socket", SimpleNamespace(socket=reservation, create_connection=connect))
        future = pool.submit(respond) if origin == "127.0.0.1" else None
        result = probe.probe_kimi_quota(route, env=lab.env, timeout=2)
        if future is not None:
            future.result(timeout=2)
    assert result.probed and result.reason == reason
    _assert_reaped(int(binary.with_suffix(".pid").read_text()))
    if origin == "localhost":
        assert not connects and not requests
    else:
        assert connects == [("127.0.0.1", 12345)]
        assert requests[0].startswith(b"GET /api/v1/oauth/usage HTTP/1.1\r\n")
    if result.snapshot:
        assert result.snapshot.groups[0].windows[0].remaining_percent == 15
    assert PRIVATE not in repr(result)


@contextmanager
def _socket_pair():
    client, peer = socket.socketpair()
    with client, peer:
        yield client, peer


def test_kimi_http_deadline_and_auth_header_over_an_unnamed_socket(monkeypatch):
    # This exercises the real HTTP parser even when the sandbox blocks a listener.
    client, peer = socket.socketpair()
    requests = []
    done = Event()
    with client, peer, ThreadPoolExecutor(max_workers=1) as pool:
        peer.settimeout(1)

        def serve_http():
            with peer.makefile("rb") as stream:
                while (line := stream.readline()) not in (b"\r\n", b""):
                    requests.append(line)
            peer.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\n")
            while not done.is_set():
                try:
                    peer.sendall(b"x")
                except OSError:
                    return
                sleep(0.03)

        def connect(address, *, timeout):
            assert address == ("127.0.0.1", 12345) and 0 < timeout <= 4
            return client

        monkeypatch.setattr(probe, "_kimi_ready", lambda *_, **_kw: PRIVATE)
        monkeypatch.setattr(probe.socket, "create_connection", connect)
        future = pool.submit(serve_http)
        start = monotonic()
        try:
            with probe._kimi_http(SimpleNamespace(stdout=None), 12345, start + 0.25,
                                  quota_deadline=start + 0.25) as (reply, _):
                with pytest.raises(TimeoutError):
                    reply.read(65536)
            assert monotonic() - start < 0.6
        finally:
            done.set()
        future.result(timeout=2)
    assert requests[0] == b"GET /api/v1/oauth/usage HTTP/1.1\r\n"
    assert f"Authorization: Bearer {PRIVATE}\r\n".encode() in requests


def _usage(state, workspace):
    for index, hours in enumerate((1, 6)):
        stamp = utc_microseconds(datetime.now(UTC) - timedelta(hours=hours))
        name = f"quota-fixture-{index}"
        ref = _reserve(state, name, workspace, provider="dsh", stamp=stamp)
        with _bind(state, ref) as (turn, native, _), state.write() as tx:
            tx.record_terminal(turn, TerminalEvidence("completed", native, {"source": "native"}, stamp + 1),
                               outcome="succeeded")
            assert tx.apply_usage(UsageUnit("dsh-fixture", name, "unit", "dsh-v4", "settled", 1,
                                            {"total_tokens": 50}, ref=turn, native_us=stamp)).applied


def audit_result(mcp, rpc_id):
    return eventually(
        lambda: next((record["output"] for record in mcp.call("info", section="calls")["records"]
                      if record["jsonrpc_id"] == rpc_id), None),
        lambda output: output is not None,
    )


def _quota(mcp, provider, *, rpc_id=None, **args):
    fields = {"section": "quota", "provider": provider, **args}
    if rpc_id is None:
        body = mcp.call("info", **fields)
    else:
        body = mcp.receive_call(mcp.begin_call("info", rpc_id=rpc_id, **fields))
    return body["quotas"][provider]


def _row(table, provider, *, collection="rows"):
    return next(row for row in table[collection] if row["provider"] == provider)


def test_mcp_quota_reads_are_process_free_and_sparse_summary_hides_denied_cache(lab):
    codex = _codex(lab)
    budget_policy = b"schema=1\n[delegation.budget.dsh]\nmax_tokens_5h=100\nmax_runs_24h=2\n"
    with closing(open_state(lab.root)) as state:
        publish_fixture_policy(lab.root, budget_policy)
        _usage(state, lab.workspace)
    mcp = lab.serve("--codex-binary", codex, env=_offline_env(lab), client_name="claude-code")
    guard = lab.directory / "block-probes"
    guard.touch()
    assert mcp.call("info", section="quota", refresh=True, limit=1)["code"] == "invalid_params"
    assert mcp.call("info", section="agents", refresh=True)["code"] == "invalid_params"
    cold = mcp.call("info", section="quota", refresh=False)["quotas"]
    assert cold.keys() == {"agy", "codex", "kimi", "dsh", "grok"}
    assert all(cold[name]["freshness"] == "unobserved" for name in ("codex", "kimi", "agy"))
    assert cold["dsh"]["basis"] == "configured_budget"
    dsh = _quota(mcp, "dsh", refresh=True, rpc_id="dsh-local")
    assert [row["remaining_percent"] for row in dsh["groups"][0]["windows"]] == [50.0, 0.0]
    assert dsh["groups"][0]["state"] == "exhausted"
    assert audit_result(mcp, "dsh-local").get("stage") != "quota_probe"
    assert set(mcp.call("info", section="policy", view="summary")["quotas"]) == {"dsh"}
    assert "quotas" not in mcp.call("info", section="policy", view="summary", provider="codex")
    assert mcp.call("info", section="policy")["delegation"]["budget"]["dsh"]["max_runs_24h"] == 2
    agents = mcp.call("info", section="agents", provider="codex", refresh=False)
    assert agents["quota"]["freshness"] == "unobserved"
    assert _row(mcp.call("list_delegates"), "dsh")["quota"]["groups"][0]["state"] == "exhausted"
    assert not _wire(codex)

    guard.unlink()
    fresh = _quota(mcp, "codex", refresh=True, rpc_id="codex-live")
    assert fresh["basis"] == "native_live" and fresh["groups"][0]["state"] == "low_remaining"
    assert fresh["spend_control_reached"] is False
    _assert_codex_wire(codex)
    guard.touch()
    assert _quota(mcp, "codex", refresh=True, rpc_id="codex-warm") == fresh
    assert audit_result(mcp, "codex-warm").get("stage") != "quota_probe"
    audit = audit_result(mcp, "codex-live")
    assert audit["stage"] == "quota_probe" and audit["code"] == "observed"
    page = mcp.call("info", section="calls", provider="codex")
    assert any(call["jsonrpc_id"] == "codex-live" and call["provider"] == "codex" for call in page["records"])
    summary = mcp.call("info", section="policy", view="summary", provider="codex")
    assert summary["quotas"] == {"codex": fresh}
    assert summary["quota_hint"]["primary_remaining_percent"] == 15

    publish_fixture_policy(lab.root, budget_policy.replace(b"schema=1", b'schema=1\n[delegation]\nmax_active=1'))
    with open_state(lab.root) as state:
        _reserve(state, "quota-held-slot", lab.workspace)
    table = mcp.call("list_delegates")
    assert _row(table, "codex", collection="excluded")["quota"]["groups"][0]["state"] == "low_remaining"
    publish_fixture_policy(lab.root, budget_policy.replace(b"schema=1", b'schema=1\n[delegation]\ndeny=["codex"]'))
    denied = mcp.receive_call(mcp.begin_call("info", section="quota", provider="codex", refresh=True,
                                             rpc_id="quota-denied"))
    assert denied["reason"] == "denied_by_policy" and "quotas" not in denied
    assert audit_result(mcp, "quota-denied").get("stage") != "quota_probe"
    assert "codex" not in mcp.call("info", section="quota", refresh=False)["quotas"]
    assert "quota_hint" not in mcp.call("list_delegates")
    assert "quota" not in mcp.call("info", section="agents", provider="codex", refresh=False)
    assert "quotas" not in mcp.call("info", section="policy", view="summary", provider="codex")
    _assert_codex_wire(codex)
    assert mcp.close() == 0
    assert PRIVATE not in dumps([page, table, fresh, summary]) + mcp.error_output()
    assert all(PRIVATE.encode() not in path.read_bytes() for path in lab.root.rglob("*") if path.is_file())


@pytest.mark.parametrize("revoke", [False, True])
def test_mcp_quota_refresh_inflight_reads_and_policy_recheck(lab, revoke):
    codex = _codex(lab, mode="gate")
    mcp = lab.serve("--codex-binary", codex, client_name="claude-code")
    args = {"section": "quota", "provider": "codex"}
    first = mcp.begin_call("info", **args, refresh=True, rpc_id="first-refresh")
    eventually(lambda: _wire(codex), lambda frames: len(frames) == 3, timeout=3)
    if revoke:
        publish_fixture_policy(lab.root, b'schema=1\n[delegation]\ndeny=["codex"]\n')
        assert "codex" not in mcp.call("info", section="quota", refresh=False)["quotas"]
    else:
        second = mcp.begin_call("info", **args, refresh=True, rpc_id="second-refresh")
        cached = mcp.begin_call("info", **args)
        cold = mcp.receive_call(cached, timeout=1.5)["quotas"]["codex"]
        assert cold["freshness"] == "unobserved"
    (lab.directory / "release-quota").touch()
    reply = mcp.receive_call(first)
    if revoke:
        assert reply["reason"] == "denied_by_policy"
        assert audit_result(mcp, "first-refresh")["reason"] == "route_mismatch"
        publish_fixture_policy(lab.root, b"schema=1\n")
        assert _quota(mcp, "codex", refresh=False)["freshness"] == "unobserved"
    else:
        concurrent = mcp.receive_call(second)
        # The two views are rendered separately from one shared probe. Only the report clock differs.
        for view in (reply, concurrent):
            rendered = datetime.fromisoformat(view["subscription_economics"].pop("as_of"))
            assert rendered >= datetime.fromisoformat(view["quotas"]["codex"]["observed_at"])
        assert reply == concurrent
        assert audit_result(mcp, "first-refresh")["stage"] == "quota_probe"
        assert audit_result(mcp, "second-refresh").get("stage") != "quota_probe"
    _assert_codex_wire(codex)


def test_agy_caller_can_read_own_groups_while_same_family_dispatch_is_refused(lab):
    agy = _agy(lab)
    mcp = lab.serve("--agy-binary", agy, "--caller-family", "agy", client_name="agy")
    quota = _quota(mcp, "agy", refresh=True, rpc_id="agy-own-quota")
    assert [(row["group"], row["state"]) for row in quota["groups"]] == [("gemini", "exhausted"), ("claude_gpt", "ok")]
    assert audit_result(mcp, "agy-own-quota")["stage"] == "quota_probe"
    assert mcp.dispatch("agy", model="gemini-4-neon")["unavailable_reason"] == "same_family"
    assert _row(mcp.call("list_delegates"), "agy", collection="excluded")["reason"] == "same_family"
    assert agy.with_suffix(".calls").read_text().splitlines() == ["usage --json"]


def test_cli_quota_requires_names_and_queries_only_the_requested_routes(lab):
    agy, codex = _agy(lab), _codex(lab)
    env = _offline_env(lab)
    guard = lab.directory / "block-probes"
    guard.touch()
    omitted = lab.cli("quota", "--agy-binary", agy, "--codex-binary", codex, env=env)
    assert omitted.returncode and "--provider" in omitted.stderr
    assert all(name in omitted.stderr for name in ("codex", "agy", "kimi", "dsh"))
    unconfigured = lab.cli("quota", "--provider", "dsh", "--json", env=env)
    dsh = json.loads(unconfigured.stdout)["quotas"]["dsh"]
    assert unconfigured.returncode == 0 and dsh["basis"] == dsh["freshness"] == "unconfigured"
    assert "chancery policy budget dsh" in dsh["hint"]
    assert not agy.with_suffix(".calls").exists() and not _wire(codex)
    guard.unlink()
    options = ("--agy-binary", agy, "--codex-binary", codex)
    with closing(open_state(lab.root)):
        publish_fixture_policy(lab.root, b'schema=1\n[defaults.agy]\nmodel="gemini-4-neon"\n')
    mcp = lab.serve(*options, env=env, client_name="claude-code")
    mcp_agy = _quota(mcp, "agy", refresh=True)
    choice = _row(mcp.call("list_delegates"), "agy")["quota"]
    assert (choice["target_group"], choice["target_state"]) == ("gemini", "exhausted")
    live = lab.cli("quota", "--refresh", "--provider", "codex", "--provider", "agy", "--provider", "agy", "--json", *options, env=env)
    assert live.returncode == 0, live.stderr
    report = json.loads(live.stdout)["quotas"]
    assert report.keys() == {"codex", "agy"}
    for key in ("source", "basis", "freshness", "groups"):
        assert report["agy"][key] == mcp_agy[key]
    assert agy.with_suffix(".calls").read_text().splitlines() == ["usage --json", "usage --json"]
    _assert_codex_wire(codex)


def test_policy_budget_cli_preview_publish_patch_clear_and_quota_route(lab):
    with closing(open_state(lab.root)) as state:
        publish_fixture_policy(lab.root, b'schema=1\n[routes.fixture.permissions.dsh]\nallowed=["auto-approve"]\ndefault="auto-approve"\n')
        _usage(state, lab.workspace)
    original = (lab.root / "policy.toml").read_bytes()
    command = ("policy", "budget", "dsh", "--state-dir", lab.root)
    preview = lab.cli(*command, "--max-tokens-5h", 100, "--note", "Bearer fixture-policy-secret")
    assert preview.returncode == 0 and "max_tokens_5h = 100" in preview.stdout
    assert "fixture-policy-secret" not in preview.stdout and "[redacted]" in preview.stdout
    assert (lab.root / "policy.toml").read_bytes() == original
    applied = lab.cli(*command, "--max-tokens-5h", 100, "--note", "Rolling local limit", "--apply")
    assert applied.returncode == 0, applied.stderr
    patched = lab.cli(*command, "--max-runs-24h", 3, "--apply")
    budget = json.loads(patched.stdout)["delegation"]["budget"]["dsh"]
    assert budget == {"max_tokens_5h": 100, "max_runs_24h": 3, "note": "Rolling local limit"}
    for invalid in (("--max-tokens-5h", 0), ("--clear", "--note", "invalid")):
        result = lab.cli(*command, *invalid, "--apply")
        assert result.returncode and not result.stdout
    quota = ("quota", "--provider", "dsh", "--state-dir", lab.root)
    blocked = lab.cli(*quota, "--json")
    assert blocked.returncode != 0 and json.loads(blocked.stdout)["errors"]["dsh"]["reason"] == "missing_policy_route"
    args = (*quota, "--route-id", "fixture")
    result = lab.cli(*args, "--json")
    assert result.returncode == 0, result.stderr
    window = json.loads(result.stdout)["quotas"]["dsh"]["groups"][0]["windows"][0]
    assert window["remaining_percent"] == 50 and window["reset_state"] == "rolling"
    assert "50.00% remaining" in lab.cli(*args).stdout
    cleared = lab.cli(*command, "--clear", "--apply")
    assert json.loads(cleared.stdout)["delegation"]["budget"] == {}
    dsh = json.loads(lab.cli(*args, "--json").stdout)["quotas"]["dsh"]
    assert dsh["freshness"] == "unconfigured"


def test_exhausted_budget_leaves_dispatch_and_followup_available(lab):
    if sys.platform == "darwin":
        try:
            with DarwinStdioProcess([sys.executable, "-c", "pass"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, env=lab.env) as child:
                assert child.wait(timeout=2) == 0
        except OSError as error:
            if error.errno in (errno.EPERM, errno.EACCES):
                pytest.skip("sandbox prevents Darwin native stdio socket setup")
            raise
    with closing(open_state(lab.root)) as state:
        publish_fixture_policy(lab.root, b"schema=1\n[delegation.budget.dsh]\nmax_runs_5h=1\n")
        _usage(state, lab.workspace)
    mcp = lab.serve(client_name="claude-code")
    assert _quota(mcp, "dsh")["groups"][0]["state"] == "exhausted"
    plan_acp(lab, "dsh", "quota is advisory", followup=("continue despite budget", "followup done"))
    original = accepted(mcp.dispatch("dsh", instruction="quota is advisory"), "dsh")
    settled(mcp, original["task_id"])
    retired(lab, mcp, original["task_id"])
    followup = mcp.call("followup", task_id=original["task_id"], request_key="over-budget-followup",
                        instruction="continue despite budget")
    assert accepted(followup, "dsh")["task_id"] == original["task_id"]
    assert settled(mcp, original["task_id"])["operation_id"] == followup["operation_id"]

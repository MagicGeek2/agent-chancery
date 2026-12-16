"""Replay the pre-permission projection load that triggered the original timeout."""

import json
import select
import signal
import sys
import time
from pathlib import Path

import pytest

from fixtures.hosts.interaction_wire import permission, selected, text_block, update
from fixtures.journal_faults.slow_read_capture import SlowReadCapture
from mcp_cases import accepted, chunk, eventually, native_recv, native_result, native_session, prompt, settled
from peers.control import startup_steps
from tests.unit.codex_service_cases import child_probe


FAULT_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "journal_faults"
UPDATES = 280
WINDOW_NS = 3_000_000_000
# This is permission-request text in the offline peer. The test does not execute it.
COMMAND = (
    'unset PYTHONHOME NODE_PATH NODE_OPTIONS VIRTUAL_ENV; TMPDIR="cache/tmp" '
    'XDG_CACHE_HOME="cache/runtime-cache" npm_config_cache="cache/npm-cache" '
    'npm_config_offline="true" NODE_COMPILE_CACHE="cache/node-compile" '
    'PYTHONNOUSERSITE="1" PYTHONPYCACHEPREFIX="cache/python-pycache" '
    'PYTHONDONTWRITEBYTECODE="1" PYTHONPATH="." python -m unittest -v tests.test_more.SeekableTest'
)


def pressure(lab):
    cpu = """
x = 1
print("cpu", flush=True)
while True:
    for _ in range(50000):
        x = (x * 1664525 + 1013904223) & 0xffffffff
"""
    disk = """
import os
import sys
block = b"d" * (256 * 1024)
with open(sys.argv[1], "wb", buffering=0) as stream:
    stream.write(block)
    os.fsync(stream.fileno())
    print("disk", flush=True)
    stream.seek(0)
    while True:
        for _ in range(256):
            stream.write(block)
            os.fsync(stream.fileno())
        stream.seek(0)
"""
    cpu_process = lab.start(sys.executable, "-c", cpu)
    disk_process = lab.start(sys.executable, "-c", disk, str(lab.directory / "pressure.bin"))
    for process, marker in [(cpu_process, b"cpu\n"), (disk_process, b"disk\n")]:
        assert select.select([process.stdout], [], [], 4)[0], "pressure process did not start"
        assert process.stdout.readline() == marker
    return cpu_process, disk_process


def latency_status(mcp, task, condition, sampled_at, stack_file, description, *, capture=None):
    deadline = sampled_at + WINDOW_NS
    sample_at = sampled_at + 1_000_000_000
    sampled = False
    while True:
        rpc_id = mcp.begin_call("status", task_id=task)
        if capture is not None:
            capture.pending_status_rpc_id = rpc_id
        while True:
            point = deadline if sampled else sample_at
            try:
                status = mcp.receive_call(rpc_id, timeout=max(0, point - time.monotonic_ns()) / 1e9)
                break
            except TimeoutError:
                if sampled:
                    transcript = stack_file.read_text(encoding="utf-8", errors="replace")
                    pytest.fail(f"{description}: status exceeded 3 seconds\n{transcript[-12000:]}")
                mcp.process.send_signal(signal.SIGUSR1)
                sampled = True
        now = time.monotonic_ns()
        if capture is not None:
            capture.status_received(status, now)
        if condition(status):
            assert now <= deadline, f"{description}: visible after {(now - sampled_at) / 1e6:.1f} ms"
            return status, (now - sampled_at) / 1e6
        if now >= sample_at and not sampled:
            mcp.process.send_signal(signal.SIGUSR1)
            sampled = True
        if now >= deadline:
            transcript = stack_file.read_text(encoding="utf-8", errors="replace")
            pytest.fail(f"{description}: {status!r}\n{transcript[-12000:]}")
        time.sleep(0.002)


@pytest.mark.parametrize("stressed", [
    pytest.param(False, id="unloaded"),
    pytest.param(True, id="cpu-and-disk", marks=pytest.mark.full_only),
])
def test_request_2_all_280_updates_within_original_window(lab, stressed, record_property):
    capture = SlowReadCapture(lab)
    load = ()
    try:
        stack_file = lab.directory / "slow-read-stacks.txt"
        applied = lab.directory / "applied-updates"
        env = child_probe(lab, f"""
            import faulthandler
            from pathlib import Path
            import signal
            import sys
            from chancery.tasks.modeb_controller import ModeBController

            sys.path.insert(0, {str(FAULT_DIR)!r})
            from slow_read_capture import install_server_capture

            stack = open({str(stack_file)!r}, "ab", buffering=0)
            faulthandler.register(signal.SIGUSR1, file=stack, all_threads=True)
            install_server_capture({str(lab.directory)!r})
            retain = ModeBController._retain_update
            count = 0

            def apply(self, projection, update):
                global count
                result = retain(self, projection, update)
                if update.data.get("toolCallId") == "request-2" and update.data.get("sessionUpdate") == "tool_call_update":
                    count += 1
                    with Path({str(applied)!r}).open("a") as stream:
                        print(count, file=stream)
                return result

            ModeBController._retain_update = apply
        """, name="slow-read-modeb")
        env.update({
            "CHANCERY_TEST_STACK_DUMP": str(stack_file),
            "CHANCERY_TEST_SLOW_READ_CAPTURE": str(lab.directory),
        })
        mcp = lab.serve_legacy("--kimi-permission-mode", "default", env=env)
        kimi_sid = native_session("kimi")
        native_args = {"command": COMMAND, "cwd": str(lab.workspace), "timeout": 60}
        encoded = json.dumps(native_args)
        tool = "request-2"
        started, _, callback = permission(kimi_sid, native_args, tool=tool)
        kimi_steps = startup_steps("kimi", lab.workspace, session_id=kimi_sid) + [prompt(kimi_sid, "run"), started]
        for index in range(1, UPDATES + 1):
            piece = encoded[:index * len(encoded) // UPDATES]
            step = update(kimi_sid, "tool_call_update", toolCallId=tool, title="Bash",
                          kind="execute", status="in_progress", content=text_block(piece))
            kimi_steps += [{"gate": f"update-{index}"},
                           {**step, "source": {"scenario": "request_2", "source_seq": index}}]
        kimi_steps += [{"gate": "permission"}, callback, selected(0, "reject"),
                       chunk("kimi", kimi_sid, "offline permission answered"), native_result("run", stopReason="end_turn")]
        lab.peers.plan("kimi", kimi_steps)
        dsh_sid = native_session("dsh")
        lab.peers.plan("dsh", startup_steps("dsh", lab.workspace, session_id=dsh_sid) + [
            prompt(dsh_sid, "run"), native_recv("session/cancel", {"sessionId": dsh_sid}),
            native_result("run", stopReason="cancelled"),
        ])
        kimi = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
        dsh = accepted(mcp.dispatch("dsh"), "dsh")["task_id"]
        lab.peers.wait_gate("kimi", "update-1")
        lab.peers.wait_for("dsh", lambda row: row["event"] == "recv" and
                           row["message"].get("method") == "session/prompt")
        capture.phase = "initial_status"

        def initial_status():
            capture.pending_status_rpc_id = mcp.begin_call("status", task_id=kimi)
            body = mcp.receive_call(capture.pending_status_rpc_id)
            capture.status_received(body, time.monotonic_ns())
            return body

        eventually(initial_status, lambda body: body.get("write_status") == "written" and body.get("turn_id"))
        capture.phase = "pressure"
        load = pressure(lab) if stressed else ()
        segments = []
        capture.phase = "update"
        for index in range(1, UPDATES + 1):
            capture.update_index = index
            lab.peers.release("kimi", f"update-{index}")
            wire = lab.peers.wait_for("kimi", lambda row: row.get("source", {}).get("source_seq") == index)
            if index == 100:
                cancel_started = time.monotonic_ns()
                cancel_call = mcp.begin_call("cancel", task_id=dsh)
            head, elapsed = latency_status(
                mcp, kimi,
                lambda body: applied.exists() and len(applied.read_bytes().splitlines()) >= index,
                wire["monotonic_ns"], stack_file, f"pre-permission update {index}/{UPDATES}", capture=capture,
            )
            assert not head.get("pending_requests") and not head["prompt_terminal"]
            assert head["state"] == "running"
            segments.append(elapsed)
            if index == 100:
                cancel = mcp.receive_call(cancel_call)
                cancel_received = time.monotonic_ns()
                native_cancel = lab.peers.wait_for("dsh", lambda row: (
                    row["event"] == "recv" and row["message"].get("method") == "session/cancel"
                ))
                assert "code" not in cancel, cancel
                record_property("dsh_cancel_ms", (cancel_received - cancel_started) / 1e6)
                record_property("dsh_native_cancel_ms", (native_cancel["monotonic_ns"] - cancel_started) / 1e6)

        capture.phase = "permission"
        lab.peers.release("kimi", "permission")
        callback_wire = lab.peers.wait_for("kimi", lambda row: row["event"] == "send" and
                                          row["message"].get("method") == "session/request_permission")
        head, permission_ms = latency_status(
            mcp, kimi, lambda body: any(
                item.get("respondable")
                for item in body.get("pending_requests", [])
            ), callback_wire["monotonic_ns"], stack_file, "permission visibility after 280 updates", capture=capture,
        )
        [pending] = head["pending_requests"]
        result = mcp.call("result", task_id=kimi, request_id=pending["request_id"])
        proof = result["snapshot_ref"]
        assert proof["update_count"] == 2
        snapshot = Path(proof["snapshot_file"]).read_bytes()
        assert len(snapshot) < 4096
        document = json.loads(snapshot)
        latest = document["updates"][-1]["data"]["content"][0]["content"]["text"]
        assert json.loads(latest)["command"] == COMMAND
        mcp.call("respond", task_id=kimi, request_id=pending["request_id"], option_id="reject",
                 review_sha256=pending["review_sha256"], source_snapshot_sha256=result["source_snapshot_sha256"])
        capture.phase = "settlement"
        settled(mcp, kimi)
        assert settled(mcp, dsh, stop="cancelled")["state"] == "cancelled"
        assert len(segments) == UPDATES
        record_property("request_2_update_ms", json.dumps(segments))
        record_property("request_2_permission_ms", permission_ms)
        if stack_file.stat().st_size:
            record_property("request_2_thread_stacks", stack_file.read_text(encoding="utf-8"))
    except (Exception, pytest.fail.Exception) as failure:
        try:
            capture.save_failure(failure, record_property)
        except (OSError, ValueError) as diagnostic_error:
            failure.add_note(f"Slow-read failure evidence could not be saved ({type(diagnostic_error).__name__}).")
        raise
    finally:
        for process in load:
            process.terminate()
            process.wait(timeout=3)

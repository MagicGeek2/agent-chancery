"""Capture slow-read failure evidence without making another MCP request."""

from collections import Counter, deque
from contextlib import suppress
import json
from pathlib import Path
import time


CAPTURE_REQUEST = "slow-read-capture-requested"
LIVE_SNAPSHOT = "slow-read-mcp-live.json"
SHUTDOWN_SNAPSHOT = "slow-read-mcp-shutdown.json"


def install_server_capture(directory):
    from chancery.api.stdio import Server

    directory = Path(directory)
    run, shutdown, signal_handler = Server.run, Server._shutdown, Server._signal
    signal_number = None

    def save_snapshot(server, filename):
        with suppress(OSError):
            captured_at = time.monotonic_ns()
            capacity = server.snapshot()
            reasons = []
            if signal_number is not None:
                reasons.append("signal")
            if server._stdin_finished is not None:
                reasons.append("mcp_stdin_finished")
            if server._abort_writes.is_set():
                reasons.append("mcp_stdout_write_aborted")
            if server._stop_ingress:
                # A refused audit rejection reservation sets the stop flag in _handle.
                if capacity["audit"]["capacity"]["rejected"]["overflowed"]:
                    reasons.append("audit_rejection_reserve_exhausted")
                elif signal_number is None:
                    reasons.append("mcp_reply_queue_unavailable")
            target = directory / filename
            temporary = target.with_suffix(".tmp")
            temporary.write_text(json.dumps({
                "captured_at_ns": captured_at,
                "point": "shutdown" if filename == SHUTDOWN_SNAPSHOT else "failure_request",
                "stop_reasons": reasons,
                "signal_number": signal_number,
                "capacity": capacity,
            }), encoding="utf-8")
            temporary.replace(target)

    def run_observed(server, *args, **kwargs):
        sample_native = server.tasks.sample_native

        def sample_with_capture(now):
            # Use the existing sampler tick. There is no snapshot I/O until requested.
            if (directory / CAPTURE_REQUEST).exists() and not (directory / LIVE_SNAPSHOT).exists():
                save_snapshot(server, LIVE_SNAPSHOT)
            return sample_native(now)

        server.tasks.sample_native = sample_with_capture
        return run(server, *args, **kwargs)

    def shutdown_observed(server):
        save_snapshot(server, SHUTDOWN_SNAPSHOT)
        return shutdown(server)

    def signal_observed(server, number, frame):
        nonlocal signal_number
        signal_number = number
        return signal_handler(server, number, frame)

    Server.run = run_observed
    Server._shutdown = shutdown_observed
    Server._signal = signal_observed


class SlowReadCapture:
    def __init__(self, lab):
        self.lab = lab
        self.phase = "startup"
        self.update_index = None
        self.pending_status_rpc_id = None
        self.status_tail = deque(maxlen=8)
        self.busy_reasons = Counter()

    def status_received(self, body, received_at):
        category = body.get("code", "ok")
        reason = body.get("reason")
        if category == "server_busy":
            self.busy_reasons[reason or "unspecified"] += 1
        self.status_tail.append({
            "rpc_id": self.pending_status_rpc_id,
            "category": category,
            "reason": reason,
            "received_at_ns": received_at,
        })
        self.pending_status_rpc_id = None

    def save_failure(self, failure, record_property):
        captured_at = time.monotonic_ns()
        directory = self.lab.directory
        # Keep complete peer entries through failure time, before asking for a live snapshot.
        ledger = [row for row in self.lab.peers.events("kimi") if row["monotonic_ns"] <= captured_at]
        process = self.lab.processes[0] if self.lab.processes else None
        snapshot = self._read_snapshot(process)
        summary = {
            "captured_at_ns": captured_at,
            "phase": self.phase,
            "update_index": self.update_index,
            "pending_status_rpc_id": self.pending_status_rpc_id,
            "status_tail": list(self.status_tail),
            "server_busy_count": self.busy_reasons.total(),
            "server_busy_reasons": dict(self.busy_reasons),
            "mcp_exit_code": process.poll() if process is not None else None,
            "mcp": snapshot,
            "kimi_ledger_tail": [
                {key: row[key] for key in ("seq", "event", "monotonic_ns", "gate", "source", "code") if key in row}
                for row in ledger[-8:]
            ],
        }
        full = json.dumps({**summary, "kimi_ledger": ledger}, ensure_ascii=False)
        record_property("request_2_failure", full)
        failure.add_note("Slow-read failure evidence\n" + json.dumps(summary, ensure_ascii=False))
        (directory / "slow-read-failure.json").write_text(full + "\n", encoding="utf-8")

    def _read_snapshot(self, process):
        directory = self.lab.directory
        shutdown, live = directory / SHUTDOWN_SNAPSHOT, directory / LIVE_SNAPSHOT
        if not shutdown.exists() and process is not None and process.poll() is None:
            # This bounded wait happens after the original assertion or read has failed.
            (directory / CAPTURE_REQUEST).touch()
            deadline = time.monotonic() + 0.5
            while not shutdown.exists() and not live.exists() and process.poll() is None:
                if time.monotonic() >= deadline:
                    break
                time.sleep(0.01)
        for path in (shutdown, live):
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                pass
        return {"point": "unavailable", "stop_reasons": ["unknown"], "capacity": None}

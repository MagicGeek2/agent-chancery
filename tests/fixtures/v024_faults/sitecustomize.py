"""Instrument native process and SQLite boundaries in isolated MCP tests."""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time


def install(config):
    directory = Path(config["directory"])
    ledger = directory / f"{os.getpid()}.jsonl"
    seen = set()

    def record(event, **fields):
        row = {"event": event, "pid": os.getpid(), "time_ns": time.monotonic_ns(), **fields}
        with ledger.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(row, separators=(",", ":")) + "\n")

    def gate(event, **fields):
        record(event, **fields)
        deadline = time.monotonic() + 12
        while not (directory / f"{event}.release").exists():
            if time.monotonic() >= deadline:
                record("gate-timeout", gate=event)
                os._exit(79)
            time.sleep(0.005)

    write_plan = config.get("write")

    class WitnessedWriter:
        def __init__(self, stream, provider, pid):
            self.stream = stream
            self.provider = provider
            self.child_pid = pid
            self.cut_pending = False

        def __getattr__(self, name):
            return getattr(self.stream, name)

        def write(self, data):
            if self.cut_pending:
                self.cut_pending = False
                raise BrokenPipeError("offline remaining bytes of interrupted frame")
            if write_plan and self.provider == write_plan["provider"] and "before-write" not in seen:
                try:
                    frame = json.loads(bytes(data))
                except (ValueError, UnicodeError):
                    frame = None
                if isinstance(frame, dict) and all(frame.get(k) == v for k, v in write_plan["match"].items()):
                    seen.add("before-write")
                    gate("before-write", provider=self.provider, child_pid=self.child_pid, frame=frame)
                    mode = write_plan["mode"]
                    if mode in {"zero", "partial"}:
                        size = write_plan.get("prefix_bytes", 0)
                        assert (mode == "zero" and size == 0) or (mode == "partial" and 0 < size < len(data))
                        written = self._write(data[:size]) if size else 0
                        assert written == size
                        record("write-fault", provider=self.provider, child_pid=self.child_pid, frame=frame,
                               written=written, prefix_hex=bytes(data[:written]).hex())
                        if written:
                            self.cut_pending = True
                            return written
                        raise BrokenPipeError("offline zero-byte native write")
            return self._write(data)

        def _write(self, data):
            written = self.stream.write(data)
            if written:
                record("native-bytes", provider=self.provider, child_pid=self.child_pid,
                       hex=bytes(data[:written]).hex())
            return written

    popen_init = subprocess.Popen.__init__

    def trace_popen(process, args, *positions, **options):
        argv = [os.fsdecode(arg) for arg in args] if isinstance(args, (list, tuple)) else []
        provider = Path(argv[0]).name if argv else None
        if provider not in {"codex", "codex-app-server", "kimi", "dsh"}:
            return popen_init(process, args, *positions, **options)
        probe = argv[1:] in (["--version"], ["-V"])
        facts = {"provider": provider, "argv": argv[1:], "version_probe": probe}
        record("process-attempt", **facts)
        if not probe and provider == config.get("launch") and "before-launch" not in seen:
            seen.add("before-launch")
            gate("before-launch", **facts)
        popen_init(process, args, *positions, **options)
        if not probe and process.stdin is not None:
            process.stdin = WitnessedWriter(process.stdin, provider, process.pid)
            record("process-start", provider=provider, child_pid=process.pid)

    subprocess.Popen.__init__ = trace_popen
    if not config.get("receipt"):
        return
    connect = sqlite3.connect

    class WitnessedConnection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            statement = " ".join(sql.split())
            raw = None
            if statement.startswith("INSERT INTO codex_evidence(") and parameters[8] == "native_record":
                raw = parameters[10]
            if statement.startswith("INSERT INTO codex_evidence_record("):
                raw = parameters[6]
            if "receipt-fault" not in seen and raw is not None:
                raw = json.loads(raw)
                if raw.get("direction") == "local" and raw.get("method") == "turn/start":
                    seen.add("receipt-fault")
                    gate("receipt-fault", record=raw)
                    raise sqlite3.OperationalError("offline Codex write receipt lost before insert")
            return super().execute(sql, parameters)

    def trace_connect(database, *args, **options):
        path = str(database)
        if path.startswith(config["database_uri"]):
            return connect(database, *args, **(options | {"factory": WitnessedConnection}))
        return connect(database, *args, **options)

    sqlite3.connect = trace_connect


if plan := os.environ.get("CHANCERY_V024_TRACE"):
    install(json.loads(plan))

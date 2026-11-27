"""Read witnesses from the native process and write hooks used by MCP tests."""

import json
from collections import Counter
from pathlib import Path

from tests.contract.mcp_cases import eventually


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "v024_faults"


class NativeTrace:
    def __init__(self, lab, *, launch=None, write=None, receipt=False):
        self.directory = lab.directory / "native-trace"
        self.directory.mkdir()
        self.required = {}
        if launch:
            self.required["before-launch"] = 1
        if write:
            self.required["before-write"] = 1
            if write["mode"] in {"zero", "partial"}:
                self.required["write-fault"] = 1
        if receipt:
            self.required["receipt-fault"] = 1
        self.env = {"PYTHONPATH": str(FIXTURE), "CHANCERY_V024_TRACE": json.dumps({
            "directory": str(self.directory), "database_uri": (lab.root / "store/state.sqlite3").as_uri(),
            "launch": launch, "write": write, "receipt": receipt,
        })}
        lab.fault_checks.append((self.check, self.unreached_faults))

    def events(self, event=None):
        rows = [json.loads(line) for path in self.directory.glob("*.jsonl")
                for line in path.read_bytes().split(b"\n")[:-1]]
        return sorted((row for row in rows if event is None or row["event"] == event),
                      key=lambda row: row["time_ns"])

    def wait(self, event):
        return eventually(lambda: self.events(event), bool)[0]

    def release(self, event):
        (self.directory / f"{event}.release").touch()

    def traffic(self):
        return [row for row in self.events()
                if row["event"] == "native-bytes"
                or (row["event"] == "process-attempt" and not row["version_probe"])]

    def streams(self):
        streams = {}
        for row in self.events("native-bytes"):
            port = row["provider"], row["child_pid"]
            streams.setdefault(port, bytearray()).extend(bytes.fromhex(row["hex"]))
        return {port: bytes(written) for port, written in streams.items()}

    def check(self):
        events = self.events()
        failures = {event: expected for event, expected in self.required.items()
                    if sum(row["event"] == event for row in events) != expected}
        assert not failures and not self.events("gate-timeout"), (failures, events[-12:])

    def unreached_faults(self):
        hits = Counter(row["event"] for row in self.events())
        return [f"子进程见证 {event} ({hits[event]}/{expected})"
                for event, expected in self.required.items() if hits[event] < expected]

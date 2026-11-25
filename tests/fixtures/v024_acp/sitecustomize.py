"""Cut the next offline ACP write at a witnessed byte boundary."""

import json
import os
import subprocess
import time
from pathlib import Path


class CutWriter:
    def __init__(self, stream, config):
        self.stream = stream
        self.config = config
        self.state = "armed"

    def __getattr__(self, name):
        return getattr(self.stream, name)

    def write(self, data):
        if self.state == "short":
            self.state = "spent"
            raise BrokenPipeError("offline partial ACP frame")
        if self.state != "armed":
            return self.stream.write(data)
        try:
            message = json.loads(bytes(data))
        except (ValueError, UnicodeError):
            return self.stream.write(data)
        if not all(message.get(field) == value for field, value in self.config["match"].items()):
            return self.stream.write(data)

        size = self.config["prefix_bytes"]
        written = self.stream.write(data[:size]) if size else 0
        witness = Path(self.config["witness"])
        temporary = witness.with_suffix(".tmp")
        temporary.write_text(json.dumps({"written": written, "frame": message,
                                         "prefix_hex": bytes(data[:written]).hex()}))
        temporary.replace(witness)
        release = Path(self.config["release"])
        deadline = time.monotonic() + 6
        while not release.exists():
            if time.monotonic() >= deadline:
                os._exit(78)
            time.sleep(.005)
        if size:
            self.state = "short"
            return written
        self.state = "spent"
        raise BrokenPipeError("offline zero-byte ACP frame")


def install(config):
    popen_init = subprocess.Popen.__init__

    def traced_popen(process, args, *positions, **options):
        popen_init(process, args, *positions, **options)
        if (isinstance(args, (list, tuple)) and Path(args[0]).name in {"kimi", "dsh"}
                and process.stdin is not None):
            process.stdin = CutWriter(process.stdin, config)

    subprocess.Popen.__init__ = traced_popen


if fault := os.environ.get("CHANCERY_V024_ACP_CUT"):
    install(json.loads(fault))

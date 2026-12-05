"""Codex queue CLI and its direct receipt."""

import os
from pathlib import Path
import re
import shutil
import subprocess
from time import monotonic_ns

from chancery.native.env import clean_child_env

from .codex_wait import uuid

_RECEIPT = re.compile(r"Queued message ([0-9a-fA-F-]{36}) for thread ([0-9a-fA-F-]{36})\.")
QUEUE_TIMEOUT = 4
RECEIPT_BYTES = 4096


def _receipt_output(raw):
    return {"stdout": raw[:RECEIPT_BYTES].decode("utf-8", errors="backslashreplace"),
            "stdout_truncated": len(raw) > RECEIPT_BYTES}


def host_context(env):
    home = Path(env.get("CODEX_HOME") or "~/.codex").expanduser().resolve()
    sqlite_home = env.get("CODEX_SQLITE_HOME")
    return {"home": str(home), "sqlite_home": str(Path(sqlite_home).resolve()) if sqlite_home else None}


class Wire:
    def __init__(self, settings):
        self.cwd = os.getcwd()
        self.env = clean_child_env()
        self.context = host_context(self.env)
        self.env["CODEX_HOME"] = self.context["home"]
        cmd = settings.get("codex_queue_binary", "codex")
        self.binary = shutil.which(cmd, path=self.env.get("PATH")) or cmd

    def identity(self):
        binary = os.path.abspath(self.binary) if os.sep in self.binary else self.binary
        return {**self.context, "binary": binary}

    def enqueue(self, thread, text, deadline_ns):
        remaining = (deadline_ns - monotonic_ns()) / 1e9
        if remaining <= 0:
            return {"state": "unknown", "queue_message_id": None, "reason": "queue_send_deadline_elapsed"}
        try:
            run = subprocess.run([self.binary, "queue", "--thread", thread, "--message", text],
                                 cwd=self.cwd, env=self.env, capture_output=True,
                                 timeout=min(QUEUE_TIMEOUT, remaining), check=False)
        except OSError:
            # subprocess.run can also fail while collecting a started child's reply.
            return {"state": "unknown", "queue_message_id": None, "reason": "queue_execution_unconfirmed"}
        except subprocess.TimeoutExpired as exc:
            return {**_receipt_output(exc.stdout or b""), "state": "unknown",
                    "queue_message_id": None, "reason": "queue_timeout"}
        evidence = {"returncode": run.returncode, **_receipt_output(run.stdout)}
        line = evidence["stdout"].removesuffix("\n").removesuffix("\r")
        match = None if evidence["stdout_truncated"] else _RECEIPT.fullmatch(line)
        if run.returncode == 0 and match and uuid(match[1]) and uuid(match[2]) == thread:
            return {**evidence, "state": "queued", "queue_message_id": uuid(match[1]), "reason": "queue_cli_receipt"}
        return {**evidence, "state": "unknown", "queue_message_id": None, "reason": "queue_receipt_unconfirmed"}

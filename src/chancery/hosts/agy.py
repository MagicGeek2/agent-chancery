"""Antigravity's native background command and its original stdio owner."""

import json
import os
from pathlib import Path
import re
import shlex
import subprocess

from chancery.native.process import process_identity
from .render import WATCH_REHANG, notification_entry, wait_entry


_NATIVE_COMMANDS = frozenset({"agy", "antigravity-cli"})
_SESSION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}\Z")


def session_id():
    value = os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "")
    return value if _SESSION_ID.fullmatch(value) else None


def native_owner():
    """Identify the nearest native CLI ancestor without inspecting its arguments or environment."""
    try:
        snapshot = subprocess.check_output(["/bin/ps", "-axo", "pid=,ppid=,comm="], text=True, timeout=.5)
        parents = {}
        for line in snapshot.splitlines():
            fields = line.split(maxsplit=2)
            if len(fields) == 3 and fields[0].isdigit() and fields[1].isdigit():
                parents[int(fields[0])] = int(fields[1]), Path(fields[2]).name
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    pid = os.getppid()
    seen = set()
    while pid > 1 and pid in parents and pid not in seen:
        seen.add(pid)
        parent, command = parents[pid]
        if command in _NATIVE_COMMANDS:
            return process_identity(pid)
        pid = parent
    return None


def matches_owner(context):
    return bool(context) and json.loads(context) == native_owner()


def quota_route(service):
    from chancery.agents.quota_cache import registration_digest

    key = service.route_key("agy") if service else None
    return registration_digest(key) if key and all(key.program) else None


def receipt(ref, row, command, state_dir, kinds, *, claim=None, status=None, caller_model=None, quota_service=None):
    ticket = row["ticket"]
    watch_arg = f"{ticket}.{claim}" if claim else ticket
    argv = [str(command), "hook", "watch", "--state-dir", str(state_dir), "--ticket", watch_arg]
    if caller_model and (digest := quota_route(quota_service)):
        # The shared key covers the whole registration, including restrictions
        # on other providers. The receiver obtains route_id from the task.
        binding = quota_service.binding
        argv.extend(("--caller-model", caller_model, "--agy-binary", quota_service.routes["agy"].path,
                     "--quota-route-digest", digest))
        for pair in binding.codex_pairs or ():
            argv.extend(("--codex-allow-permission", pair))
        if binding.kimi_mode:
            argv.extend(("--kimi-permission-mode", binding.kimi_mode))
        if binding.dsh_policy:
            argv.extend(("--dsh-permission-policy", binding.dsh_policy))
    active = row["state"] == "active"
    return {
        "mode": "event_wake", "host": "agy", "state": row["state"],
        "bound": active, "can_end_turn": False,
        "ticket": ticket, "events": list(kinds), "read": wait_entry(ref),
        **({"status_read": notification_entry(f"{ticket}.status.{status}")} if status else {}),
        "host_action": {"tool": "run_command", "arguments": {"CommandLine": shlex.join(argv), "WaitMsBeforeAsync": 500}},
        "hint": ("在原 Antigravity 对话启动后台命令。访问工作区外的受管二进制和状态目录时，请在沙箱外执行。"
                 "确认命令已在后台运行后即可结束本轮。 " + WATCH_REHANG),
    }

"""Observe the private app-server process tree without exposing command lines."""

import os
import re
import subprocess
from time import monotonic, sleep

from chancery.native.process import (
    ProcessExit, process_descendants, process_exit_state, process_group_has_exited, process_group_identity, process_identity,
)


_CHANCERY_SERVE = re.compile(r"(?:^|[/\s])chancery\s+serve(?:\s|$)")


class CodexProcessTree:
    def __init__(self, pid):
        self._root = process_group_identity(pid)
        self._children = {}
        self._complete_sample = False

    def sample(self):
        self._complete_sample = False
        if process_exit_state(self._root) is not ProcessExit.ALIVE:
            return
        descendants = process_descendants(self._root["pid"])
        if descendants is None:
            return
        complete = True
        observed = {}
        for pid, parent in descendants.items():
            identity = process_identity(pid)
            if identity is None:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    continue
                except OSError:
                    pass
                complete = False
                continue
            key = (pid, identity["birth"])
            role = self._children[key][2] if key in self._children else _child_role(pid)
            if process_identity(pid) == identity:
                observed[key] = identity, parent, role
            else:
                complete = False
        # Recheck the original launcher after sampling its descendants.
        if process_exit_state(self._root) is ProcessExit.ALIVE:
            self._children.update(observed)
            self._complete_sample = complete

    def report(self):
        children = []
        for identity, parent, role in self._children.values():
            state = process_exit_state(identity)
            children.append({"pid": identity["pid"], "parent_pid": parent, "role": role,
                             "exit_state": state.name.lower()})
        children.sort(key=lambda row: row["pid"])
        launcher = process_exit_state(self._root)
        if launcher is ProcessExit.ALIVE or any(child["exit_state"] == "alive" for child in children):
            tree_exit = "alive"
        elif (self._complete_sample and process_group_has_exited(self._root)
              and all(child["exit_state"] == "exited" for child in children)):
            tree_exit = "exited"
        else:
            tree_exit = "unknown"
        return {"process_tree_exit": tree_exit, "codex_child_processes": children}

    def wait_for_exit(self, timeout):
        deadline = monotonic() + timeout
        report = self.report()
        while report["process_tree_exit"] != "exited" and self._complete_sample:
            if (remaining := deadline - monotonic()) <= 0:
                break
            sleep(min(remaining, 0.025))
            report = self.report()
        return report


def _child_role(pid):
    try:
        args = subprocess.check_output(["ps", "-ww", "-p", str(pid), "-o", "args="], text=True, timeout=0.25)
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    return "chancery_mcp" if _CHANCERY_SERVE.search(args) else "native_child"

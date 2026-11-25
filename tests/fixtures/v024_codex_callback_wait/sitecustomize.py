"""Witness the wait loop reaching its change wait in an offline MCP subprocess."""

import os
from pathlib import Path


if marker := os.environ.get("CHANCERY_TEST_CODEX_WAIT_ENTERED"):
    from chancery.tasks import TaskService

    await_change = TaskService._await_change

    def witnessed_wait(service, version, remaining):
        Path(marker).touch()
        return await_change(service, version, remaining)

    TaskService._await_change = witnessed_wait

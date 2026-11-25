#!/usr/bin/env -S python3 -S -B
"""Replay the captured Codex replies using a per-thread native writer lock."""

from fcntl import LOCK_EX, LOCK_NB, flock
import os
from pathlib import Path
import subprocess

from peer import Peer, main


class SingleWriterPeer(Peer):
    writer = None

    def send(self, step, *, response_id=None):
        if arbitration := step.get("single_writer"):
            if self.writer is None:
                lock = Path(os.environ["CHANCERY_SINGLE_WRITER_LOCK"]).open("ab")
                try:
                    flock(lock.fileno(), LOCK_EX | LOCK_NB)
                except BlockingIOError:
                    lock.close()
                    step = {**step, "send": arbitration["conflict"], "source": arbitration["source"]}
                else:
                    self.writer = lock
            self.record("native_writer_arbitration", granted=self.writer is not None)
        if step.get("spawn_orphan_tool"):
            tool = subprocess.Popen(
                ["/bin/sleep", "20"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL, start_new_session=True,
            )
            self.record("orphan_tool_started", pid=tool.pid)
        super().send(step, response_id=response_id)


if __name__ == "__main__":
    raise SystemExit(main("codex", peer_factory=SingleWriterPeer))

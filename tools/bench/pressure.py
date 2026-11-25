"""Resource measurements and optional CPU and disk pressure for projection."""

import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sys
import time

LIMIT_NS = 3_000_000_000
EXPECTED_UPDATES = 280
now = time.monotonic_ns


def resources():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    try:
        load = os.getloadavg()
    except OSError:
        load = None
    return {"monotonic_ns": now(), "load": load, "user_s": usage.ru_utime, "system_s": usage.ru_stime,
            "rss_max_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            "major_faults": usage.ru_majflt, "block_in": usage.ru_inblock, "block_out": usage.ru_oublock}


def pressure(kind, directory):
    stop = False

    def stopping(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, stopping)
    start = resources()
    operations = byte_count = offset = 0
    if kind == "cpu":
        (directory / "cpu.ready").touch()
        while not stop:
            hashlib.pbkdf2_hmac("sha256", b"benchmark cpu", b"benchmark salt", 50000)
            operations += 1
    else:
        block = hashlib.shake_256(b"synthetic disk pressure").digest(256 * 1024)
        with (directory / "pressure.data").open("wb", buffering=0) as stream:
            fd = stream.fileno()
            os.ftruncate(fd, 64 * 1024 * 1024)
            (directory / "disk.ready").touch()
            while not stop:
                written = os.pwrite(fd, block, offset)
                if written != len(block):
                    raise OSError("partial pressure write")
                os.fsync(fd)
                operations += 1
                byte_count += written
                offset = (offset + written) % (64 * 1024 * 1024)
                time.sleep(.001)
    print(json.dumps({"kind": kind, "operations": operations, "bytes": byte_count,
                      "start": start, "end": resources()}))


if __name__ == "__main__":
    pressure(sys.argv[1], Path(sys.argv[2]))

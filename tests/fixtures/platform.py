"""Check sandbox capabilities needed by real native integration tests."""

import errno
from functools import cache
import socket
from subprocess import run

import pytest


@cache
def _sandbox_exec_blocked():
    result = run(["/usr/bin/sandbox-exec", "-p", "(version 1) (allow default)", "/usr/bin/true"],
                 capture_output=True, text=True, timeout=5)
    return result.returncode != 0 and "sandbox_apply: Operation not permitted" in result.stderr


def require_sandbox_exec():
    if _sandbox_exec_blocked():
        pytest.skip("the outer sandbox prevents sandbox-exec from installing its profile")


def require_loopback():
    with socket.socket(socket.AF_INET) as test:
        try:
            test.bind(("127.0.0.1", 0))
        except OSError as exc:
            if exc.errno in (errno.EPERM, errno.EACCES):
                pytest.skip("sandbox prevents IPv4 loopback binding")
            raise

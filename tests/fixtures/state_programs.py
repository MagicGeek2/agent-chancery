"""Exercise an alternate installation entry point without replacing the fixture CLI."""

from contextlib import contextmanager


@contextmanager
def use_command(lab, command):
    current = lab.command
    lab.command = command
    try:
        yield
    finally:
        lab.command = current

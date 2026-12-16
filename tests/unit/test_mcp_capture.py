"""Separate live MCP failure diagnostics from a completed child's evidence."""

from types import SimpleNamespace

from conftest import Mcp


def test_closed_peer_keeps_the_first_event_even_after_a_long_diagnostic(tmp_path):
    stderr = tmp_path / "mcp.stderr"
    event = '{"event":"retirement_recovery_failed","reason":"injected disk full"}'
    diagnostic = "usage scan failed\n" * 300 + "database is locked"
    stderr.write_text(event + "\n" + diagnostic, encoding="utf-8")
    process = SimpleNamespace(returncode=None)
    peer = Mcp(process, stderr, tmp_path)

    assert peer.error_output() == diagnostic[-4000:].strip()
    process.returncode = 0
    assert peer.error_output() == event + "\n" + diagnostic

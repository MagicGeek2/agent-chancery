"""Executable replacement in an existing Mode B connection."""

import json
import shlex

from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state


def _binary(lab, version, *, fail=False, slow=False, timeout=False):
    executable = lab.directory / "local-kimi"
    temporary = executable.with_suffix(".new")
    temporary.write_text(
        "#!/bin/sh\n"
        f'echo "$@" >> {shlex.quote(str(lab.directory / "calls"))}\n'
        'test "$1" = --version || exit 30\n'
        + ("sleep 0.12\n" if slow else "")
        + ("exec sleep 10\n" if timeout else "")
        + f"echo 'kimi {version}'\n"
        + ("exit 2\n" if fail else "")
    )
    temporary.chmod(0o700)
    temporary.replace(executable)
    return executable


def _calls(lab):
    return (lab.directory / "calls").read_text().splitlines()


def _installed(mcp):
    return mcp.call("info", section="installation", provider="kimi")["providers"]["kimi"]


def _programs(mcp, **kwargs):
    info = mcp.call("info", section="agents", provider="kimi", **kwargs)
    entry, = info["entries"]
    return entry["programs"]


def test_upgrade_shared_by_both_views_without_polling_or_persisting(default_lab):
    lab = default_lab
    path = _binary(lab, "1.2.3")
    mcp = lab.serve("--kimi-binary", path)
    assert _installed(mcp)["version"] == "kimi 1.2.3"
    assert _programs(mcp)[0]["version"] == "kimi 1.2.3"
    assert _calls(lab) == ["--version"]
    _binary(lab, "1.2.4", slow=True)
    assert _programs(mcp, refresh=False) == []
    mcp.call("list_delegates")
    assert _calls(lab) == ["--version"]
    pending = [mcp.begin_call("info", section="installation", provider="kimi") for _ in range(4)]
    for request in pending:
        status = mcp.receive_call(request)["providers"]["kimi"]
        assert status["version_probe_ok"] and status["version"] == "kimi 1.2.4"
    assert _programs(mcp, refresh=False)[0]["version"] == "kimi 1.2.4"
    assert _calls(lab) == ["--version"] * 2

    path.write_text(path.read_text().replace("1.2.4", "1.2.5"))
    version, = _programs(mcp)
    assert version["version"] == "kimi 1.2.5" and version["source"] == "version_refresh"
    assert _installed(mcp)["version"] == "kimi 1.2.5"
    assert _calls(lab) == ["--version"] * 3
    assert mcp.close() == 0
    with open_state(lab.root) as state, state.read() as db:
        recorded = [json.loads(row[0])["settings"]["version"] for row in db.execute(
            "SELECT value FROM state_meta WHERE ns='inventory' AND k GLOB 'program/*' "
            "AND json_extract(value,'$.provider')='kimi'"
        )]
        assert recorded == ["kimi 1.2.3"]


def test_failed_or_denied_replacement_never_returns_old_version(default_lab):
    lab = default_lab
    path = _binary(lab, "1.2.3")
    mcp = lab.serve("--kimi-binary", path)
    _binary(lab, "1.2.4", fail=True)
    assert _installed(mcp)["version"] is None
    assert not _installed(mcp)["version_probe_ok"]
    path.unlink()
    assert not _installed(mcp)["installed"]
    assert _calls(lab) == ["--version"] * 2
    with open_state(lab.root) as state:
        publish_policy(state, b'schema=1\n[delegation]\ndeny=["kimi"]',
                       expected_revision=read_file(lab.root).revision, source="policy_edit")
    _binary(lab, "1.2.6")
    assert _installed(mcp)["version"] is None
    assert _calls(lab) == ["--version"] * 2
    assert mcp.close() == 0


def test_discard_version_if_program_changes_during_probe(tmp_path, monkeypatch):
    from subprocess import CompletedProcess

    from chancery.agents import probe
    from chancery.agents.routes import Route

    path = tmp_path / "fixture"
    path.touch(mode=0o700)
    route = Route("kimi", str(tmp_path), "", str(path), "fixture")

    def replace_during_probe(argv, **kwargs):
        assert argv == [str(path), "--version"]
        assert 0 < kwargs["timeout"] <= probe.VERSION_SECONDS
        path.write_text("different program")
        return CompletedProcess(argv, 0, b"kimi 1.2.3", b"")

    monkeypatch.setattr(probe.subprocess, "run", replace_during_probe)
    assert probe.probe_replacement(route) is None


def test_change_of_symlink_target_timeout_and_recovery(default_lab):
    lab = default_lab

    def switch(version, *, timeout=False):
        target = _binary(lab, version, timeout=timeout)
        target = target.replace(lab.directory / version)
        link = lab.directory / "chosen"
        next_link = lab.directory / "pending"
        next_link.symlink_to(target)
        next_link.replace(link)
        return link

    mcp = lab.serve("--kimi-binary", switch("1.2.3"))
    assert _installed(mcp)["version"] == "kimi 1.2.3"
    switch("1.2.4", timeout=True)
    assert _installed(mcp)["version"] is None
    assert not _installed(mcp)["version_probe_ok"]
    assert _calls(lab) == ["--version"] * 2
    switch("1.2.5")
    assert _programs(mcp, refresh=False) == []
    assert _installed(mcp)["version"] == "kimi 1.2.5"
    assert _calls(lab) == ["--version"] * 3
    assert mcp.close() == 0


def test_failed_replacement_is_cached_by_file_identity_across_views(default_lab):
    lab = default_lab
    mcp = lab.serve("--kimi-binary", _binary(lab, "1.2.3"))
    assert _installed(mcp)["version"] == "kimi 1.2.3"
    _binary(lab, "1.2.4", fail=True)
    assert _programs(mcp, refresh=False) == []
    assert _calls(lab) == ["--version"]
    for _ in range(2):
        status = _installed(mcp)
        assert status["version"] is None and status["version_probe_ok"] is False
        failed, = _programs(mcp)
        assert failed["version"] is None and failed["source"] == "version_refresh"
        assert _calls(lab) == ["--version"] * 2
    # Same version text, new executable identity. A failed observation cannot mask recovery.
    _binary(lab, "1.2.4")
    assert _installed(mcp)["version"] == "kimi 1.2.4"
    assert _programs(mcp, refresh=False)[0]["version"] == "kimi 1.2.4"
    assert _calls(lab) == ["--version"] * 3
    assert mcp.close() == 0

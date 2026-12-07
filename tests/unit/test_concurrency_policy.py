from contextlib import closing
import json
from pathlib import Path

import pytest

from chancery.cli import main
from chancery.guide import render_skill
from chancery.policy.config import IGNORED_AGY, InvalidPolicy, ProviderConcurrency, parse_policy
from chancery.policy.store import policy_snapshot, read_file, publish_policy
from chancery.state import State
from chancery.state.v026_schema import has_operation_scheduling


@pytest.mark.parametrize("section", [
    "[delegation]\nconcurrency=true",
    "[delegation.concurrency]",
    "[delegation.concurrency]\nmax_open=0",
    "[delegation.concurrency]\nmax_open=true",
    "[delegation.concurrency]\nmax_open=-1",
    "[delegation.concurrency]\nmax_open=1.0",
    '[delegation.concurrency]\nmax_open="1"',
    "[delegation.concurrency]\nmax_open=1\nother=2",
    "[delegation.concurrency]\nmax_open=1\nproviders=[]",
    "[delegation.concurrency]\nmax_open=1\n[delegation.concurrency.providers.claude]\nmax_active=1",
    *["[delegation.concurrency]\nmax_open=2\n[delegation.concurrency.providers.codex]\n" + clause for clause in (
        "", "max_active=-1", "max_active=true", "max_active=1.0", 'max_active="1"', "max_active=2\nother=0",
        "max_active=0\nfirst_session_burst=1", "max_active=1\nfirst_session_burst=-1",
        "max_active=1\nfirst_session_burst=false", 'max_active=1\nfirst_session_burst="0"',
    )],
])
def test_concurrency_validates_full_document(section):
    with pytest.raises(InvalidPolicy, match="delegation.concurrency"):
        parse_policy(f"schema=1\n{section}\n".encode())


def test_concurrency_no_agy_filters_only_disabled_provider():
    data = b"""schema=1
[delegation]
max_active=0
[delegation.concurrency]
max_open=12
[delegation.concurrency.providers.codex]
max_active=6
first_session_burst=3
[delegation.concurrency.providers.kimi]
max_active=0
[delegation.concurrency.providers.agy]
max_active="not parsed by this build"
"""
    policy = parse_policy(data, include_agy=False)
    assert policy.diagnostics == (IGNORED_AGY,)
    assert policy.max_active == 0
    assert policy.concurrency.max_open == 12
    assert policy.concurrency.providers == {"codex": ProviderConcurrency(6, 3), "kimi": ProviderConcurrency(0)}
    with pytest.raises(InvalidPolicy, match="agy.max_active"):
        parse_policy(data)


def test_concurrency_cli_preview_apply_clear_disable_and_revision(tmp_path, monkeypatch, capsys):
    with closing(State(tmp_path / "state")) as state:
        initial = read_file(state.root)
        settings = b'[delegation]\nmax_active = 8\n[delegation.posture.kimi]\ntier = "balanced" # keep\n'
        initial = publish_policy(state, initial.data + settings, expected_revision=initial.revision, source="policy_edit")
        command = ["policy", "--state-dir", str(state.root), "concurrency"]
        edits = ["--max-open", "7", "--provider", "codex", "--max-active", "6", "--first-session-burst", "3"]
        assert main([*command, *edits]) == 0
        preview = capsys.readouterr().out
        assert "policy.toml (proposed)" in preview and "first_session_burst = 3" in preview
        assert "upper bound 7" in preview and "max_open=7" in preview and "global_max_active=8" in preview
        assert read_file(state.root).revision == initial.revision
        with state.read() as db:
            assert not has_operation_scheduling(db)
            assert db.execute("PRAGMA user_version").fetchone()[0] == 4

        assert main([*command, *edits, "--apply"]) == 0
        applied = json.loads(capsys.readouterr().out)
        assert applied["revision"] == read_file(state.root).revision
        assert main([*command, *edits, "--apply"]) == 0
        assert json.loads(capsys.readouterr().out) == applied
        assert policy_snapshot(state).document.concurrency.providers["codex"] == ProviderConcurrency(6, 3)
        assert b'tier = "balanced" # keep' in read_file(state.root).data
        for flags in (["--disable", "--clear-global"], ["--clear"], ["--max-active", "2"],
                      ["--provider", "codex", "--clear", "--first-session-burst", "0"],
                      ["--provider", "codex", "--max-active", "0"]):
            before = read_file(state.root)
            assert main([*command, *flags, "--apply"]) == 1
            assert read_file(state.root).revision == before.revision

        assert main([*command, "--provider", "codex", "--max-active", "3", "--apply"]) == 0
        assert policy_snapshot(state).document.concurrency.providers["codex"] == ProviderConcurrency(3, 3)
        assert main([*command, "--provider", "codex", "--clear", "--apply"]) == 0
        assert not policy_snapshot(state).document.concurrency.providers
        assert main([*command, "--clear-global", "--apply"]) == 0
        assert policy_snapshot(state).document.max_active is None
        assert main([*command, "--global-max-active", "0", "--apply"]) == 0
        assert main([*command, "--disable", "--apply"]) == 0
        policy = policy_snapshot(state).document
        assert policy.concurrency is None and policy.max_active == 0
        assert b'tier = "balanced" # keep' in read_file(state.root).data

        from chancery.policy import cli

        def race(state, data, *, expected_revision, source):
            publish_policy(state, read_file(state.root).data + b"\n# concurrent edit\n",
                           expected_revision=expected_revision, source=source)
            return publish_policy(state, data, expected_revision=expected_revision, source=source)

        monkeypatch.setattr(cli, "publish_policy", race)
        capsys.readouterr()
        assert main([*command, "--max-open", "5", "--apply"]) == 1
        assert "changed since preview" in capsys.readouterr().err
        assert policy_snapshot(state).document.concurrency is None


def test_bundled_skill_matches_renderer():
    path = Path(__file__).resolve().parents[2] / "resources/skills/agent-chancery/SKILL.md"
    assert path.read_bytes() == render_skill().encode()


def test_ps_new_policy_reads_schema_four_without_creating_an_extension(tmp_path, capsys):
    with closing(State(tmp_path / "state")) as state:
        current = read_file(state.root)
        publish_policy(state, current.data + b"\n[delegation.concurrency]\nmax_open=6\n",
                       expected_revision=current.revision, source="policy_edit")
        root = state.root

    def files():
        return {file.relative_to(root): (file.read_bytes(), file.stat().st_mtime_ns)
                for file in root.rglob("*") if file.is_file()}

    before = files()
    assert main(["ps", "--state-dir", str(root), "--json", "--all"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert (report["slots"]["max_open"], report["slots"]["open"], report["slots"]["waiting"]) == (6, 0, 0)
    assert report["tasks"] == [] and files() == before

"""Policy proposals must leave even a cold state root byte-for-byte intact."""

from contextlib import closing
from hashlib import sha256
import json
import shlex
import sys

import pytest

from chancery.cli import main
from chancery.policy import cli as policy_cli
from chancery.policy.store import read_file
from chancery.state.generation import open_state
from tests.contract.test_policy_impact import _manifest, _publish


def _cold_root(lab):
    with closing(open_state(lab.root)):
        pass
    before = _manifest(lab.root)
    assert not any(path.name.endswith(("-wal", "-shm")) for path in before)
    return before


def test_legacy_previews_and_cancelled_edit_do_not_open_a_writer(default_lab):
    lab = default_lab
    before = _cold_root(lab)
    editor = lab.directory / "editor.py"
    editor.write_text("import sys\nwith open(sys.argv[1], 'a') as f: f.write('\\n# proposal\\n')\n")
    env = {"EDITOR": shlex.join([sys.executable, str(editor)])}
    for args in [
        ("budget", "dsh", "--max-cost-usd-month", "5"),
        ("budget", "kimi", "--max-runs-5h", "10"),
        ("posture", "kimi", "workhorse"),
        ("concurrency", "--max-open", "6"),
        ("default", "codex", "native/native"),
        ("edit",),
    ]:
        result = lab.cli("policy", *args, "--state-dir", lab.root, input="no\n", env=env)
        assert result.returncode == 0 and result.stdout, (args, result.stderr)
        assert _manifest(lab.root) == before, args
    for args in [("budget", "dsh", "--max-cost-usd-month", "-5"), ("default", "codex", "invalid")]:
        result = lab.cli("policy", *args, "--state-dir", lab.root)
        assert result.returncode == 1 and not result.stdout
        assert _manifest(lab.root) == before


@pytest.mark.parametrize("command,options", [
    ("budget", ("dsh", "--max-cost-usd-month", "5", "--note", "Bearer fixture-secret")),
    ("posture", ("kimi", "workhorse")),
    ("concurrency", ("--max-open", "6")),
    ("default", ("codex", "read-only/never")),
    ("edit", ()),
])
def test_json_proposals_are_noninteractive_and_match_publication(default_lab, command, options):
    lab = default_lab
    before = _cold_root(lab)
    current = (lab.root / "policy.toml").read_bytes()
    if command == "edit":
        proposal = lab.directory / "candidate.toml"
        proposal.write_bytes(current + b"\n[delegation]\nmax_active = 1\n")
        options = ("--policy-file", proposal)
    argv = ("policy", command, *options, "--state-dir", lab.root, "--json")

    def run(*extra):
        result = lab.cli(*argv, *extra, env={"EDITOR": "nonexistent-editor"})
        assert result.returncode == 0, result.stderr
        assert "fixture-secret" not in result.stdout
        return json.loads(result.stdout)

    preview = run()
    assert preview["schema"] == "policy-preview/1" and preview["operation"] == command
    assert preview["applied"] is False and preview["changed"] is True
    assert preview["base_revision"] == sha256(current).hexdigest()
    if command == "budget":
        assert preview["cost_budget"]["windows"]["month"]["limit_usd"] == "5"
    assert _manifest(lab.root) == before
    published = run("--apply")
    assert published["revision"] == preview["proposed"]["revision"]
    for key in ("permissions", "delegation", "defaults"):
        assert published[key] == preview["proposed"][key]
    after = _manifest(lab.root)
    again = run()
    assert not again["changed"] and again["base_revision"] == published["revision"]
    assert _manifest(lab.root) == after


@pytest.mark.parametrize("options", [[], ["--apply"]])
def test_unchanged_proposal_rechecks_its_revision(default_lab, monkeypatch, capsys, options):
    root = default_lab.root
    _cold_root(default_lab)
    other = b"schema=1\n[delegation.budget.dsh]\nmax_runs_5h=3\n"

    def publish_between_reads(path):
        before = read_file(path)
        _publish(path, other)
        return before

    monkeypatch.setattr(policy_cli, "read_file", publish_between_reads)
    command = ["policy", "budget", "dsh", "--state-dir", str(root), "--clear", "--json", *options]
    assert main(command) == 1
    result = capsys.readouterr()
    assert not result.out and "changed since preview" in result.err
    assert read_file(root).data == other


def test_capability_edits_impact_and_stale_revision(default_lab):
    lab = default_lab
    before = _cold_root(lab)

    def invoke(*args, stale=False):
        result = lab.cli("policy", *args, "--state-dir", lab.root, "--json")
        assert result.returncode == int(stale), result.stderr
        body = json.loads(result.stdout)
        if stale:
            assert body["error"]["code"] == "stale_revision" and not body["applied"]
        return body

    command = ("capability", "set-tier", "--tier", "code", "--qualified", "gpt-6-astra:high",
               "--qualified", "kimi-code/k3", "--note", "review")
    preview = invoke(*command)
    assert _manifest(lab.root) == before and preview["impact"]["capabilities"]["changed"]
    revision = preview["base_revision"]
    applied = invoke(*command, "--apply", "--expected-revision", revision)
    assert applied["revision"] == preview["proposed"]["revision"]
    assert invoke("show")["capabilities"] == invoke("capability", "show")["capabilities"]
    tier, = applied["capabilities"]["tiers"]
    assert tier["qualified"] == [{"model": "gpt-6-astra", "effort": "high"}, {"model": "kimi-code/k3"}]
    assert not invoke(*command)["changed"]
    for options in (command, ("budget", "agy", "--max-cost-usd-24h", "4"),
                    ("edit", "--policy-file", lab.root / "policy.toml")):
        invoke(*options, "--apply", "--expected-revision", revision, stale=True)
    assert invoke("show")["revision"] == applied["revision"]
    selector = ("--model-origin", "openai", "--tier", "code")
    ban = ("capability", "ban", *selector, "--reason", "hold")
    assert invoke(*ban, "--apply")["capabilities"]["hard_bans"][0]["reason"] == "hold"
    assert not invoke(*ban)["changed"]
    assert invoke("capability", "unban", *selector, "--apply")["capabilities"] == applied["capabilities"]

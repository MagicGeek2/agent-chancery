"""Personal feedback stays outside both Mode B and the common inbox."""

import json

from chancery.state.generation import open_state
from tests.contract.test_policy_impact import _manifest


def test_observations_lifecycle(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    before = _manifest(lab.root)
    config = lab.directory / "config"
    env = {"CHANCERY_CONFIG_DIR": str(config)}

    def run(*args, expected=0):
        result = lab.cli("observations", *args, "--state-dir", lab.root, "--json", env=env)
        assert result.returncode == expected, result.stderr
        assert "private-path" not in result.stdout and "fixture-secret" not in result.stdout
        if not expected:
            assert len(result.stdout.splitlines()) == 1
            return json.loads(result.stdout)

    add = ("add", "--scenario", "screenshot", "--model-spec", "kimi-code/k3 [high]",
           "--summary", "wrong detail /private-path/secret", "--evidence-ref", "Bearer fixture-secret")
    assert not run(*add)["applied"]
    assert run("list") == {"count": 0, "items": []} and not config.exists()
    first, second = (run(*add, "--apply")["id"] for _ in range(2))
    assert first != second
    assert run("list")["count"] == 2
    journal = config / "model-observations.md"
    queue = config / "observations-pending.json"
    saved = queue.read_bytes()
    assert run("confirm", "--id", first)["applied"] is False
    assert not journal.exists() and saved == queue.read_bytes()
    journal.write_text("User notes\n")
    assert run("confirm", first, "--apply")["status"] == "confirmed"
    run("confirm", "--id", first, "--apply", expected=1)
    assert run("dismiss", "--id", second)["applied"] is False
    assert run("list")["count"] == 1
    assert run("dismiss", "--id", second, "--apply")["status"] == "dismissed"
    assert run("list")["items"] == []
    assert [r["status"] for r in json.loads(queue.read_text())] == ["confirmed", "dismissed"]
    text = journal.read_text()
    assert text.startswith("User notes\n") and text.count(first) == 1 and second not in text
    assert "kimi-code/k3" in text and "wrong detail" in text and "[redacted]" in text
    assert "private-path" not in text and "fixture-secret" not in text
    assert not list(lab.directory.rglob("issues.sqlite3"))
    assert _manifest(lab.root) == before


def test_config_precedence_and_state_root_guard(default_lab):
    lab = default_lab
    args = ("observations", "add", "--scenario", "a", "--model", "b", "--summary", "c",
            "--state-dir", lab.root, "--apply", "--json", "--config-dir")
    for directory in (lab.root, lab.root / "private"):
        assert lab.cli(*args, directory).returncode == 1
    assert not lab.root.exists()
    directory = lab.directory / "separate"
    env = {"CHANCERY_CONFIG_DIR": str(lab.root)}
    assert lab.cli(*args, directory, env=env).returncode == 0
    assert (directory / "observations-pending.json").exists() and not lab.root.exists()

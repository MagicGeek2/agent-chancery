"""Drive setup and the inventory CLI through the installed command."""

from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tomllib

from chancery.state import APPLICATION_ID


SENTINEL = "FAKE_PRIVATE_ENV_VALUE"
COMMAND = Path(sys.executable).with_name("chancery")


def cli(project, env, *args):
    result = subprocess.run([COMMAND, *args], cwd=project, env=env, text=True, capture_output=True, timeout=30)
    return result, json.loads(result.stdout) if result.stdout else {}


def fixture_env(tmp_path):
    home, commands = tmp_path / "home", tmp_path / "bin"
    home.mkdir()
    commands.mkdir()
    for family in ("codex", "claude", "kimi", "dsh"):
        path = commands / family
        program = f"""#!{sys.executable}
import json, pathlib, sys
args = sys.argv[1:]
if args == ['--version']:
    print({family!r} + ' 2.8.0')
elif args[:2] == ['login','status']:
    print('Logged in using an API key: {SENTINEL}', file=sys.stderr)
elif args[:2] == ['auth','status']:
    print(json.dumps({{'loggedIn': True, 'authMethod':'oauth_token','token':'{SENTINEL}'}}))
elif args[:2] == ['mcp','add']:
    src = pathlib.Path('.mcp.json')
    body = json.loads(src.read_text()) if src.exists() else {{}}
    pos = args.index('--')
    body.setdefault('mcpServers', {{}})['agent_chancery'] = {{
        'type': 'stdio', 'command': args[pos+1], 'args': args[pos+2:],
        'env': dict([args[args.index('-e')+1].split('=', 1)])
    }}
    src.write_text(json.dumps(body))
elif args[:1] == ['web']:
    pathlib.Path.home().joinpath('web-called').touch()
    sys.exit(1)
else:
    sys.exit(1)
"""
        path.write_text(program)
        path.chmod(0o700)
    return os.environ | {"HOME": str(home), "PATH": str(commands) + ":/usr/bin:/bin",
                         "CODEX_HOME": "", "KIMI_CODE_HOME": "", "DSH_HOME": "", "CLAUDE_CONFIG_DIR": ""}


def file_snapshot(root):
    return {str(path.relative_to(root)): (sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns)
            for path in root.rglob("*") if path.is_file()}


def unsupported_root(root, schema=4):
    (root / "store").mkdir(mode=0o700, parents=True)
    root.chmod(0o700)
    (root / "locks").mkdir(mode=0o700)
    (root / "locks/maintenance.lock").touch(mode=0o600)
    db = root / "store/state.sqlite3"
    with sqlite3.connect(db) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute(f"PRAGMA application_id={APPLICATION_ID}")
        connection.execute(f"PRAGMA user_version={schema}")
        connection.execute("CREATE TABLE preserved(value TEXT)")
        connection.execute("INSERT INTO preserved VALUES ('preserve')")
    connection.close()
    db.chmod(0o600)


def test_setup_dry_run_and_old_root_do_not_write(tmp_path):
    setup = tmp_path / "setup"
    project, root = setup / "project", setup / "state"
    project.mkdir(parents=True)
    env = fixture_env(setup)
    cmd = ("setup", "--client", "codex", "--state-dir", str(root), "--cc-switch", "yes")
    run, report = cli(project, env, *cmd, "--dry-run")
    assert run.returncode == 0, (report, run.stderr)
    assert report["files_changed"] == [] and not root.exists()
    assert not (Path(env["HOME"]) / "web-called").exists()
    assert SENTINEL not in run.stdout and "信任此文件夹吗" in run.stdout

    unsupported_root(root, schema=3)
    baseline = file_snapshot(root)
    run, report = cli(project, env, *cmd)
    assert run.returncode == 1 and report["root_classification"] == "abnormal"
    assert "supports only mode-b/1" in report["message"]
    assert file_snapshot(root) == baseline
    assert list(project.iterdir()) == []


def test_codex_setup_saves_only_changed_child_fields_and_reruns(tmp_path):
    project, root = tmp_path / "project", tmp_path / "state"
    project.mkdir()
    env = fixture_env(tmp_path)
    config = project / ".codex/config.toml"
    config.parent.mkdir()
    config.write_text(
        f'''# keep unrelated formatting
[mcp_servers.other]
command = "other"

[mcp_servers.agent_chancery]
command = "chancery"
args = ["serve", "--state-dir", "{root}"]

[mcp_servers.agent_chancery.env]
KEEP_USER_ENV = "{SENTINEL}"
'''
    )
    cmd = ("setup", "--client", "codex", "--state-dir", str(root), "--cc-switch", "no")
    run, report = cli(project, env, *cmd)
    assert run.returncode == 0, (report, run.stderr)
    assert set(report["checks"]) == {"local_self_check", "host_loaded", "available_candidates", "first_delegation"}
    assert report["checks"]["local_self_check"]["status"] == "passed"
    assert report["checks"]["host_loaded"]["status"] == "pending"
    assert "信任文件夹" in run.stdout and SENTINEL not in run.stdout + run.stderr
    text = config.read_text()
    assert text.startswith("# keep unrelated formatting\n[mcp_servers.other]\ncommand = \"other\"")
    item = tomllib.loads(text)["mcp_servers"]["agent_chancery"]
    assert item["env"]["KEEP_USER_ENV"] == SENTINEL and "PATH" in item["env"]
    backups = [path.read_text() for path in (project / ".agent-chancery-setup-backups").glob("*.json")]
    assert all(SENTINEL not in backup for backup in backups)
    records = [json.loads(backup) for backup in backups]
    [entry_backup] = [record for record in records if "prior_fields" in record]
    assert "env" not in {row["path"][0] for row in entry_backup["prior_fields"]
                         if row["path"][1:] != ["PATH"]}
    again, repeated = cli(project, env, *cmd)
    assert again.returncode == 0, (repeated, again.stderr)
    assert repeated["files_changed"] == [] and config.read_text() == text
    assert repeated["checks"]["local_self_check"]["state_root_id"] == report["checks"]["local_self_check"]["state_root_id"]

    # A new installation on PATH does not substitute for the pinned program.
    newer = tmp_path / "new-programs"
    newer.mkdir()
    (tmp_path / "bin" / "dsh").rename(newer / "dsh")
    new_env = env | {"PATH": str(newer) + ":" + env["PATH"]}
    missing, local = cli(project, new_env, "agents", "probe", "--state-dir", str(root), "--project", str(project))
    assert missing.returncode == 0, (local, missing.stderr)
    dsh_entry = next(item for item in local["entries"] if item["family"] == "dsh")
    assert [program["probe"] for program in dsh_entry["programs"]] == ["missing"]
    refreshed, report = cli(project, new_env, *cmd)
    assert refreshed.returncode == 0, (report, refreshed.stderr)
    assert report["programs"]["dsh"]["path"] == str(newer / "dsh")
    assert report["programs"]["dsh"]["probe"] == "ok"


def test_claude_setup_preserves_existing_server_and_project_probe_selects_client(tmp_path):
    project, state = tmp_path / "project", tmp_path / "state"
    project.mkdir()
    env = fixture_env(tmp_path)
    original = {"other": {"command": "unrelated", "env": {"SECRET": SENTINEL}}}
    config = project / ".mcp.json"
    config.write_text(json.dumps({"mcpServers": original}))
    base = ("setup", "--state-dir", str(state), "--cc-switch", "no", "--client")
    claude, details = cli(project, env, *base, "claude")
    assert claude.returncode == 0, (details, claude.stderr)
    assert json.loads(config.read_text())["mcpServers"]["other"] == original["other"]
    assert SENTINEL not in claude.stdout
    codex, details = cli(project, env, *base, "codex")
    assert codex.returncode == 0, (details, codex.stderr)
    conf = project / ".codex/config.toml"
    conf.write_text(conf.read_text().replace(str(tmp_path / "bin" / "kimi"), str(tmp_path / "different-kimi")))
    probe = ("agents", "probe", "--state-dir", str(state), "--project", str(project))
    ambiguous, _ = cli(project, env, *probe)
    assert ambiguous.returncode == 1 and "--client" in ambiguous.stderr
    chosen, body = cli(project, env, *probe, "--client", "claude")
    assert chosen.returncode == 0 and body["inventory_present"]
    assert SENTINEL not in chosen.stdout + chosen.stderr

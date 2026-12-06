"""The private issue inbox through its storage and CLI entry points."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from io import StringIO
import json
import sqlite3
import stat
import sys

import pytest

from chancery.cli import main
from chancery.feedback.issues import IssueError, IssueStore


def issue(**values):
    return {"title": "Repeated reply", "category": "protocol", "severity": "low",
            "symptom": "The tool returns two replies.", "impact": "The caller retries.", **values}


def test_issue_merge_replay_retention_and_triage(tmp_path):
    path = tmp_path / "private" / "issues.sqlite3"
    store = IssueStore(path)
    assert store.list() == [] and not path.parent.exists()
    first = store.submit(issue(request_key="first", evidence_refs=[{"task_id": "task-0"}]))
    assert first == {"issue_id": 1, "status": "open", "merged": False, "occurrences": 1,
                     "fingerprint": first["fingerprint"]}
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
    assert store.submit(issue(request_key="first")) == first

    for number in range(1, 23):
        receipt = store.submit(issue(title="  Ｒｅｐｅａｔｅｄ  REPLY ", request_key=f"report-{number}", severity="high",
                                     evidence_refs=[{"task_id": f"task-{number}"}, {"task_id": f"task-{number}"}]))
        assert receipt["issue_id"] == 1 and receipt["merged"] and receipt["occurrences"] == number + 1
    saved = store.show(1)
    assert saved["severity"] == "high" and saved["title"] == "Repeated reply"
    assert saved["evidence_refs"] == [{"task_id": f"task-{n}"} for n in range(3, 23)]
    replay = store.submit(issue(request_key="report-22", severity="blocker"))
    assert replay["merged"] and replay["occurrences"] == 23 and store.show(1)["severity"] == "high"

    fixed = store.update(1, status="fixed", fixed_in="0.2.9", note="Verified with a fixture.")
    assert fixed["resolved_in_version"] == "0.2.9" and fixed["resolution_note"] == "Verified with a fixture."
    assert store.list() == [] and store.list(status="fixed") == [fixed] and store.list(include_closed=True) == [fixed]
    assert store.submit(issue(request_key="recurrence"))["issue_id"] == 2
    explicit = store.submit(issue(title="Alternative wording", merge_into=1, request_key="explicit"))
    assert explicit["issue_id"] == 1 and explicit["status"] == "fixed" and explicit["occurrences"] == 24


def test_concurrent_first_use_and_idempotent_retries(tmp_path):
    path = tmp_path / "private" / "issues.sqlite3"

    def submit(index):
        return IssueStore(path).submit(issue(request_key=f"run-{index % 12}", fingerprint="shared"))

    with ThreadPoolExecutor(max_workers=6) as pool:
        assert {item["issue_id"] for item in pool.map(submit, range(36))} == {1}
    assert IssueStore(path).show(1)["occurrences"] == 12
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT count(*) FROM issue_submission").fetchone() == (12,)


@pytest.mark.parametrize("values", [
    {"title": "x" * 121}, {"symptom": " "}, {"impact": 0}, {"category": "unexpected"}, {"severity": "urgent"},
    {"merge_into": True}, {"unrecognized": "data"}, {"evidence_refs": [{"workspace": "private"}]},
    {"evidence_refs": [{"task_id": "some/route"}]}, {"evidence_refs": [{"observed_at": "yesterday"}]},
])
def test_rejects_bad_fields_before_opening_database(tmp_path, values):
    path = tmp_path / "issues.sqlite3"
    with pytest.raises(IssueError):
        IssueStore(path).submit(issue(**values))
    assert not path.exists()


@pytest.mark.parametrize("value", [
    "Bearer sample-credential", 'api_key="sample-credential"', "token=sample-credential", "sk-" + "sample-credential",
    "DB_PASSWORD=raw", "OPENAI_API_KEY=raw", "GITHUB_TOKEN=raw", "CLIENT_SECRET=raw", '{"token": "raw"}',
    '{"BUILD_CLIENT_SECRET": "raw"}', "AGENT__API_TOKEN=raw", "报错（GITHUB_TOKEN=raw）", "GITHUB%5FTOKEN=raw",
    "/etc/hosts", "/var/log/x", "/tmp/foo", "/private/tmp/a", "/opt/bin/x", "/usr/local/bin", "/Library/example",
    "/System/example", "/Applications/example", "/root/example", "/foo/bar/baz", "file:/somewhere",
    r"C:\folder\data", r"\\host\share", "~example/project", "/Users/Example Person/project", "/home/Example Person/project",
    "/Users/Example%20Person/project",
])
def test_privacy_errors_do_not_include_input(tmp_path, value):
    path = tmp_path / "issues.sqlite3"
    with pytest.raises(IssueError) as error:
        IssueStore(path).submit(issue(impact=value))
    assert value not in str(error.value) and not path.exists()


@pytest.mark.parametrize("value", ["卡顿/重试", "取消/中断", "模型/强度", "model/effort", "/mcp", "/hooks", "/learn", "/neat"])
def test_issue_accepts_phrases_and_slash_commands(tmp_path, value):
    store = IssueStore(tmp_path / "inbox" / "issues.sqlite3")
    receipt = store.submit(issue(impact=value))
    assert store.show(receipt["issue_id"])["impact"] == value


@pytest.mark.parametrize("existing", [False, True])
def test_cli_rejects_unsafe_draft_before_opening_database(tmp_path, monkeypatch, capsys, existing):
    path = tmp_path / "inbox" / "issues.sqlite3"
    if existing:
        IssueStore(path).submit(issue())
    before = path.read_bytes() if existing else None

    def unexpected_connect(*args, **kwargs):
        pytest.fail("Rejected input tried to open SQLite")

    monkeypatch.setattr(sqlite3, "connect", unexpected_connect)
    for value, message in (("OPENAI_API_KEY=raw", "Possible credential"),
                           ("/Users/Example Person/project", "Local absolute path")):
        monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(issue(symptom=value))))
        assert main(["issue", "add", "--issues-db", str(path), "--stdin", "--json"]) == 1
        result = capsys.readouterr()
        assert message in result.err and value not in result.err and not result.out
    if existing:
        assert path.read_bytes() == before
    else:
        assert not path.parent.exists()


def test_stdin_env_override_home_redaction_and_cli_sort(tmp_path, monkeypatch, capsys):
    fake_home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(fake_home))
    env_path = tmp_path / "from-env" / "issues.sqlite3"
    monkeypatch.setenv("CHANCERY_ISSUES_DB", str(env_path))
    draft = issue(symptom="Using /Users/example/work fails.", impact="Delay in /home/example/project",
                  repro_hint="Use /Users/example", request_key="stdin-run")
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(draft)))
    assert main(["issue", "add", "--stdin", "--json"]) == 0
    first = json.loads(capsys.readouterr().out)
    assert first == {"issue_id": 1, "status": "open", "merged": False, "occurrences": 1,
                     "fingerprint": first["fingerprint"]}
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(draft | {"request_key": "stdin-recurrence"})))
    assert main(["issue", "add", "--stdin", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == first | {"merged": True, "occurrences": 2}
    assert main(["issue", "show", "#1", "--json"]) == 0
    saved = json.loads(capsys.readouterr().out)
    assert (saved["symptom"], saved["impact"], saved["repro_hint"]) == ("Using ~/work fails.", "Delay in ~/project", "Use ~")
    assert not fake_home.exists()

    other = tmp_path / "from-flag" / "issues.sqlite3"
    assert main(["issue", "--issues-db", str(other), "list", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == [] and not other.exists()
    assert main(["issue", "update", "1", "--status", "triaged", "--severity", "medium", "--json"]) == 0
    updated = json.loads(capsys.readouterr().out)
    assert updated == {"issue_id": 1, "merged": False, **{key: value for key, value in saved.items() if key != "id"},
                       "status": "triaged", "severity": "medium", "updated_at": updated["updated_at"]}
    IssueStore(env_path).submit(issue(title="More urgent", severity="blocker"))
    IssueStore(env_path).submit(issue(title="Lower priority", severity="low"))
    assert main(["issue", "list", "--limit", "2", "--json"]) == 0
    assert [item["id"] for item in json.loads(capsys.readouterr().out)] == [2, 1]


def test_default_is_user_level_and_existing_unprivate_directory_is_rejected(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("CHANCERY_ISSUES_DB", raising=False)
    store = IssueStore()
    assert store.path == tmp_path / "home/.local/state/agent-chancery/issues.sqlite3"
    assert store.submit(issue())["issue_id"] == 1
    loose = tmp_path / "loose"
    loose.mkdir(mode=0o755)
    loose.chmod(0o755)
    with pytest.raises(IssueError, match="0700"):
        IssueStore(loose / "issues.sqlite3").submit(issue())
    assert not (loose / "issues.sqlite3").exists()

"""Verify the write-only tool and the user skill installation through their public entry points."""

import os
from pathlib import Path

from chancery.feedback.issues import IssueStore
from chancery.feedback.review import review
from test_v026_user_setup import setup, setup_root, snapshot


REPO = Path(__file__).resolve().parents[2]


def test_report_issue_rejects_unsafe_drafts_before_sqlite_access(lab):
    path = lab.directory / "inbox" / "issues.sqlite3"
    guard = lab.directory / "sqlite-guard"
    guard.mkdir()
    (guard / "sitecustomize.py").write_text("""
import os
from pathlib import Path
import sqlite3

path = Path(os.environ['CHANCERY_ISSUES_DB'])
guard = Path(os.environ['ISSUE_SQLITE_GUARD'])
connect = sqlite3.connect

def checked_connect(database, *args, **kwargs):
    if os.fspath(database).split('?', 1)[0] in (str(path), path.as_uri()):
        (guard / 'opened').touch()
    return connect(database, *args, **kwargs)

sqlite3.connect = checked_connect
(guard / 'loaded').touch()
""", encoding="utf-8")
    mcp = lab.serve("--caller-family", "claude", client_name="claude-code", env={
        "CHANCERY_ISSUES_DB": str(path), "ISSUE_SQLITE_GUARD": str(guard),
        "PYTHONPATH": os.pathsep.join(map(str, (guard, REPO / "src"))),
    })
    assert (guard / "loaded").is_file()
    draft = {"title": "Review fixture", "category": "ux", "severity": "low",
             "symptom": "卡顿/重试", "impact": "重开 /mcp"}
    denied = ("DB_PASSWORD=raw", "OPENAI_API_KEY=raw", "GITHUB_TOKEN=raw", "CLIENT_SECRET=raw",
              '{"token": "raw"}', "/Users/Example Person/project", "/etc/hosts", "~example/project")
    for value in denied:
        error = mcp.call("report_issue", **(draft | {"symptom": value}))
        assert error["code"] == "invalid_params" and value not in str(error)
    assert not path.parent.exists()

    saved = IssueStore(path).submit(draft)
    assert mcp.call("report_issue", **(draft | {"symptom": denied[0]}))["code"] == "invalid_params"
    assert not (guard / "opened").exists()
    assert mcp.call("report_issue", **draft)["issue_id"] == saved["issue_id"]
    assert (guard / "opened").is_file()
    assert mcp.close() == 0


def test_report_issue_is_write_only_across_project_state_roots(lab):
    path = lab.directory / "inbox" / "issues.sqlite3"
    env = {"CHANCERY_ISSUES_DB": str(path), "PYTHONPATH": str(REPO / "src")}
    mcp = lab.serve("--caller-family", "claude", env=env, client_name="claude-code")
    tools = {item["name"]: item for item in mcp.request("tools/list")["result"]["tools"]}
    assert {name for name in tools if "issue" in name} == {"report_issue"}
    schema = tools["report_issue"]["inputSchema"]
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) == {"title", "category", "severity", "symptom", "impact"}
    assert {"issues_db", "status", "issue_id", "resolution_note"}.isdisjoint(schema["properties"])

    draft = {"title": "Reminder misses a wake", "category": "notifications", "severity": "medium",
             "symptom": "No reminder was delivered.", "impact": "An extra wait was required.",
             "fingerprint": "reminder-wake", "request_key": "first-encounter", "evidence_refs": [{"task_id": "task-a"}]}
    assert mcp.call("report_issue", **draft) == {
        "issue_id": 1, "status": "open", "merged": False, "occurrences": 1, "fingerprint": "reminder-wake",
    }
    assert mcp.call("report_issue", **draft)["occurrences"] == 1

    another_root = lab.directory / "another-state"
    other = lab.serve("--caller-family", "claude", root=another_root, env=env, client_name="claude-code")
    merged = other.call("report_issue", **(draft | {"request_key": "second-encounter", "severity": "high"}))
    assert merged == {"issue_id": 1, "status": "open", "merged": True, "occurrences": 2, "fingerprint": "reminder-wake"}
    assert other.call("issue_list")["code"] == "unknown_tool"
    assert other.call("info", section="issues")["code"] == "invalid_params"
    assert other.call("report_issue", **draft, issues_db="custom")["code"] == "invalid_params"
    secret = "Bearer sample-credential"
    denied = other.call("report_issue", **(draft | {"symptom": secret}))
    assert denied["code"] == "invalid_params" and secret not in str(denied)
    assert mcp.close() == other.close() == 0
    assert IssueStore(path).show(1)["severity"] == "high"
    assert not (lab.root / "issues.sqlite3").exists() and not (another_root / "issues.sqlite3").exists()
    group = next(item for item in review(lab.root)["performance"]["groups"] if item["tool"] == "report_issue")
    assert group["total_ms"]["count"] == 2 and group["total_ms"]["missing_evidence"] == 0


def test_user_setup_previews_then_installs_review_skill(setup_root):
    home, project, root, install, _ = setup_root
    before = snapshot(home), snapshot(project), snapshot(install)
    done, report = setup(setup_root, "--client", "codex", "--dry-run")
    assert done.returncode == 0, report
    client = report["clients"]["codex"]
    assert Path(client["skill"]["path"]).name == "agent-chancery"
    preview = client["review_skill"]
    assert preview["status"] == "planned" and Path(preview["path"]).name == "chancery-review"
    assert not root.exists() and before == (snapshot(home), snapshot(project), snapshot(install))

    done, report = setup(setup_root, "--client", "codex")
    assert done.returncode == 0, report
    installed = report["clients"]["codex"]["review_skill"]
    assert installed == preview | {"status": "installed"}
    skill = Path(installed["path"]) / "SKILL.md"
    assert skill.read_bytes() == (REPO / "resources/skills/chancery-review/SKILL.md").read_bytes()
    done, report = setup(setup_root, "--client", "codex")
    assert done.returncode == 0 and report["clients"]["codex"]["review_skill"]["status"] == "unchanged"
    assert report["files_changed"] == []

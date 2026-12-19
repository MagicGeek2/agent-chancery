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
from chancery.feedback.issues import IssueError, IssueStore, validate_submission


def issue(**values):
    return {"title": "Repeated reply", "category": "protocol", "severity": "low",
            "symptom": "The tool returns two replies.", "impact": "The caller retries.", **values}


def test_issue_submission_deduplicates_only_by_request_key(tmp_path):
    path = tmp_path / "private" / "issues.sqlite3"
    store = IssueStore(path)
    assert store.list() == [] and not path.parent.exists()
    first = store.submit(issue(request_key="first", evidence_refs=[{"task_id": "task-0"}]))
    assert first == {"issue_id": 1, "status": "open", "merged": False, "occurrences": 1,
                     "fingerprint": first["fingerprint"], "replayed": False}
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
    fixed = store.update(1, status="fixed", fixed_in="0.2.9", note="Verified with a fixture.")
    assert fixed["resolved_in_version"] == "0.2.9" and fixed["resolution_note"] == "Verified with a fixture."
    saved = store.show(1)
    assert store.list() == []
    assert [row["id"] for row in store.list(status="fixed")] == [1]
    assert [row["id"] for row in store.list(include_closed=True)] == [1]

    replay = store.submit(issue(title="Different report", request_key="first", fingerprint="different",
                                severity="blocker", evidence_refs=[{"task_id": "task-new"}]))
    assert replay == first | {"replayed": True}
    assert store.show(1) == saved

    second = store.submit(issue(request_key="second", fingerprint=first["fingerprint"], title="New report"))
    third = store.submit(issue(request_key="third", title="  Ｒｅｐｅａｔｅｄ  REPLY "))
    fourth = store.submit(issue())
    fifth = store.submit(issue())
    assert [second, third, fourth, fifth] == [first | {"issue_id": n} for n in range(2, 6)]
    assert [store.show(n)["title"] for n in range(1, 6)] == [
        "Repeated reply", "New report", "Ｒｅｐｅａｔｅｄ  REPLY", "Repeated reply", "Repeated reply",
    ]
    assert store.show(1) == saved


@pytest.mark.parametrize("target_status", ["fixed", "wontfix"])
def test_explicit_issue_merge_preserves_source_reports_and_target_triage(tmp_path, monkeypatch, target_status):
    path = tmp_path / "private" / "issues.sqlite3"
    store = IssueStore(path)
    refs = [{"task_id": f"task-{n}"} for n in range(25)]
    target = store.submit(issue(request_key="target", evidence_refs=refs[:8]))
    first = store.submit(issue(title="First source", request_key="first", evidence_refs=refs[16:], severity="medium"))
    second = store.submit(issue(title="Second source", request_key="second", evidence_refs=[*refs[8:16], refs[3]],
                                severity="high", repro_hint="Use the second fixture."))
    store.update(1, status=target_status, fixed_in="0.2.9", note="Target triage.")
    store.update(2, status="triaged", note="Source triage.")
    store.update(3, status="wontfix", note="Different source triage.")
    store.submit(issue(title="Unrelated open issue"))
    before = {n: store.show(n) for n in range(1, 5)}

    merged_at = "2040-01-02T03:04:05Z"
    monkeypatch.setattr("chancery.feedback.issues.utc_now", lambda: merged_at)
    receipt = store.merge([3, 2, 3], into=1, note="Same underlying symptom.")
    assert receipt == {"issue_id": 1, "status": target_status, "occurrences": 3, "severity": "high",
                       "merged_ids": [3, 2], "merged_at": merged_at}

    sources = [store.show(n) for n in (2, 3)]
    for source, original in zip(sources, (before[2], before[3]), strict=True):
        assert source == original | {"status": "merged", "merged_into": 1, "merged_at": merged_at,
                                     "merged_from_status": original["status"],
                                     "merge_note": "Same underlying symptom.", "merged_issues": []}
    expected_refs = [*refs[6:16], refs[3], *refs[16:]]
    saved = store.show(1)
    assert saved == before[1] | {"occurrences": 3, "severity": "high", "updated_at": merged_at,
                                 "evidence_refs": expected_refs, "merged_issues": saved["merged_issues"]}
    assert len(saved["merged_issues"]) == len(sources)
    for detail, source in zip(saved["merged_issues"], sources, strict=True):
        assert {**detail, "merged_issues": detail.get("merged_issues", [])} == source
    assert [row["id"] for row in store.list()] == [4]
    assert {row["id"] for row in store.list(status="merged")} == {2, 3}
    assert {row["id"] for row in store.list(include_closed=True)} == {1, 2, 3, 4}
    for original, key in ((target, "target"), (first, "first"), (second, "second")):
        assert store.submit(issue(request_key=key, severity="blocker")) == original | {"replayed": True}
    assert store.show(1) == saved and [store.show(n) for n in (2, 3)] == sources


def test_invalid_issue_merges_and_edits_leave_every_record_intact(tmp_path):
    store = IssueStore(tmp_path / "private" / "issues.sqlite3")
    for n in range(1, 5):
        store.submit(issue(title=f"Report {n}", severity="high" if n == 3 else "low"))
    store.merge([1], into=2)
    before = [store.show(n) for n in range(1, 5)]
    for sources, target in (([3, 4], 4), ([3, 900], 4), ([3, 1], 4), ([3], 900), ([3], 1),
                            ([3, 2], 4), ([3, True], 4), ([3, "2"], 4), ([3], False), ([], 4)):
        with pytest.raises(IssueError):
            store.merge(sources, into=target)
        assert [store.show(n) for n in range(1, 5)] == before
    with pytest.raises(IssueError):
        store.update(1, severity="blocker", note="Attempt to change the source.")
    with pytest.raises(IssueError):
        store.update(3, status="merged")
    with closing(sqlite3.connect(store.path)) as db, pytest.raises(sqlite3.IntegrityError, match="retained source"):
        # Older CLI versions update by ID without checking the merge relationship.
        db.execute("UPDATE issue SET status='open' WHERE id=1")
    assert [store.show(n) for n in range(1, 5)] == before


def test_concurrent_first_use_and_idempotent_retries(tmp_path):
    path = tmp_path / "private" / "issues.sqlite3"

    def submit(index):
        return IssueStore(path).submit(issue(request_key=f"run-{index % 12}", fingerprint="shared"))

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(submit, range(36)))
    created = [item for item in results if not item["replayed"]]
    assert len(created) == 12 and {item["issue_id"] for item in created} == set(range(1, 13))
    for key in range(12):
        receipts = results[key::12]
        [original] = [item for item in receipts if not item["replayed"]]
        assert original == {"issue_id": original["issue_id"], "status": "open", "merged": False, "occurrences": 1,
                            "fingerprint": "shared", "replayed": False}
        assert [item for item in receipts if item["replayed"]] == [original | {"replayed": True}] * 2
    rows = IssueStore(path).list()
    assert len(rows) == 12 and all(row["occurrences"] == 1 for row in rows)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT count(*) FROM issue_submission").fetchone() == (12,)


def test_legacy_issue_inbox_migrates_on_first_successful_write(tmp_path):
    path = tmp_path / "private" / "issues.sqlite3"
    path.parent.mkdir(mode=0o700)
    with closing(sqlite3.connect(path)) as db, db:
        # Released v0.2.9 schema, independent of the current write schema.
        db.executescript("""
            CREATE TABLE issue (
                id INTEGER PRIMARY KEY AUTOINCREMENT, fingerprint TEXT NOT NULL, title TEXT NOT NULL,
                category TEXT NOT NULL, severity TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'open',
                occurrences INTEGER NOT NULL DEFAULT 1, symptom TEXT NOT NULL, impact TEXT NOT NULL, repro_hint TEXT,
                evidence_refs_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                resolved_in_version TEXT, resolution_note TEXT
            );
            CREATE INDEX issue_fingerprint ON issue(fingerprint, status, id DESC);
            CREATE TABLE issue_submission (
                request_key TEXT PRIMARY KEY NOT NULL, issue_id INTEGER NOT NULL REFERENCES issue(id),
                merged INTEGER NOT NULL CHECK(merged IN (0,1))
            );
        """)
        created_at = "2026-01-01T00:00:00Z"
        db.executemany("""INSERT INTO issue(fingerprint,title,category,severity,status,occurrences,symptom,impact,
                          evidence_refs_json,created_at,updated_at,resolved_in_version,resolution_note)
                          VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""", [
            ("target-fingerprint", "Old target", "protocol", "medium", "fixed", 4,
             "Original target symptom.", "Caller retried.", '[{"task_id":"target-old"}]', created_at,
             created_at, "0.2.9", "Original processing note."),
            ("source-fingerprint", "Old source", "protocol", "high", "open", 3,
             "Original source symptom.", "Caller waited again.", '[{"task_id":"source-old"}]', created_at,
             created_at, None, None),
        ])
        db.executemany("INSERT INTO issue_submission VALUES (?,?,?)", [
            ("old-target-add", 1, 0), ("old-target-repeat", 1, 1), ("old-source-repeat", 2, 1),
        ])
        schema = db.execute("SELECT name, sql FROM sqlite_schema ORDER BY name").fetchall()
    path.chmod(0o600)
    store = IssueStore(path)

    old_bytes = path.read_bytes()
    assert [row["id"] for row in store.list()] == [2]
    target, source = store.show(1), store.show(2)
    assert target["occurrences"] == 4 and source["occurrences"] == 3
    assert path.read_bytes() == old_bytes
    with pytest.raises(IssueError):
        store.merge([2, 900], into=1)
    assert store.show(1) == target and store.show(2) == source
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT name, sql FROM sqlite_schema ORDER BY name").fetchall() == schema

    merged = store.merge([2], into=1)
    assert merged == {"issue_id": 1, "status": "fixed", "occurrences": 7, "severity": "high",
                      "merged_ids": [2], "merged_at": merged["merged_at"]}
    assert store.show(1)["resolution_note"] == "Original processing note."
    assert store.show(1)["evidence_refs"] == [{"task_id": "target-old"}, {"task_id": "source-old"}]
    assert store.show(2)["symptom"] == "Original source symptom."
    assert store.show(2)["updated_at"] == created_at
    with closing(sqlite3.connect(path)) as db:
        migrated_schema = db.execute("SELECT name, sql FROM sqlite_schema ORDER BY name").fetchall()
    assert migrated_schema != schema

    fresh = store.submit(issue(request_key="fresh", fingerprint="target-fingerprint"))
    assert fresh == {"issue_id": 3, "status": "open", "merged": False, "occurrences": 1,
                     "fingerprint": "target-fingerprint", "replayed": False}
    assert store.update(1, status="wontfix")["occurrences"] == 7
    before_replays = [store.show(n) for n in (1, 2, 3)]
    target_receipt = {"issue_id": 1, "status": "fixed", "merged": False, "occurrences": 4,
                      "fingerprint": "target-fingerprint", "replayed": True}
    source_receipt = {"issue_id": 2, "status": "open", "merged": False, "occurrences": 3,
                      "fingerprint": "source-fingerprint", "replayed": True}
    assert store.submit(issue(request_key="old-target-add")) == target_receipt
    assert store.submit(issue(request_key="old-target-repeat")) == target_receipt
    assert store.submit(issue(request_key="old-source-repeat")) == source_receipt
    assert store.submit(issue(request_key="fresh")) == fresh | {"replayed": True}
    assert [store.show(n) for n in (1, 2, 3)] == before_replays
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT name, sql FROM sqlite_schema ORDER BY name").fetchall() == migrated_schema
        assert db.execute("SELECT request_key, issue_id, merged FROM issue_submission ORDER BY request_key").fetchall() == [
            ("fresh", 3, 0), ("old-source-repeat", 2, 1), ("old-target-add", 1, 0), ("old-target-repeat", 1, 1),
        ]
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


@pytest.mark.parametrize("values", [
    {"title": "x" * 121}, {"symptom": " "}, {"impact": 0}, {"category": "unexpected"}, {"severity": "urgent"},
    {"merge_into": 1}, {"unrecognized": "data"}, {"evidence_refs": [{"workspace": "private"}]},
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
                     "fingerprint": first["fingerprint"], "replayed": False}
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(draft | {"request_key": "stdin-recurrence"})))
    assert main(["issue", "add", "--stdin", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == first | {"issue_id": 2}
    assert main(["issue", "show", "#1", "--json"]) == 0
    saved = json.loads(capsys.readouterr().out)
    assert (saved["symptom"], saved["impact"], saved["repro_hint"]) == ("Using ~/work fails.", "Delay in ~/project", "Use ~")
    assert not fake_home.exists()

    other = tmp_path / "from-flag" / "issues.sqlite3"
    assert main(["issue", "--issues-db", str(other), "list", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == [] and not other.exists()
    assert main(["issue", "update", "1", "--status", "triaged", "--severity", "medium", "--json"]) == 0
    updated = json.loads(capsys.readouterr().out)
    fields = {key: value for key, value in saved.items() if key not in {"id", "merged_issues"}}
    assert updated == fields | {"issue_id": 1, "merged": False, "status": "triaged", "severity": "medium",
                                "updated_at": updated["updated_at"]}
    IssueStore(env_path).submit(issue(title="More urgent", severity="blocker"))
    IssueStore(env_path).submit(issue(title="Lower priority", severity="low"))
    assert main(["issue", "list", "--limit", "2", "--json"]) == 0
    assert [item["id"] for item in json.loads(capsys.readouterr().out)] == [3, 1]


def test_cli_explicit_merge_shows_source_history_and_rejects_submission_merge(tmp_path, monkeypatch, capsys):
    path = tmp_path / "inbox" / "issues.sqlite3"
    monkeypatch.setenv("CHANCERY_ISSUES_DB", str(path))
    draft = issue(request_key="cli-target")
    for label in ("已提报", "已重放"):
        monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(draft)))
        assert main(["issue", "add", "--stdin"]) == 0
        result = capsys.readouterr()
        assert label in result.out and "#1" in result.out and not result.err

    with pytest.raises(SystemExit) as caught:
        main(["issue", "add", "--merge-into", "1"])
    assert caught.value.code == 2
    assert "--merge-into" in capsys.readouterr().err
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(issue(merge_into=1))))
    assert main(["issue", "add", "--stdin"]) == 1
    assert capsys.readouterr().err

    first = issue(title="First source", symptom="First source body.", impact="First source impact.")
    second = issue(title="Second source", symptom="Second source body.", severity="high")
    store = IssueStore(path)
    assert store.submit(first)["issue_id"] == 2
    assert store.submit(second)["issue_id"] == 3
    before = [store.show(n) for n in (1, 2, 3)]
    for value, message in (("Bearer sample-credential", "Possible credential"),
                           (str(tmp_path / "evidence" / "trace"), "Local absolute path")):
        assert main(["issue", "merge", "#3", "2", "--into", "#1", "--note", value, "--json"]) == 1
        result = capsys.readouterr()
        assert message in result.err and value not in result.err and not result.out
        assert [store.show(n) for n in (1, 2, 3)] == before
    assert main(["issue", "merge", "#3", "2", "--into", "#1", "--note", "Same issue.", "--json"]) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt == {"issue_id": 1, "status": "open", "occurrences": 3, "severity": "high",
                       "merged_ids": [3, 2], "merged_at": receipt["merged_at"]}

    for args, expected in (([], {1}), (["--all"], {1, 2, 3}), (["--status", "merged"], {2, 3})):
        assert main(["issue", "list", "--json", *args]) == 0
        assert {row["id"] for row in json.loads(capsys.readouterr().out)} == expected
    assert main(["issue", "show", "#2"]) == 0
    source_text = capsys.readouterr().out
    assert all(term in source_text for term in ("#1", "#2", first["symptom"], first["impact"]))
    assert main(["issue", "show", "1"]) == 0
    target_text = capsys.readouterr().out
    assert all(term in target_text for term in ("#2", "#3", first["symptom"], second["symptom"]))
    assert main(["issue", "show", "#1", "--json"]) == 0
    target = json.loads(capsys.readouterr().out)
    assert [source["id"] for source in target["merged_issues"]] == [2, 3]

    assert store.submit(issue(title="Subsequent source"))["issue_id"] == 4
    assert main(["issue", "merge", "4", "--into", "1"]) == 0
    assert "#4 已合并到 #1" in capsys.readouterr().out
    later = store.show(1)
    assert later["occurrences"] == 4 and later["merged_issues"][:2] == target["merged_issues"]
    assert later["merged_issues"][2]["id"] == 4 and later["merged_issues"][2]["merge_note"] is None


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


def test_executor_only_issue_evidence():
    refs = [{"provider": "grok", "caller_family": "codex"}]
    assert validate_submission(issue(evidence_refs=refs))["evidence_refs"] == refs
    with pytest.raises(IssueError):
        validate_submission(issue(evidence_refs=[{"caller_family": "grok"}]))

from hashlib import sha256
import json
from pathlib import Path
import subprocess
from zipfile import ZipFile

import pytest

from tools import lint_repo


REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def git_repo(tmp_path):
    subprocess.run(["git", "init", "--quiet", str(tmp_path)], check=True, capture_output=True)
    return tmp_path


def write(root, name, content):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    return path


def track(root, *paths):
    subprocess.run(
        ["git", "add", "--force", "--", *paths],
        cwd=root, check=True, capture_output=True,
    )


def reasons(findings, rule):
    assert findings
    assert all(finding.rule == rule for finding in findings)
    return [finding.reason for finding in findings]


def test_current_repo_passes_all_checks():
    findings = lint_repo.lint(REPO)
    assert not findings, "\n".join(map(str, findings))


def test_r7_rejects_negated_pending_requests_get(tmp_path):
    name = "tests/unit/test_protocol.py"
    write(tmp_path, name, """\
assert not reply.get("pending_requests")
if not fetch().get('pending_requests', []):
    pass
assert reply["pending_requests"] == []
assert "pending_requests" not in reply
assert reply.get("pending_requests") == []
assert not reply.get("other")
""")
    findings = lint_repo.check_r7(tmp_path)
    assert [(item.rule, item.path, item.line) for item in findings] == [("R7", name, 1), ("R7", name, 2)]


def test_r7_legacy_exception_covers_only_the_existing_assertion(tmp_path):
    name = "tests/contract/test_v024_acp_evidence.py"
    write(tmp_path, name, """\
def test_kimi_top_level_pending_limit_tracks_unconsumed_native_records(row):
    assert not row.get('pending_requests')
    assert not row.get('pending_requests')

def test_new_read(row):
    assert not row.get('pending_requests')
""")
    assert [(item.rule, item.line) for item in lint_repo.check_r7(tmp_path)] == [("R7", 3), ("R7", 6)]


def test_r8_rejects_darwin_stdio_patches_outside_transport_tests(tmp_path):
    name = "tests/unit/test_protocol.py"
    symbol = "DarwinStdio" + "Process"
    patch = "\n".join([
        f"process.{symbol} = fake",
        f"process.{symbol}: type = fake",
        f'monkeypatch.setattr(process, "{symbol}", fake)',
        f'monkeypatch.setattr("chancery.native.process.{symbol}", fake)',
        f'child_probe(lab, "process.{symbol} = subprocess.Popen")',
        f"original = process.{symbol}",
        'monkeypatch.setattr(process, "Popen", fake)',
        "",
    ])
    write(tmp_path, name, patch)
    write(tmp_path, "tests/unit/test_native_process.py", patch)
    findings = lint_repo.check_r8(tmp_path)
    assert sorted((item.rule, item.path, item.line) for item in findings) == [
        ("R8", name, line) for line in range(1, 6)
    ]


def test_r1_detects_private_text_and_cli_redacts_values(git_repo, monkeypatch, capsys):
    private = [
        "/Users/" + "sample person/work",
        "/home/" + "sample/work",
        r"C:\Users" + r"\sample person\work",
        "-----BEGIN " + "RSA PRIVATE KEY-----",
        "sk-" + "A" * 20,
        "ghp_" + "B" * 20,
        "github_pat_" + "C" * 20,
        "AIza" + "D" * 35,
        "fixture-contact@" + "sample.test",
    ]
    allowed = [
        "fixture@example.com", "fixture@example.invalid", "fixture@localhost",
        "fixture@invalid", "123+fixture@users.noreply.github.com",
    ]
    write(git_repo, "sample.txt", "\n".join(private + allowed))
    write(git_repo, "untracked.txt", private[4])
    write(git_repo, "blob.bin", b"\x00" + private[4].encode())
    write(git_repo, "archive.tar.gz", private[4])
    write(git_repo, "blob.zstd", private[4])
    track(git_repo, "sample.txt", "blob.bin", "archive.tar.gz", "blob.zstd")
    findings = lint_repo.check_r1(git_repo)
    reasons(findings, "R1")
    assert [(finding.path, finding.line) for finding in findings] == [
        ("sample.txt", number) for number in range(1, len(private) + 1)
    ]

    monkeypatch.setattr(lint_repo, "REPO_ROOT", git_repo)
    assert lint_repo.main([]) == 1
    output = capsys.readouterr().out
    assert "R1 sample.txt:5 possible API credential" in output
    assert all(value not in output for value in private)


def test_r1_exemption_is_limited_to_the_known_fixture_value(git_repo):
    name = "tests/fixtures/v025_program.py"
    sentinel = "sk-" + "offline-v025-7a2a4876d1c1"
    write(git_repo, name, sentinel + "\nsk-" + "Z" * 20)
    write(git_repo, "unrelated.txt", sentinel)
    track(git_repo, name, "unrelated.txt")
    assert [(finding.path, finding.line) for finding in lint_repo.check_r1(git_repo)] == [
        (name, 2), ("unrelated.txt", 1),
    ]


def test_r2_detects_tracked_notes_missing_ignore_and_excluded_fixture(git_repo):
    write(git_repo, ".gitignore", (
        "/docs/temp/*\n/docs/\\*待讨论决策.md\n/docs/\\*思路日志.md\n"
        "state.sqlite3\n*.tar.gz\n"
    ))
    note = "docs/temp/2026-01-02-tracked.md"
    write(git_repo, note, "private notes")
    track(git_repo, ".gitignore", note)

    findings = lint_repo.check_r2(git_repo)
    messages = reasons(findings, "R2")
    assert any(finding.path == note for finding in findings)
    assert any("expected shared ignore rule for .env" in reason for reason in messages)
    assert any("fixture is ignored: tests/fixtures/v024/v023-state.tar.gz" in reason for reason in messages)


def test_r3_validates_links_anchors_and_code_boundaries(git_repo):
    write(git_repo, "guide(folder(v1)).md", "# Guide\n")
    write(git_repo, "说明 文档.md", (
        "# 重复：标题！\n## 重复标题\n## 重复标题\n"
        "Setext & Heading\n================\n## Use `this_code`\n"
        '<a id="explicit"></a>\n'
    ))
    write(git_repo, "docs/start.md", (
        "# Local Heading\n"
        "[ok](../说明%20文档.md#重复标题-1)\n"
        "[ok](<../说明 文档.md#重复标题-2>)\n"
        "[ok](<../说明 文档.md#setext--heading>)\n"
        "[ok](<../说明 文档.md#use-this_code>)\n"
        "[ok](<../说明 文档.md#explicit>)\n"
        "[ok](../guide(folder(v1)).md)\n"
        "[ok](#local-heading) [external](https://example.com/missing) [email](mailto:fixture@example.com)\n"
        "An inline `<!--` delimiter and a footnote[^1].\n"
        "[^1]: This is prose.\n"
        "`` `[inline code](inline-missing.md) ``\n"
        "~~~md\n[example](fenced-missing.md)\n~~~\n"
        "> ```md\n> [example](quoted-fence-missing.md)\n> ```\n"
        "<!-- [comment](comment-missing.md) -->\n"
        "[broken file](missing.md)\n"
        "[broken anchor](../说明%20文档.md#重复标题-3)\n"
        "[reference][ref]\n"
        "[ref]: <../missing ref.md> \"title\"\n"
        '<a href="#html-missing">bad HTML anchor</a>\n'
    ))
    track(git_repo, "docs/start.md", "说明 文档.md", "guide(folder(v1)).md")
    findings = lint_repo.check_r3(git_repo)
    assert reasons(findings, "R3") == [
        "link does not point to a repository file: missing.md",
        "link anchor does not exist: ../说明%20文档.md#重复标题-3",
        "link does not point to a repository file: ../missing ref.md",
        "link anchor does not exist: #html-missing",
    ]


def test_r4_rejects_import_forms_and_standalone_launches(tmp_path):
    write(tmp_path, "src/chancery/tasks/new.py", (
        "import tests\n"
        "from tests.helpers import run\n"
        "from . import answer_conflicts\n"
        "import importlib as loader\n"
        "from importlib import import_module as load\n"
        "loader.import_module('tests.helpers')\n"
        "load(name='chancery.tasks.answer_conflicts')\n"
        "__import__('tests.helpers')\n"
        "import subprocess\n"
        "subprocess.run(['/opt/bin/codex-app-server', '--help'])\n"
        "subprocess.run(['codex', 'app-server', '--listen', 'stdio://'])\n"
        "subprocess.run('exec \"/opt/old build/codex-app-server\" --help', shell=True)\n"
    ))
    write(tmp_path, "bin/example", "#!/usr/bin/env python3\nfrom tests import example\n")
    write(tmp_path, "bin/shell", "#!/bin/sh\n# import tests\nexit 0\n")
    findings = lint_repo.check_r4(tmp_path)
    reasons(findings, "R4")
    assert sorted((finding.path, finding.line) for finding in findings) == [
        ("bin/example", 2),
        *(("src/chancery/tasks/new.py", line) for line in (1, 2, 3, 6, 7, 8, 10, 12)),
    ]


def test_r5_detects_missing_sources_duplicate_targets_and_unmapped_skills(tmp_path):
    write(tmp_path, "pyproject.toml", (
        '[tool.setuptools.data-files]\n'
        '"share/skills/example" = ["resources/skills/example/*.md", "resources/skills/example/SKILL.md"]\n'
        '"share/skills/example/references" = ["resources/skills/example/references/absent-*.md"]\n'
    ))
    write(tmp_path, "resources/skills/example/SKILL.md", "# Example\n")
    write(tmp_path, "resources/skills/example/references/overview.md", "# Overview\n")
    write(tmp_path, "resources/skills/example/generate.py", "")
    messages = reasons(lint_repo.check_r5(tmp_path), "R5")
    assert messages == [
        "duplicate installed target: share/skills/example/SKILL.md",
        "data-files pattern matches no files: resources/skills/example/references/absent-*.md",
        "unmapped skill Markdown",
    ]


def test_r5_detects_stale_python_modules_in_wheel(tmp_path):
    write(tmp_path, "src/chancery/active.py", "")
    wheel_path = tmp_path / "chancery-1-py3-none-any.whl"
    with ZipFile(wheel_path, "w") as wheel:
        wheel.writestr("chancery/active.py", "")
        wheel.writestr("chancery/retired.py", "")
        wheel.writestr("chancery-1.data/purelib/chancery/also_retired.py", "")
        wheel.writestr("chancery-1.data/data/share/agent-chancery/bootstrap/release.py", "")
    findings = lint_repo.check_clean_build_manifest(wheel_path, tmp_path)
    assert reasons(findings, "R5") == [
        "wheel module missing from source: chancery-1.data/purelib/chancery/also_retired.py",
        "wheel module missing from source: chancery/retired.py",
    ]


def test_r6_detects_fixture_and_provider_list_drift(tmp_path):
    native = "tests/fixtures/native"
    valid = b'{"frames":[{}]}'
    good_digest = sha256(valid).hexdigest()
    write(tmp_path, f"{native}/frames.json", valid)
    write(tmp_path, f"{native}/hash.json", b'{"frames":[]}')
    write(tmp_path, f"{native}/unlisted.json", valid)
    write(tmp_path, f"{native}/manifest.json", json.dumps({
        "frames.json": {"sha256": good_digest, "frames": 2},
        "hash.json": {"sha256": good_digest, "frames": 0},
        "missing.json": {"sha256": good_digest, "frames": 1},
    }))
    write(tmp_path, "tests/fixtures/v024/v023-state.tar.gz", b"wrong archive")
    write(tmp_path, lint_repo.MIGRATION_EXPECTED, json.dumps({"archive_sha256": good_digest}))
    write(tmp_path, lint_repo.USAGE_SOURCE, 'PROVIDERS = {"kimi-wire": "kimi", "agy-acp": "agy"}\n')
    write(tmp_path, lint_repo.USAGE_REFERENCE, "Provider 值为 `kimi`。\n其他地方提到 `agy`。\n")

    messages = reasons(lint_repo.check_r6(tmp_path), "R6")
    assert messages == [
        "fixture missing from manifest: unlisted.json",
        "manifest names a missing fixture: missing.json",
        "native fixture frame count differs from manifest",
        "native fixture SHA-256 differs from manifest",
        "migration archive SHA-256 differs from expected JSON",
        "missing Provider values: agy",
    ]

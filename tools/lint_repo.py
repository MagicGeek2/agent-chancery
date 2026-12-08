#!/usr/bin/env python3
"""Check repository contracts with Python's standard library and Git."""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
import re
import subprocess
import textwrap
import tomllib
import unicodedata
import zipfile
from collections import Counter
from dataclasses import dataclass
from html import unescape
from html.parser import HTMLParser
from importlib.util import resolve_name
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit


REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Finding:
    rule: str
    path: str
    line: int
    reason: str

    def __str__(self) -> str:
        message = f"{self.path}:{self.line} {self.reason}"
        for kind in ("private-key", "api-key"):
            message = PRIVACY_PATTERNS[kind].sub("[redacted]", message)
        return f"{self.rule} {message}"


def git(repo_root: Path, *args: str, data: bytes | None = None, codes=(0,)) -> bytes:
    result = subprocess.run(
        ["git", *args], cwd=repo_root, input=data, capture_output=True, check=False,
    )
    if result.returncode not in codes:
        raise OSError(f"git {args[0]} failed (exit {result.returncode})")
    return result.stdout


def tracked_files(repo_root: Path, *pathspecs: str) -> list[str]:
    raw = git(repo_root, "ls-files", "-z", "--", *pathspecs)
    return [os.fsdecode(path) for path in raw.split(b"\0") if path]


PRIVACY_PATTERNS = {
    "home-path": re.compile(
        r"/(?:Users|home)/[^/\\\r\n\"'<>{}:]+/"
        r"|[A-Za-z]:\\+Users\\+[^\\/\r\n\"'<>{}:]+\\+", re.IGNORECASE,
    ),
    "private-key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "api-key": re.compile(
        r"sk-[A-Za-z0-9_-]{20,}|ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AIza[0-9A-Za-z_-]{35}",
    ),
    "email": re.compile(
        r"[\w.%+\-]+@((?:[a-z0-9-]+\.)+[a-z]{2,}|localhost|invalid)(?![\w-]|\.[\w-])",
        re.IGNORECASE,
    ),
}
PRIVACY_REASONS = {
    "home-path": "possible absolute user home path",
    "private-key": "possible private key header",
    "api-key": "possible API credential",
    "email": "email address outside the allowed domains",
}
EMAIL_DOMAINS = {"users.noreply.github.com", "example.com", "example.invalid", "localhost", "invalid"}

# Exempt only an exact synthetic match, identified by file, detector and SHA-256.
PRIVACY_EXEMPTIONS = {
    ("tests/contract/test_v025_inventory.py", "email"): {
        # Non-deliverable fixture accounts exercise private account/card note handling.
        "55019fe69c70f4efe019d57bf05560976d49c3430eb3ee56ebcea1371ffd5ba4",
        "a9481cc46da4eabaa248b528050cc7d175fb914d21d2b20164a11acd95dc9788",
    },
    ("tests/fixtures/v025_program.py", "api-key"): {
        # Offline CLI sentinel verifies that a fake credential stays private.
        "5bb007b3d4bb76cd0c8b1d9a291ff5fa5d2b6e92fa7d72f5e95e3559ecb8e768",
    },
    ("tests/contract/test_report_issue_mcp.py", "home-path"): {
        # Invented home directory exercises privacy filtering through the MCP entry point.
        "6b093eb2bc26422e36150328e0e120243e4a10c05050b802e8aa9efcc3381b87",
    },
    ("tests/unit/test_feedback_issues.py", "home-path"): {
        # Invented home directories exercise issue input rejection and redaction.
        "6b093eb2bc26422e36150328e0e120243e4a10c05050b802e8aa9efcc3381b87",
        "4596537cb2abaf2b5c3ff8e13629b33e8f46fcfa2fe51125802b3fa6ddd78738",
        "2ad5466e87b4bda7e11e989d2eb18079579bc594164f5649033cebafc86c1fd3",
        "60bb6eb0156691ea59d37a465309707666aa5dca2ae97d41b6f62f295eacf045",
        "e8d095b1d4c3355f390ffb1c355285a1e5c304175744c61b22ed60da2a4ee459",
    },
    ("tests/unit/test_v029_wp1.py", "private-key"): {
        # Header-only examples carry the literal body "fixture".
        "3021d90eb9437b2d8f30e8363695c4418b5e5f1870801b5c317e9398ee0f572d",
        "03d104c669e3c7b6be7f989db8b12c8b910d3be8c1e2a73c9369d3cc0ba803b5",
    },
    ("tests/unit/test_v029_wp1.py", "email"): {
        # Reserved .test URL hosts in the userinfo redaction cases.
        "3f6f835c718a283ee0e564622a8f7ab8068ccd15d6bed1b30a7d4eb306fa132b",
        "a52e7c61b8c75fbecc3283ae788b6bc07315bd32bb9466db4b31b6cf62408cec",
    },
}


def file_text(raw: bytes) -> str | None:
    try:
        if raw.startswith((b"\xff\xfe\0\0", b"\0\0\xfe\xff")):
            return raw.decode("utf-32")
        if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
            return raw.decode("utf-16")
        if b"\0" not in raw:
            return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        pass
    return None


def check_r1(repo_root: Path) -> list[Finding]:
    findings = []
    for name in tracked_files(repo_root):
        path = repo_root / name
        if name.endswith((".tar.gz", ".zstd")) or not path.is_file():
            continue
        text = file_text(path.read_bytes())
        if text is None:
            continue
        for kind, pattern in PRIVACY_PATTERNS.items():
            exempt = PRIVACY_EXEMPTIONS.get((name, kind), ())
            for match in pattern.finditer(text):
                if kind == "email" and match[1].lower() in EMAIL_DOMAINS:
                    continue
                if exempt and hashlib.sha256(match[0].encode()).hexdigest() in exempt:
                    continue
                line = text.count("\n", 0, match.start()) + 1
                findings.append(Finding("R1", name, line, PRIVACY_REASONS[kind]))
    return findings


IGNORED_SAMPLES = (
    "docs/temp/2026-01-01-sample.md", ".env", "docs/*待讨论决策.md",
    "docs/*思路日志.md", "state.sqlite3",
)
TRACKABLE_FIXTURES = (
    "tests/fixtures/v024/v023-state.tar.gz",
    "tests/fixtures/usage/dsh-followup.session.v4.jsonl.zstd",
)


def check_r2(repo_root: Path) -> list[Finding]:
    findings = [
        Finding("R2", name, 1, "temporary documentation is tracked")
        for name in tracked_files(repo_root, "docs/temp")
    ]
    samples = IGNORED_SAMPLES + TRACKABLE_FIXTURES
    data = b"".join(os.fsencode(name) + b"\0" for name in samples)
    raw = git(
        repo_root, "-c", f"core.excludesFile={os.devnull}", "check-ignore",
        "--no-index", "--verbose", "-z", "--stdin", data=data, codes=(0, 1),
    )
    fields = iter(raw.split(b"\0")[:-1])
    matches = {
        os.fsdecode(name): (os.fsdecode(source), int(line), pattern.startswith(b"!"))
        for source, line, pattern, name in zip(fields, fields, fields, fields, strict=True)
    }
    for name in samples:
        source, line, negated = matches.get(name, (".gitignore", 1, True))
        if name in IGNORED_SAMPLES and (source != ".gitignore" or negated):
            findings.append(Finding("R2", ".gitignore", 1, f"expected shared ignore rule for {name}"))
        if name in TRACKABLE_FIXTURES and not negated:
            findings.append(Finding("R2", source, line, f"fixture is ignored: {name}"))
    return findings


FENCE = re.compile(r"^[ \t]*(?:>[ \t]*)*(?:(?:[-+*]|\d+[.)])[ \t]+)?(`{3,}|~{3,})(.*)$")
INLINE_CODE = re.compile(r"(?<![\\`])(`+)(?!`)((?:(?!\n[ \t]*\n)[\s\S])*?)(?<!`)\1(?!`)")
ATX = re.compile(r"^ {0,3}#{1,6}(?:[ \t]+(.*)|$)")
SETEXT = re.compile(r"^ {0,3}(?:=+|-+)[ \t]*$")
LINK_START = re.compile(r"(?=(?P<label>(?<!\\)\[(?:\\.|[^\[\]\\]|\[(?:\\.|[^\[\]\\])*\])*\]\())")
REFERENCE = re.compile(r"(?m)^ {0,3}\[(?!\^)(?:\\.|[^\]\n])+\]:[ \t]*(?:\n[ \t]*)?")
LINK_TITLE = re.compile(r'''\s*(?:(?:"[^"\n]*"|'[^'\n]*'|\([^()\n]*\))\s*)?\)''')
COMMENT_OR_INLINE_CODE = re.compile(r"<!--.*?(?:-->|\Z)|" + INLINE_CODE.pattern, re.S)
ANGLE_DESTINATION = re.compile(r"<((?:\\.|[^<>\n])*)>")
WHITESPACE = re.compile(r"[ \t]*(?:\n[ \t]*)?")


def blank(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def markdown_blocks(text: str) -> str:
    """Mask fenced code and comments while preserving offsets for diagnostics."""
    lines = []
    fence = ""
    for line in text.splitlines(keepends=True):
        match = FENCE.match(line)
        if fence:
            lines.append(blank(line))
            if match and match[1][0] == fence[0] and len(match[1]) >= len(fence) and not match[2].strip():
                fence = ""
        elif match and (match[1][0] != "`" or "`" not in match[2]):
            fence = match[1]
            lines.append(blank(line))
        else:
            lines.append(line)
    return COMMENT_OR_INLINE_CODE.sub(lambda match: match[0] if match[1] else blank(match[0]), "".join(lines))


class HtmlReferences(HTMLParser):
    def __init__(self, text: str):
        super().__init__()
        self.links: list[tuple[int, str]] = []
        self.anchors: set[str] = set()
        self.feed(text)
        self.close()

    def handle_starttag(self, tag, attrs):
        for key, value in attrs:
            if not value:
                continue
            if key == "id" or (tag == "a" and key == "name"):
                self.anchors.add(value)
            elif key in {"href", "src"}:
                self.links.append((self.getpos()[0], value))
            elif key == "srcset" and not value.startswith("data:"):
                for item in value.split(","):
                    if candidate := item.split():
                        self.links.append((self.getpos()[0], candidate[0]))


def link_destination(text: str, start: int) -> tuple[str, int] | None:
    start = WHITESPACE.match(text, start).end()
    if text.startswith("<", start):
        angle = ANGLE_DESTINATION.match(text, start)
        return (angle[1], angle.end()) if angle else None

    end, nesting = start, 0
    while end < len(text) and not text[end].isspace():
        char = text[end]
        if char == "\\" and end + 1 < len(text) and text[end + 1] in "()<>\\":
            end += 2
            continue
        if char == "(":
            nesting += 1
        elif char == ")":
            if not nesting:
                break
            nesting -= 1
        elif char in "<>":
            return None
        end += 1
    return (text[start:end], end) if not nesting else None


def unescape_destination(target: str) -> str:
    return re.sub(r"\\([^\w\s])", r"\1", target)


def markdown_links(text: str):
    for match in LINK_START.finditer(text):
        # The lookahead has no width so it can also find a linked image's own destination.
        start = match.end("label")
        dest = link_destination(text, start)
        if dest and LINK_TITLE.match(text, dest[1]):
            yield text.count("\n", 0, match.start()) + 1, unescape_destination(dest[0])
    for match in REFERENCE.finditer(text):
        dest = link_destination(text, match.end())
        if dest and dest[0]:
            yield text.count("\n", 0, match.start()) + 1, unescape_destination(dest[0])


def heading_slugs(text: str) -> set[str]:
    """Generate GitHub-style slugs from ATX and setext heading text."""
    used = set()
    previous = ""
    for line in text.splitlines():
        heading = ATX.match(line)
        title = (heading[1] or "") if heading else previous if SETEXT.match(line) else None
        if title is None:
            previous = line.strip() if line and not line.lstrip().startswith(("-", "*", ">", "[", "<")) else ""
            continue
        previous = ""
        title = re.sub(r"[ \t]+#+[ \t]*$", "", title)
        title = re.sub(r"!?\[([^\]]+)\](?:\([^)]*\)|\[[^\]]*\])", r"\1", title)
        title = INLINE_CODE.sub(lambda match: match[2], title)
        title = re.sub(r"</?[a-zA-Z][^>]*>", "", title)
        title = re.sub(r"(?<!\w)(_+)(\S(?:.*?\S)?)\1(?!\w)", r"\2", title)
        title = unescape(title).strip().lower()
        slug = "".join(
            "-" if char == " " else char for char in title
            if char in " -_" or unicodedata.category(char)[0] in "LMN"
        )
        candidate, count = slug, 1
        while candidate in used:
            candidate = f"{slug}-{count}"
            count += 1
        used.add(candidate)
    return used


def check_r3(repo_root: Path) -> list[Finding]:
    root = repo_root.resolve()
    findings = []
    anchors: dict[Path, set[str]] = {}
    for name in tracked_files(root):
        path = root / name
        if path.suffix.lower() != ".md" or not path.is_file():
            continue
        blocks = markdown_blocks(path.read_text(encoding="utf-8-sig"))
        visible = INLINE_CODE.sub(lambda match: blank(match[0]), blocks)
        html = HtmlReferences(visible)
        anchors[path.resolve()] = heading_slugs(blocks) | html.anchors
        for line, target in [*markdown_links(visible), *html.links]:
            try:
                parts = urlsplit(unescape(target))
            except ValueError:
                findings.append(Finding("R3", name, line, "invalid link destination"))
                continue
            if parts.scheme.lower() in {"http", "https", "mailto"} or (parts.netloc and not parts.scheme):
                continue
            relative = unquote(parts.path)
            base = root if relative.startswith("/") else path.parent
            try:
                resolved = (base / relative.lstrip("/")).resolve() if relative else path.resolve()
            except (OSError, RuntimeError, ValueError):
                findings.append(Finding("R3", name, line, "invalid local link path"))
                continue
            directory_link = relative.endswith("/") and not parts.fragment and resolved.is_dir()
            if parts.scheme or not resolved.is_relative_to(root) or not (resolved.is_file() or directory_link):
                findings.append(Finding("R3", name, line, f"link does not point to a repository file: {target}"))
                continue
            if not parts.fragment:
                continue
            if resolved not in anchors:
                contents = file_text(resolved.read_bytes()) or ""
                if resolved.suffix.lower() == ".md":
                    contents = markdown_blocks(contents)
                    rendered = INLINE_CODE.sub(lambda match: blank(match[0]), contents)
                    anchors[resolved] = heading_slugs(contents) | HtmlReferences(rendered).anchors
                else:
                    anchors[resolved] = HtmlReferences(contents).anchors
            if unquote(parts.fragment) not in anchors[resolved]:
                findings.append(Finding("R3", name, line, f"link anchor does not exist: {target}"))
    return findings


# Removed when the persistent Codex answer-conflict experiment was reverted.
RETIRED_MODULES = {"chancery.tasks.answer_conflicts"}
LEGACY_PROGRAM_NAME = r"codex-app-server(?:-[\w.-]+)?(?:\.exe)?"
LEGACY_EXECUTABLE = re.compile(
    r"""^\s*(?:(?:exec|(?:[^"'\s]*[/\\])?env)\s+)*"""
    r"""(?:"[^"\n]*[/\\]|'[^'\n]*[/\\]|["']?(?:[^"'\s]*[/\\])?)"""
    rf"""{LEGACY_PROGRAM_NAME}["']?(?=\s|$)"""
)
LEGACY_BASENAME = re.compile(LEGACY_PROGRAM_NAME)
# These exact AST expressions identify stored evidence and historical processes.
LEGACY_READS = {
    "src/chancery/agents/__init__.py": {"Path(item['path']).name != 'codex-app-server'"},
    "src/chancery/tasks/process_recovery.py": {"'codex-app-server' + _CODEX_RELEASE_SUFFIX"},
    "src/chancery/usage/report.py": {"('codex-app-server', ref['event_id'])"},
}


def is_legacy_read(path: str, node: ast.Constant, parent: ast.AST | None) -> bool:
    if path not in LEGACY_READS or parent is None:
        return False
    if isinstance(parent, ast.Dict) and path == "src/chancery/usage/report.py":
        return any(
            value is node and isinstance(key, ast.Constant) and key.value == "source_kind"
            for key, value in zip(parent.keys, parent.values)
        )
    return ast.unparse(parent) in LEGACY_READS[path]


def hardcodes_legacy_executable(value: str) -> bool:
    basename = re.split(r"[/\\]", value)[-1]
    return bool(LEGACY_EXECUTABLE.match(value) or LEGACY_BASENAME.fullmatch(basename))


def literal_arg(node: ast.Call, index: int, keyword: str):
    value = node.args[index] if len(node.args) > index else next(
        (arg.value for arg in node.keywords if arg.arg == keyword), None,
    )
    return value.value if isinstance(value, ast.Constant) else None


def absolute_module(name: str, package: str) -> str:
    try:
        return resolve_name(name, package)
    except ImportError:
        return name


def imports_in(tree: ast.AST, package: str):
    importlib_names = {"importlib"}
    builtins_names = {"builtins"}
    import_module_names = set()
    builtin_import_names = {"__import__"}
    nodes = list(ast.walk(tree))
    for node in nodes:
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "importlib":
                    importlib_names.add(alias.asname or alias.name)
                elif alias.name == "builtins":
                    builtins_names.add(alias.asname or alias.name)
                yield node, alias.name
        elif isinstance(node, ast.ImportFrom):
            module = absolute_module("." * node.level + (node.module or ""), package)
            yield node, module
            for alias in node.names:
                yield node, f"{module}.{alias.name}"
                if module == "importlib" and alias.name == "import_module":
                    import_module_names.add(alias.asname or alias.name)
                elif module == "builtins" and alias.name == "__import__":
                    builtin_import_names.add(alias.asname or alias.name)

    for node in nodes:
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
            import_module = func.attr == "import_module" and func.value.id in importlib_names
            builtin_import = func.attr == "__import__" and func.value.id in builtins_names
        else:
            import_module = isinstance(func, ast.Name) and func.id in import_module_names
            builtin_import = isinstance(func, ast.Name) and func.id in builtin_import_names
        if not (import_module or builtin_import):
            continue
        name = literal_arg(node, 0, "name")
        if not isinstance(name, str):
            continue
        if import_module:
            base = literal_arg(node, 1, "package")
            yield node, absolute_module(name, base if isinstance(base, str) else package)
        else:
            level = literal_arg(node, 4, "level")
            yield node, absolute_module("." * level + name, package) if type(level) is int and level > 0 else name


def check_r4(repo_root: Path) -> list[Finding]:
    findings = []
    roots = (repo_root / "src/chancery", repo_root / "bin")
    for directory in roots:
        for path in sorted(directory.rglob("*")):
            if not path.is_file() or any(part.startswith(".") or part == "__pycache__"
                                         for part in path.relative_to(directory).parts):
                continue
            if path.suffix != ".py":
                with path.open("rb") as stream:
                    if not re.match(rb"^#!.*\bpython(?:\d+(?:\.\d+)?)?\b", stream.readline()):
                        continue
            name = path.relative_to(repo_root).as_posix()
            try:
                tree = ast.parse(path.read_bytes(), filename=name)
            except SyntaxError as error:
                findings.append(Finding("R4", name, error.lineno or 1, "cannot parse Python source"))
                continue
            package = ".".join(path.relative_to(repo_root / "src").parent.parts) if directory == roots[0] else ""
            imports = list(imports_in(tree, package))
            # Both a from-import's parent and its member can refer to the same forbidden package.
            for line in sorted({
                node.lineno for node, module in imports
                if module == "tests" or module.startswith("tests.")
            }):
                findings.append(Finding("R4", name, line, "production code imports tests"))
            for line in sorted({
                node.lineno for node, module in imports
                if any(module == retired or module.startswith(retired + ".") for retired in RETIRED_MODULES)
            }):
                findings.append(Finding("R4", name, line, "production code imports a retired module"))
            for parent in ast.walk(tree):
                for node in ast.iter_child_nodes(parent):
                    if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                            and hardcodes_legacy_executable(node.value) and not is_legacy_read(name, node, parent)):
                        findings.append(Finding("R4", name, node.lineno, "hardcoded standalone Codex executable"))
    return findings


def check_r5(repo_root: Path) -> list[Finding]:
    config = "pyproject.toml"
    pyproject = repo_root / config
    try:
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))["tool"]["setuptools"]["data-files"]
    except (OSError, ValueError, KeyError, TypeError):
        return [Finding("R5", config, 1, "cannot read [tool.setuptools.data-files]")]
    if not isinstance(data, dict):
        return [Finding("R5", config, 1, "[tool.setuptools.data-files] must be a table")]

    findings = []
    targets = set()
    mapped_skills = set()
    skill_source = repo_root / "resources/skills"
    for directory, patterns in data.items():
        target_dir = PurePosixPath(directory)
        if target_dir.is_absolute() or ".." in target_dir.parts:
            findings.append(Finding("R5", config, 1, f"invalid data-files directory: {directory}"))
            continue
        if not isinstance(patterns, list) or not all(isinstance(item, str) for item in patterns):
            findings.append(Finding("R5", config, 1, f"expected data-files patterns for {directory}"))
            continue
        for pattern in patterns:
            if not pattern or Path(pattern).is_absolute() or ".." in Path(pattern).parts:
                findings.append(Finding("R5", config, 1, f"invalid data-files pattern: {pattern}"))
                continue
            try:
                matches = [path for path in sorted(repo_root.glob(pattern)) if path.is_file()]
            except (ValueError, NotImplementedError):
                findings.append(Finding("R5", config, 1, f"invalid data-files pattern: {pattern}"))
                continue
            if not matches:
                findings.append(Finding("R5", config, 1, f"data-files pattern matches no files: {pattern}"))
            for path in matches:
                target = target_dir / path.name
                if target in targets:
                    findings.append(Finding("R5", config, 1, f"duplicate installed target: {target}"))
                targets.add(target)
                if path.suffix == ".md" and path.is_relative_to(skill_source):
                    expected = PurePosixPath("share/skills") / path.relative_to(skill_source).as_posix()
                    if target != expected:
                        findings.append(Finding("R5", config, 1, f"skill must be installed as {expected}"))
                    else:
                        mapped_skills.add(path)
    # generate.py is a source generator. Skill coverage applies to the rendered Markdown.
    for path in sorted(skill_source.rglob("*.md")):
        if path.is_file() and path not in mapped_skills:
            findings.append(Finding("R5", path.relative_to(repo_root).as_posix(), 1, "unmapped skill Markdown"))
    return findings


def check_clean_build_manifest(wheel_path: Path, repo_root: Path) -> list[Finding]:
    """Reject importable wheel modules without a corresponding file under src/."""
    label = wheel_path.name
    try:
        with zipfile.ZipFile(wheel_path) as wheel:
            members = wheel.namelist()
    except (OSError, zipfile.BadZipFile):
        return [Finding("R5", label, 1, "cannot read wheel manifest")]

    findings = []
    for member in sorted(set(members)):
        parts = PurePosixPath(member).parts
        if not parts or not member.endswith(".py"):
            continue
        if parts[0].endswith(".data"):
            if len(parts) < 3 or parts[1] not in {"purelib", "platlib"}:
                continue
            parts = parts[2:]
        elif parts[0].endswith(".dist-info"):
            continue
        source = repo_root / "src"
        module = source.joinpath(*parts)
        if not module.resolve().is_relative_to(source.resolve()) or not module.is_file():
            findings.append(Finding("R5", label, 1, f"wheel module missing from source: {member}"))
    return findings


NATIVE_MANIFEST = "tests/fixtures/native/manifest.json"
MIGRATION_EXPECTED = "tests/fixtures/v024/v023-state-expected.json"
USAGE_REFERENCE = "resources/skills/agent-chancery/references/usage-reports.md"
USAGE_SOURCE = "src/chancery/usage/source.py"


def load_fixture_json(raw: bytes, name: str, findings: list[Finding]):
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError) as error:
        findings.append(Finding("R6", name, getattr(error, "lineno", 1), "invalid fixture JSON"))
        return None


def fixture_bytes(repo_root: Path, name: str, findings: list[Finding]) -> bytes:
    try:
        return (repo_root / name).read_bytes()
    except OSError:
        findings.append(Finding("R6", name, 1, "cannot read fixture file"))
        return b""


def check_native_manifest(repo_root: Path, findings: list[Finding]) -> None:
    raw = fixture_bytes(repo_root, NATIVE_MANIFEST, findings)
    manifest = load_fixture_json(raw, NATIVE_MANIFEST, findings)
    if not isinstance(manifest, dict):
        findings.append(Finding("R6", NATIVE_MANIFEST, 1, "manifest must map filenames to fixture metadata"))
        return

    directory = Path(NATIVE_MANIFEST).parent
    files = {
        path.name for path in (repo_root / directory).glob("*.json")
        if path.is_file() and path.name != Path(NATIVE_MANIFEST).name
    }
    for name in sorted(files - manifest.keys()):
        findings.append(Finding("R6", NATIVE_MANIFEST, 1, f"fixture missing from manifest: {name}"))
    for name in sorted(manifest.keys() - files):
        findings.append(Finding("R6", NATIVE_MANIFEST, 1, f"manifest names a missing fixture: {name}"))
    for name in sorted(files & manifest.keys()):
        path = (directory / name).as_posix()
        raw = fixture_bytes(repo_root, path, findings)
        entry = manifest[name]
        if not isinstance(entry, dict) or entry.get("sha256") != hashlib.sha256(raw).hexdigest():
            findings.append(Finding("R6", path, 1, "native fixture SHA-256 differs from manifest"))
        if isinstance(entry, dict) and "frames" in entry:
            document = load_fixture_json(raw, path, findings)
            frames = document.get("frames") if isinstance(document, dict) else document
            if not isinstance(frames, list) or type(entry["frames"]) is not int or len(frames) != entry["frames"]:
                findings.append(Finding("R6", path, 1, "native fixture frame count differs from manifest"))


def check_provider_values(repo_root: Path, findings: list[Finding]) -> None:
    try:
        tree = ast.parse((repo_root / USAGE_SOURCE).read_bytes(), filename=USAGE_SOURCE)
        value = next(
            node.value for node in tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "PROVIDERS" for target in node.targets)
        )
        choices = ast.literal_eval(value)
        if not isinstance(choices, dict) or not choices or not all(isinstance(item, str) for item in choices.values()):
            raise ValueError
    except (OSError, SyntaxError, StopIteration, ValueError, TypeError):
        findings.append(Finding("R6", USAGE_SOURCE, 1, "cannot read the literal PROVIDERS mapping"))
        return
    try:
        text = (repo_root / USAGE_REFERENCE).read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        findings.append(Finding("R6", USAGE_REFERENCE, 1, "cannot read usage reference"))
        return
    listing = re.search(r"Provider 值为[ \t]*(?P<values>[^。\n]*)", markdown_blocks(text))
    if not listing:
        findings.append(Finding("R6", USAGE_REFERENCE, 1, "missing the Provider value list"))
        return
    documented = set(re.findall(r"`([^`]+)`", listing["values"]))
    line = text.count("\n", 0, listing.start()) + 1
    if missing := set(choices.values()) - documented:
        findings.append(Finding("R6", USAGE_REFERENCE, line, f"missing Provider values: {', '.join(sorted(missing))}"))
    if extra := documented - set(choices.values()):
        findings.append(Finding("R6", USAGE_REFERENCE, line, f"unrecognized Provider values: {', '.join(sorted(extra))}"))


def check_r6(repo_root: Path) -> list[Finding]:
    findings = []
    check_native_manifest(repo_root, findings)
    migration = load_fixture_json(fixture_bytes(repo_root, MIGRATION_EXPECTED, findings), MIGRATION_EXPECTED, findings)
    archive = TRACKABLE_FIXTURES[0]
    digest = hashlib.sha256(fixture_bytes(repo_root, archive, findings)).hexdigest()
    if not isinstance(migration, dict) or migration.get("archive_sha256") != digest:
        findings.append(Finding("R6", archive, 1, "migration archive SHA-256 differs from expected JSON"))
    check_provider_values(repo_root, findings)
    return findings


def test_python_trees(repo_root: Path, rule: str, findings: list[Finding]):
    for path in sorted((repo_root / "tests").rglob("*.py")):
        name = path.relative_to(repo_root).as_posix()
        try:
            tree = ast.parse(path.read_bytes(), filename=name)
        except SyntaxError as error:
            findings.append(Finding(rule, name, error.lineno or 1, "cannot parse Python source"))
            continue
        yield name, tree


# These existing assertions check that no callback was published, including
# during projection lag and for DSH. They do not establish a known-empty list.
# Limit each exception to its test, receiver and existing number of assertions.
LEGACY_PENDING_ASSERTIONS = {
    "tests/contract/test_hosts.py": {
        ("test_desktop_dsh_automatic_reply_has_no_interaction_reminder", "mcp.call('status', task_id=task)"): 1,
    },
    "tests/contract/test_slow_read.py": {
        ("test_request_2_all_280_updates_within_original_window", "head"): 1,
    },
    "tests/contract/test_v024_acp_evidence.py": {
        ("test_kimi_top_level_pending_limit_tracks_unconsumed_native_records", "row"): 1,
    },
    "tests/contract/test_v024_codex_callbacks.py": {
        ("test_unsupported_or_unbound_native_requests_are_visible_and_get_one_safe_error", "status"): 1,
        ("test_account_notification_is_recorded_without_callback_reply", "status"): 1,
    },
    "tests/unit/test_codex_evidence_durability.py": {
        ("cold_read", "read_status(service, TASK)"): 2,
    },
    "tests/unit/test_codex_service_delivery.py": {
        ("test_codex_durable_callback_closure_is_pending_until_its_projection_applies", "head"): 1,
    },
    "tests/unit/test_codex_service_projection.py": {
        ("test_codex_deferred_approval_review_references_verified_native_scope", "head_before"): 1,
        ("test_codex_refuses_to_publish_an_approval_without_its_exact_arrival", "mcp.call('status', task_id=task)"): 1,
        ("test_codex_file_scope_requires_the_consumed_history_page", "mcp.call('status', task_id=receipt['task_id'])"): 1,
        ("test_codex_rejects_command_changed_before_the_approval_record_is_committed",
         "mcp.call('status', task_id=task)"): 1,
        ("test_codex_early_replay_of_written_reply_is_persisted_as_unrespondable", "head"): 1,
    },
}


def pending_assertion_scope(node, parents):
    in_assertion = False
    while node in parents:
        node = parents[node]
        if isinstance(node, ast.Assert):
            in_assertion = True
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return node.name if in_assertion else None
    return None


def check_r7(repo_root: Path) -> list[Finding]:
    findings = []
    for name, tree in test_python_trees(repo_root, "R7", findings):
        exceptions = Counter(LEGACY_PENDING_ASSERTIONS.get(name, {}))
        parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)} if exceptions else {}
        for node in ast.walk(tree):
            if not (isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not)
                    and isinstance(call := node.operand, ast.Call) and isinstance(call.func, ast.Attribute)
                    and call.func.attr == "get" and literal_arg(call, 0, "key") == "pending_requests"):
                continue
            if exceptions and len(call.args) == 1 and not call.keywords:
                key = (pending_assertion_scope(node, parents), ast.unparse(call.func.value))
                if exceptions[key] > 0:
                    exceptions[key] -= 1
                    continue
            findings.append(Finding("R7", name, node.lineno,
                                    'check pending_requests == [] or key absence explicitly'))
    return findings


DARWIN_TRANSPORT_TESTS = {"tests/unit/test_native_process.py"}
LEGACY_DARWIN_EMBEDDED_PATCHES: dict[str, dict[str, int]] = {
    "tests/contract/test_concurrency_pools.py": {"pipes": 1},
}


def patches_darwin_transport(node: ast.AST) -> bool:
    if isinstance(node, ast.Attribute):
        return node.attr == "DarwinStdioProcess" and isinstance(node.ctx, ast.Store)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "setattr":
        target = literal_arg(node, 0, "target")
        return (literal_arg(node, 1, "name") == "DarwinStdioProcess"
                or isinstance(target, str) and target.endswith(".DarwinStdioProcess"))
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "setattr":
        return literal_arg(node, 1, "name") == "DarwinStdioProcess"
    return False


def embedded_darwin_patch(node: ast.AST) -> bool:
    if not (isinstance(node, ast.Constant) and isinstance(node.value, str) and "DarwinStdioProcess" in node.value):
        return False
    try:
        embedded = ast.parse(textwrap.dedent(node.value))
    except SyntaxError:
        return False
    return any(patches_darwin_transport(inner) for inner in ast.walk(embedded))


def enclosing_function_name(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> str | None:
    while (node := parents.get(node)) is not None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return node.name
    return None


def check_r8(repo_root: Path) -> list[Finding]:
    findings = []
    for name, tree in test_python_trees(repo_root, "R8", findings):
        if name in DARWIN_TRANSPORT_TESTS:
            continue
        exceptions = Counter(LEGACY_DARWIN_EMBEDDED_PATCHES.get(name, {}))
        parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)} if exceptions else {}
        for node in ast.walk(tree):
            if patches_darwin_transport(node):
                findings.append(Finding("R8", name, node.lineno,
                                        "DarwinStdioProcess may only be patched in dedicated transport tests"))
            elif embedded_darwin_patch(node):
                if exceptions:
                    scope = enclosing_function_name(node, parents)
                    if scope is not None and exceptions[scope] > 0:
                        exceptions[scope] -= 1
                        continue
                findings.append(Finding("R8", name, node.lineno,
                                        "DarwinStdioProcess may only be patched in dedicated transport tests"))
    return findings


CHECKS = (check_r1, check_r2, check_r3, check_r4, check_r5, check_r6, check_r7, check_r8)


def lint(repo_root: Path) -> list[Finding]:
    findings = []
    for number, check in enumerate(CHECKS, 1):
        try:
            findings.extend(check(repo_root))
        except (OSError, UnicodeError) as error:
            findings.append(Finding(f"R{number}", ".", 1, f"cannot finish check ({type(error).__name__})"))
    return sorted(findings, key=lambda finding: (finding.rule, finding.path, finding.line, finding.reason))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, help="also validate a built wheel's Python module manifest")
    args = parser.parse_args(argv)
    findings = lint(REPO_ROOT)
    if args.wheel:
        findings.extend(check_clean_build_manifest(args.wheel, REPO_ROOT))
    for finding in findings:
        print(finding)
    return int(bool(findings))


if __name__ == "__main__":
    raise SystemExit(main())

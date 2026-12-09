"""Public excerpts from Codex progress events."""

import re
import shlex

from chancery.text import contains_credentials


_PROGRAM = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,119}\Z")
_DIFF_FILE_HEADER = re.compile(r"^diff --git a/[^\n]+ b/[^\n]+$", re.MULTILINE)
TOOL_ITEMS = frozenset({
    "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
    "collabAgentToolCall", "webSearch", "imageGeneration", "imageView",
})
TOOL_STATES = frozenset({"inProgress", "completed", "failed", "declined"})


def diff_file_count(diff: str) -> int | None:
    """Count sections in Codex's aggregate diff, including a rename as one file."""
    if not diff:
        return 0
    if _DIFF_FILE_HEADER.match(diff):
        # Hunk content carries a prefix, so only the section headers match.
        return sum(1 for _ in _DIFF_FILE_HEADER.finditer(diff))
    return None


def program_name(command):
    if not isinstance(command, str):
        return None
    try:
        lexer = shlex.shlex(command, posix=True, punctuation_chars=True)
        lexer.whitespace_split = True
        first = next(lexer, "")
    except ValueError:
        return None
    name = first.rsplit("/", 1)[-1]
    if _PROGRAM.fullmatch(name) and not contains_credentials(name):
        return name
    return None

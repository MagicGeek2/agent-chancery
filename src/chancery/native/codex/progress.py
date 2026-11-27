"""Public excerpts from Codex progress events."""

import re
import shlex


_CREDENTIAL = re.compile(
    r"authorization\s*[:=]|\bbearer\s+\S+|"
    r"(?:api[-_ ]?key|access[-_ ]?key|secret|password|passwd|token)\s*[:=]|"
    r"(?:credential|secret|password|token|api[-_]?key)[_-][A-Za-z0-9_-]+|"
    r"\b(?:sk-[A-Za-z0-9_-]{8,}|gh[pousr]_[A-Za-z0-9_]+|eyJ[A-Za-z0-9_-]+\.)|"
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    re.IGNORECASE,
)
_PROGRAM = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,119}\Z")
TOOL_ITEMS = frozenset({
    "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
    "collabAgentToolCall", "webSearch", "imageGeneration", "imageView",
})
TOOL_STATES = frozenset({"inProgress", "completed", "failed", "declined"})


def contains_credentials(text):
    return bool(_CREDENTIAL.search(text))


def commentary_excerpt(text):
    if isinstance(text, str) and text.strip() and not contains_credentials(text):
        return text[:300]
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

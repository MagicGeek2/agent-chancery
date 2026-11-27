"""Validate and project Agent notes for the MCP inventory."""

import json
import re
from unicodedata import normalize

from .routes import DISPLAY_NAMES

ACCOUNT_EMAIL = re.compile(r"[\w.!#$%&'*+/=?^`{|}~-]+@[\w-]+(?:\.[\w-]+)+")
LABEL_WORD = re.compile(r"[^\W_]+")
GENERIC_LABEL_WORDS = frozenset("""
    default official standard normal general public personal work test main primary backup
    agent provider account model profile config configuration
    默认 默认配置 官方 官方配置 通用 通用配置 标准 标准配置 普通 个人 工作 测试 主用 备用 配置
    账号 模型 默认账号 通用模型
""".split())
PUBLIC_LABEL_WORDS = frozenset(DISPLAY_NAMES) | {
    word.casefold() for name in DISPLAY_NAMES.values() for word in name.split()
} | {"acp", "mcp", "stdio", "app", "server", "chancery"} | GENERIC_LABEL_WORDS


def stored_labels(row, *, cards_allowed):
    return {
        "alias": json.loads(row["alias_json"]) if row["alias_json"] else None,
        "cc_switch": json.loads(row["cards_json"]) if cards_allowed and row["cards_json"] else None,
    }


def _match_text(value):
    return " ".join(normalize("NFKC", value).casefold().split())


def _private_label_pattern(text):
    words = LABEL_WORD.findall(text)
    alphanumeric = "".join(words)
    numbered_name = alphanumeric[:2].isalpha() and alphanumeric[2:].isdecimal()
    if (len(alphanumeric) < 4 and not numbered_name) or all(word in PUBLIC_LABEL_WORDS for word in words):
        return None
    pattern = re.escape(text)
    # Match a complete ASCII label without requiring spaces in CJK prose.
    if text[0].isascii() and text[0].isalnum():
        pattern = r"(?<![a-z0-9])" + pattern
    if text[-1].isascii() and text[-1].isalnum():
        pattern += r"(?![a-z0-9])"
    return re.compile(pattern)


def note_identifiers(entries, program_paths):
    paths = [("program path", path) for path in program_paths]
    labels = []
    for entry in entries:
        paths.append(("Agent home path", entry["home"]))
        if alias := entry["alias"]:
            labels.append(("Agent alias", alias["value"]))
        cards = entry["cc_switch"]
        if cards and isinstance(cards["value"], list):
            for card in cards["value"]:
                labels.extend((("CC Switch card name", card.get("name")), ("CC Switch card ID", card.get("card_id"))))
    identifiers = [
        (kind, re.compile(re.escape(text)))
        for kind, path in paths if isinstance(path, str) and (text := _match_text(path))
    ]
    for kind, label in labels:
        if isinstance(label, str) and (pattern := _private_label_pattern(_match_text(label))):
            identifiers.append((kind, pattern))
    return identifiers


def private_note_kind(value, identifiers):
    text = _match_text(value)
    if ACCOUNT_EMAIL.search(text):
        return "account email address"
    return next((kind for kind, pattern in identifiers if pattern.search(text)), None)


def public_note(note, identifiers):
    if note and note["value"] and not private_note_kind(note["value"], identifiers):
        return {key: note[key] for key in ("value", "source", "observed_at")}
    return None

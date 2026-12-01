"""Prepare excerpts from untrusted text for public progress and transcripts."""

import re


_CREDENTIAL = re.compile(
    r"authorization\s*[:=]|\bbearer\s+\S+|"
    r"(?:api[-_ ]?key|access[-_ ]?key|secret|password|passwd|token)\s*[:=]|"
    r"(?:credential|secret|password|token|api[-_]?key)[_-][A-Za-z0-9_-]+|"
    r"\b(?:sk-[A-Za-z0-9_-]{8,}|gh[pousr]_[A-Za-z0-9_]+|eyJ[A-Za-z0-9_-]+\.)|"
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    re.IGNORECASE,
)


def contains_credentials(text):
    return bool(_CREDENTIAL.search(text))


def commentary_excerpt(text):
    if isinstance(text, str) and text.strip() and not contains_credentials(text):
        return text[:300]
    return None

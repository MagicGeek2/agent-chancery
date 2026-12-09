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
_PLAN_STATES = frozenset({"pending", "inProgress", "completed"})


def contains_credentials(text):
    return bool(_CREDENTIAL.search(text))


def commentary_excerpt(text):
    if isinstance(text, str) and text.strip() and not contains_credentials(text):
        return text[:300]
    return None


def plan_steps(plan: list) -> list[dict[str, str]] | None:
    steps = []
    for entry in plan:
        if not isinstance(entry, dict):
            continue
        status, text = entry.get("status"), entry.get("step")
        if not isinstance(status, str) or status not in _PLAN_STATES or not isinstance(text, str):
            continue
        if step := commentary_excerpt(" ".join(text.split())):
            steps.append({"step": step, "status": status})
    return steps if steps or not plan else None

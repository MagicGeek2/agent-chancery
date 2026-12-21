"""Strict policy, attribution and archived Codex rollout checks."""

from dataclasses import asdict, replace
import json
from uuid import uuid4

import pytest

from chancery.native.codex.rollout import read_turn_contexts
from chancery.policy.config import InvalidPolicy, parse_policy
from chancery.state.modeb_store import NativeBinding, Ref
from chancery.state.transcript import NativeSources, SourceUnavailable
from chancery.tasks.codex_hygiene import ownership_issue


def test_policy_default_and_strict_keys():
    assert parse_policy(b"schema=1").codex_session_hygiene == "archive_on_idle"
    for entry in ('mode="on"', "mode=true", 'other="off"'):
        with pytest.raises(InvalidPolicy):
            parse_policy(f"schema=1\n[codex.session_hygiene]\n{entry}".encode())


@pytest.mark.parametrize("initial,plan,issue", [
    ({}, {}, "unverified_origin"),
    ({"origin": "user_owned"}, {"origin": "chancery_created"}, "unverified_origin"),
    ({"origin": "user_attached"}, {}, "unverified_origin"),
    ({"origin": "chancery_created"}, {"state": "taken_over"}, "taken_over"),
    ({"origin": "chancery_created"}, {"origin": "user_owned"}, "unverified_origin"),
    ({"origin": "chancery_created", "keep_visible": True}, {}, "keep_visible"),
    ({"origin": "chancery_created"}, {"state": "closed", "close_effect": {"archive_native_session": False}}, "local_only"),
    ({"origin": "chancery_created"}, {"state": "closed", "close_effect": {"archive_native_session": True}}, None),
    ({"origin": "chancery_created"}, {"state": "closed"}, None),
])
def test_creation_must_be_positive_and_consistent(initial, plan, issue):
    row = {"provider": "codex", "startup": json.dumps({"settings": initial}),
           "facts": json.dumps({"delegation": plan})}
    assert ownership_issue(row) == issue


def test_archived_rollout_and_pinned_transcript(tmp_path):
    home = tmp_path.resolve()
    thread, turn = str(uuid4()), str(uuid4())
    name = f"rollout-2026-12-20T12-34-56-{thread}.jsonl"
    active = home / "sessions/2026/12/20" / name
    archived = home / "archived_sessions" / name
    archived.parent.mkdir()
    rows = [
        {"type": "session_meta", "payload": {"id": thread}},
        {"type": "turn_context", "payload": {"turn_id": turn, "thread_id": thread, "model": "test"}},
        {"type": "event_msg", "payload": {"type": "agent_message", "phase": "final_answer", "message": "archived answer"}},
    ]
    archived.write_text("".join(json.dumps(row) + "\n" for row in rows))
    for path in (active, archived):
        [context] = read_turn_contexts(str(home), str(path), thread, turn)
        assert context.model == "test"
    sources = NativeSources()
    sources.register("codex", "alias", home)
    native = NativeBinding(str(home), thread, "conn", 1, 1, turn)
    ref = Ref("task", "operation", "local", "codex")
    pinned = sources.codex_rollout("alias", str(archived), ref, native, 1, 2)
    pinned = replace(pinned, relative_path=str(active.relative_to(home)))
    assert "archived answer" in json.dumps(sources.read(pinned, ref, asdict(native), turn))
    archived.write_text(archived.read_text().replace("archived answer", "tampered answer"))
    with pytest.raises(SourceUnavailable, match="digest_mismatch"):
        sources.read(pinned, ref, asdict(native), turn)
    archived.write_text(archived.read_text().replace(thread, str(uuid4()), 1))
    assert read_turn_contexts(str(home), str(active), thread, turn) == []

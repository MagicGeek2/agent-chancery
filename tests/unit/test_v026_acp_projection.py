import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

from chancery.common import dumps
from chancery.permissions.respond import lookup_request
from chancery.state.v026_schema import DDL
from chancery.tasks.projection import Projection
from chancery.tasks.records import add_action, transition_action


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "native" / "v026-acp"
STAMP = "2026-11-28T06:00:00.000000Z"


class Evidence:
    def __init__(self):
        self.terminal = []
        self.outcomes = []
        self.settlement = []

    def configuration(self, db, operation, turn_id):
        return {"thread_settings": {}}

    def record_terminal(self, db, operation, turn_id, kind, evidence):
        self.terminal.append((operation, turn_id, kind, evidence))

    def record_outcome(self, db, operation, state, evidence):
        self.outcomes.append((operation, state, evidence))

    def record_settlement(self, db, operation, state, evidence):
        self.settlement.append((operation, state, evidence))


class Member:
    first_seq = 1

    def ref(self, record):
        return {"file_rel": "native/task/records.gz", "seq": record["seq"]}


@pytest.fixture
def ledger():
    with sqlite3.connect(":memory:") as db:
        db.execute("PRAGMA foreign_keys=ON")
        db.row_factory = sqlite3.Row
        db.executescript(DDL)
        yield db


def project(db, sample, *, skip_usage=False, with_answer=False):
    data = json.loads((FIXTURES / f"{sample}.json").read_text(encoding="utf-8"))
    messages = [frame["message"] for frame in data["frames"] if frame["direction"] == "provider_to_client"]
    [prompt] = [frame["message"] for frame in data["frames"] if frame["message"].get("method") == "session/prompt"]
    native_session = prompt["params"]["sessionId"]
    rpc_id = prompt["id"]
    messages = [message for message in messages if message.get("id") == rpc_id or
                message.get("params", {}).get("sessionId") == native_session and
                (message.get("params", {}).get("update", {}).get("sessionUpdate") not in (
                    "config_option_update", "available_commands_update", "agent_thought_chunk"
                ))]
    if skip_usage:
        messages = [{**message, "result": {"stopReason": message["result"]["stopReason"]}}
                    if message.get("id") == rpc_id else message for message in messages]
    if with_answer:
        error = messages[0]
        quoted = json.loads(json.dumps(error))
        quoted["params"]["update"]["content"]["text"] = (
            "Example only: " + error["params"]["update"]["content"]["text"]
        )
        messages[0] = quoted
    db.execute("INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json) "
               "VALUES ('task',?,'/workspace','project','{}',?,'{}')", (data["provider"], STAMP))
    db.execute("INSERT INTO operation VALUES ('op','task',?,'dispatch','sample','fp','prompt','digest',?,'{}')",
               (data["provider"], STAMP))
    db.execute("UPDATE task SET current_operation_id='op',active_operation_id='op'")
    db.execute("INSERT INTO native_session VALUES ('s','task',?,'/home',?,'','{}')",
               (data["provider"], native_session))
    db.execute("INSERT INTO attachment VALUES ('c','task',1,'/home','s',?,'{}')", (STAMP,))
    db.execute("INSERT INTO turn VALUES ('turn','task','op','s','c',1,?,?,NULL,NULL,NULL,'{}',0,?)",
               (dumps(rpc_id), dumps({"owner_epoch": 1}), hashlib.sha256(b"").hexdigest()))
    db.execute("INSERT INTO native_member VALUES ('task',1,'native/task/records.gz',0,1,'proof',?)", (len(messages),))
    task = db.execute("SELECT * FROM task").fetchone()
    action = add_action(db, task, "op", "turn", "prompt", "prompt:op", {"connection_id": "c"})
    transition_action(db, action, "sent", write_status="written")
    records = [
        {"seq": seq, "connection_id": "c", "operation_id": "op", "turn_id": "turn", "direction": "in",
         "origin": "acp", "time_utc": STAMP, "prompt_written_before_receive": True, "_message": message}
        for seq, message in enumerate(messages, 1)
    ]
    witness = Evidence()
    Projection(witness, "root").apply(db, Member(), records, task=task)
    return witness


@pytest.mark.parametrize(("sample", "without_usage", "expected", "settlement", "reason", "quote"), [
    ("agy-endpoint-error", False, "failed", "unknown", "end_turn", False),
    ("agy-endpoint-error", False, "unknown", "unknown", "end_turn", True),
    ("agy-success", True, "unknown", "unknown", "end_turn", False),
    ("agy-success", False, "unknown", "settled", "end_turn", False),
    ("agy-cancel", False, "unknown", "settled", "cancelled", False),
])
def test_agy_native_terminal_is_independent_of_business_and_usage(ledger, sample, without_usage,
                                                               expected, settlement, reason, quote):
    evidence = project(ledger, sample, skip_usage=without_usage, with_answer=quote)
    [(_, turn_id, kind, native)] = evidence.terminal
    assert turn_id == "turn" and kind == "native_stop"
    assert native["binding"]["connection_id"] == "c"
    outcome = evidence.outcomes[0]
    expected_reason = ("native_cancelled" if reason == "cancelled" else
                       "endpoint_unsupported_model" if expected == "failed" else "native_final_message_marker_unavailable")
    assert outcome[1] == expected and outcome[2]["reason"] == expected_reason
    assert evidence.settlement[0][1] == settlement
    assert ledger.execute("SELECT active_operation_id FROM task").fetchone()[0] is None
    terminal = json.loads(ledger.execute("SELECT outcome_json FROM turn").fetchone()[0])
    assert terminal["stop_reason"] == reason and terminal["final"] is False
    if reason == "cancelled":
        assert terminal["progress"]["tokens"]["total_tokens"] == 11381
    if without_usage:
        assert "tokens" not in terminal["progress"]


def test_kimi_late_context_usage_does_not_create_business_success_or_token_settlement(ledger):
    evidence = project(ledger, "kimi-late-context-usage")
    assert len(evidence.terminal) == 1
    assert evidence.outcomes[0][1] == "unknown"
    assert evidence.outcomes[0][2]["reason"] == "native_final_message_marker_unavailable"
    assert evidence.settlement == []
    progress = json.loads(ledger.execute("SELECT outcome_json FROM turn").fetchone()[0])["progress"]
    assert progress["context_usage"] == {"used": 31047, "size": 1048576}
    assert "tokens" not in progress


@pytest.mark.parametrize(("sample", "kind", "method"), [
    ("agy-permission", "permission", "session/request_permission"),
    ("agy-form", "question", "elicitation/create"),
])
def test_agy_public_respond_reads_original_request_binding(ledger, sample, kind, method):
    project(ledger, sample)
    [row] = ledger.execute("SELECT * FROM interaction").fetchall()
    _, request, facts, ids = lookup_request(ledger, "task", row["request_id"])
    assert request["method"] == method
    assert json.loads(request["native_rpc_json"]) == "1"
    assert facts["kind"] == kind
    assert ids == {"task_id": "task", "operation_id": "op", "turn_id": "turn", "request_id": row["request_id"]}
    assert request["generation"] > 0

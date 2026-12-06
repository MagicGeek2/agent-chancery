"""Exercise shared schema constraints, settings evidence, and the serving gate."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tomllib

import pytest

from chancery.state import State, StateError
from chancery.state import v026_schema
from chancery.state.maintenance import _mark
from chancery.state.v026 import OperationRef
from chancery.state.v026_store import observations
from chancery.tasks import TaskService


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "state"
CASE = json.loads((FIXTURES / "v026_contract.json").read_text(encoding="utf-8"))
POLICY = (FIXTURES / "v026_policy.toml").read_bytes()
REVISION = sha256(POLICY).hexdigest()
OBSERVED_AT = CASE["observed_at"]


@pytest.mark.parametrize("existing", [False, True], ids=["new-root", "existing-schema-4"])
def test_terminal_projection_uses_partial_tool_index(tmp_path, existing):
    query = """
        SELECT coalesce(max(seq),0) FROM native_event WHERE turn_id=?
        AND disposition IN ('tool_call_update','interaction_request')
    """
    root = tmp_path / "state"
    if existing:
        with closing(State(root)) as old, old.write() as db:
            db.execute("DROP INDEX native_event_terminal_tool")
            assert db.execute("PRAGMA user_version").fetchone()[0] == 4
            assert "USING INDEX" not in db.execute("EXPLAIN QUERY PLAN " + query, ("turn",)).fetchone()[3]
    with closing(State(root)) as state:
        if existing:
            # The service bootstraps its indexes after the schema-4 validation.
            TaskService(state, {"agent_routes": {"kimi": object()}}).close()
        with state.read() as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 4
            plan = db.execute("EXPLAIN QUERY PLAN " + query, ("turn",)).fetchall()
            assert any("SEARCH native_event USING INDEX native_event_terminal_tool" in row[3] for row in plan), plan


@pytest.fixture
def db():
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.execute("PRAGMA foreign_keys=ON")
        connection.executescript(v026_schema.DDL)
        yield connection
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []


def add_operation(db, case, *, version=2):
    op = OperationRef(case["provider"], case["task_id"], case["operation_id"])
    codex = op.provider == "codex"
    task_table, op_table = ("codex_task", "codex_operation") if codex else ("task", "operation")
    if codex:
        db.execute("""INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,
                      legacy_seq,owner_epoch,head_json) VALUES (?,?,'project','project','{}',?,0,1,'{}')""",
                   (op.task_id, op.provider, OBSERVED_AT))
    else:
        db.execute("""INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
                      VALUES (?,?,'project','project','{}',?,'{}')""", (op.task_id, op.provider, OBSERVED_AT))
    db.execute(f"""INSERT INTO {op_table}(operation_id,task_id,provider,kind,request_key,fingerprint,prompt_text,
                   prompt_sha256,accepted_at,outcome_json) VALUES (?,?,?,'dispatch',?,'fingerprint','prompt','sha',?,'{{}}')""",
               (op.operation_id, op.task_id, op.provider, case["request_key"], OBSERVED_AT))
    action_table = "codex_action" if codex else "action"
    db.execute(f"""INSERT INTO {action_table}(action_id,task_id,operation_id,kind,scope_key,attempt_no,
                   fingerprint,target_json,phase) VALUES (?,?,?,'prompt',?,0,'fingerprint','{{}}',?)""",
               (case["prompt_action_id"], op.task_id, op.operation_id, f"prompt:{op.operation_id}",
                case.get("prompt_phase", "intent")))
    selection = case.get("selection")
    db.execute("""INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version,prompt_action_id,
                  route_id,caller_family,policy_revision,selection_json) VALUES (?,?,?,?,?,?,?,?,?)""",
               (op.provider, op.task_id, op.operation_id, version, case["prompt_action_id"],
                "fixture-route" if selection else None, "codex" if selection else None,
                REVISION if selection else None, json.dumps(selection) if selection else None))
    return op.provider, op.task_id, op.operation_id


def add_agy_turn(db):
    case = CASE["agy"]
    op = add_operation(db, case)
    db.execute("""INSERT INTO native_session VALUES (:session_key,:task_id,'agy','synthetic-home',
                  :native_session_id,'synthetic-log','{}')""", case)
    db.execute("""INSERT INTO attachment VALUES (:connection_id,:task_id,1,'synthetic-home',:session_key,:at,'{}')""",
               case | {"at": OBSERVED_AT})
    db.execute("""INSERT INTO turn(turn_id,task_id,operation_id,session_key,connection_id,session_prompt_seq,
                  prompt_rpc_json,native_binding_json,outcome_json,answer_characters,answer_sha256)
                  VALUES (:turn_id,:task_id,:operation_id,:session_key,:connection_id,:session_prompt_seq,
                          :prompt_rpc_id,'{}','{}',0,'empty-sha')""", case)
    binding = {
        **{name: case[name] for name in ("provider", "task_id", "operation_id", "turn_id", "native_session_id",
                                         "connection_id", "prompt_rpc_id")},
        "state_root_id": CASE["root"], "owner_epoch": 1,
    }
    unknown = {"value": None, "level": "unknown", "source": None, "binding": binding, "observed_at": None,
               "reason": "native_turn_configuration_unavailable"}
    configuration = {"fields": {"model": unknown, "reasoning_effort": unknown}, "steps": []}
    db.execute("""INSERT INTO v026_turn_configuration(provider,task_id,operation_id,turn_id,requested_json,
                  thread_settings_json,effective_json) VALUES (?,?,?,?,'{}','{}',?)""",
               (*op, case["turn_id"], json.dumps(configuration)))
    return op


def test_v026_policy_fixture_preserves_distinct_legacy_routes():
    policy = tomllib.loads(POLICY.decode("utf-8"))
    default = policy["permissions"]["codex"]["default"]
    a, b = (policy["routes"][name]["permissions"]["codex"] for name in ("legacy-a", "legacy-b"))
    assert default in a["allowed"]
    assert default not in b["allowed"]
    assert a["default"] == b["default"] == "native/native"
    assert all(route["default"] in route["allowed"] for route in (a, b))


def test_v026_agy_task_inventory_and_prompt_usage_share_the_original_turn(db):
    case = CASE["agy"]
    add_agy_turn(db)
    db.execute("""INSERT INTO v025_agent_entry(entry_id,family,home,profile,source,observed_at)
                  VALUES ('inventory-agy','agy','synthetic-home','acp','fixture',?)""", (OBSERVED_AT,))
    db.execute("""INSERT INTO usage_stream(source_id,source_kind,provider,native_scope,session_key)
                  VALUES (1,'agy-acp','agy','["agy-session-key"]',?)""", (case["session_key"],))
    binding_sql = """INSERT INTO usage_turn_binding(source_id,provider,session_key,native_turn_json,
                     native_prompt_json,task_id,operation_id,turn_id,evidence_json)
                     VALUES (1,'agy',:session_key,:session_prompt_seq,:prompt_rpc_id,
                             :task_id,:operation_id,:turn_id,'{}')"""
    with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
        db.execute(binding_sql, case | {"prompt_rpc_id": None})
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
        db.execute(binding_sql, case | {"turn_id": "other-turn"})
    db.execute(binding_sql, case)
    db.execute("""INSERT INTO usage_record(source_id,native_unit_key,provider,task_id,operation_id,turn_id,
                  native_turn_json,native_prompt_json,time_basis,billing_dimensions_json,raw_counts_json,
                  token_parts_json,state,reason_json) VALUES (1,'prompt:1','agy',:task_id,:operation_id,:turn_id,
                  :session_prompt_seq,:prompt_rpc_id,'terminal','{}',:counts,'{}','settled','[]')""",
               case | {"counts": json.dumps(case["usage"])})
    assert db.execute("SELECT json_extract(raw_counts_json,'$.totalTokens') FROM usage_record").fetchone() == (17,)
    with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
        db.execute("INSERT INTO usage_stream(source_kind,provider,native_scope) VALUES ('agy-acp','dsh','mismatched')")


def test_v026_anchors_codex_and_legacy_operations_to_the_right_provider(db):
    legacy = add_operation(db, CASE["legacy_unknown"], version=1)
    codex = CASE["agy"] | {"provider": "codex", "task_id": "codex-task", "operation_id": "codex-op"}
    add_operation(db, codex)
    assert db.execute("SELECT provider,policy_revision FROM v026_operation ORDER BY provider").fetchall() == [
        ("codex", REVISION), ("kimi", None),
    ]
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
        db.execute("INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version) VALUES ('agy',?,?,1)",
                   legacy[1:])


def test_settings_effects_do_not_replace_the_confirmed_baseline_before_prompt_delivery(db):
    db.row_factory = sqlite3.Row
    reference = OperationRef(*add_agy_turn(db))
    case = CASE["agy"]
    db.execute("INSERT INTO v025_settings(singleton,version,state_root_id) VALUES(1,1,?)", (CASE["root"],))
    db.execute("UPDATE task SET current_operation_id=?", (reference.operation_id,))
    db.execute("UPDATE action SET phase='sent' WHERE operation_id=?", (reference.operation_id,))
    binding = {"state_root_id": CASE["root"], "provider": reference.provider, "task_id": reference.task_id,
               "operation_id": reference.operation_id, "turn_id": case["turn_id"]}
    plan = case["selection"]["settings"]
    original = {name: {"value": value, "level": "native_session_setting", "source": "fixture",
                       "binding": binding, "observed_at": OBSERVED_AT}
                for name, value in plan["resolved"].items()}
    observations.confirm_settings(db, reference, original)
    assert observations.confirmed_settings(db, reference) == original

    next_operation = OperationRef(reference.provider, reference.task_id, "partial-setting-operation")
    db.execute("""
        INSERT INTO operation VALUES (?,?,'agy','followup','partial-key','fp','prompt','sha',?,'{}')
    """, (next_operation.operation_id, next_operation.task_id, OBSERVED_AT))
    db.execute("""
        INSERT INTO action(action_id,task_id,operation_id,kind,scope_key,attempt_no,fingerprint,target_json,phase)
        VALUES ('next-prompt',?,?,'prompt','next',0,'fp','{}','not_sent')
    """, (next_operation.task_id, next_operation.operation_id))
    changed = plan["resolved"] | {"model": "another-model", "reasoning_effort": "high"}
    selection = case["selection"] | {"settings": plan | {"resolved": changed}}
    db.execute("""
        INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version,prompt_action_id,
                                  route_id,caller_family,policy_revision,selection_json)
        VALUES (?,?,?,2,'next-prompt','fixture-route','codex',?,?)
    """, (next_operation.provider, next_operation.task_id, next_operation.operation_id, REVISION, json.dumps(selection)))
    db.execute("UPDATE task SET current_operation_id=?", (next_operation.operation_id,))
    next_binding = binding | {"operation_id": next_operation.operation_id}
    next_binding.pop("turn_id")
    evidence = {"binding": next_binding, "observed_at": OBSERVED_AT, "source_ref": "fixture"}
    for name, state in (("model", "applied"), ("reasoning_effort", "not_applied")):
        observations.record_setting_effect(db, next_operation, {
            "action_id": "setting-" + name, "field": name, "value": changed[name], "state": state, "evidence": evidence,
        })
    confirmed = {name: {"value": value, "level": "native_session_setting", "source": "fixture",
                        "binding": next_binding, "observed_at": OBSERVED_AT}
                 for name, value in changed.items()}
    with pytest.raises(ValueError, match="still unconfirmed"):
        observations.confirm_settings(db, next_operation, confirmed)
    assert observations.confirmed_settings(db, next_operation) == original
    partial = db.execute("SELECT confirmed_json,side_effects_json FROM v026_operation WHERE operation_id=?",
                         (next_operation.operation_id,)).fetchone()
    assert partial["confirmed_json"] is None
    assert [effect["state"] for effect in json.loads(partial["side_effects_json"])] == ["applied", "not_applied"]


def test_v026_unknown_hold_is_independent_of_business_usage_and_retirement(db):
    legacy = add_operation(db, CASE["legacy_unknown"], version=1)
    agy = add_agy_turn(db)
    capacity_sql = """INSERT INTO v026_capacity(provider,task_id,operation_id,started_at,state)
                      VALUES (?,?,?,?,?)"""
    db.execute(capacity_sql, (*legacy, OBSERVED_AT, CASE["legacy_unknown"]["capacity_state"]))
    db.execute(capacity_sql, (*agy, OBSERVED_AT, "held"))
    db.execute("INSERT INTO v026_retirement VALUES (?,?,?,1,'unconfirmed',?,NULL,'{}')", (*legacy, OBSERVED_AT))
    db.execute("INSERT INTO v026_business_outcome VALUES (?,?,?,?,?,?,?)",
               (*agy, CASE["agy"]["business_state"], "endpoint_rejection", OBSERVED_AT, "{}"))
    db.execute("INSERT INTO v026_settlement VALUES (?,?,?,'pending',?,NULL,'{}')", (*agy, OBSERVED_AT))
    with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
        db.execute("UPDATE v026_capacity SET state='released' WHERE operation_id=?", (legacy[2],))
    db.execute("INSERT INTO v026_native_terminal VALUES (?,?,?,?,?,?,?)",
               (*agy, CASE["agy"]["turn_id"], CASE["agy"]["terminal_kind"], OBSERVED_AT, "{}"))
    db.execute("""UPDATE v026_capacity SET state='released',released_at=?,release_basis='native_terminal',
                  release_evidence_json='{}' WHERE operation_id=?""", (OBSERVED_AT, agy[2]))
    db.execute("UPDATE v026_settlement SET state='settled' WHERE operation_id=?", (agy[2],))
    assert db.execute("SELECT state FROM v026_capacity ORDER BY operation_id").fetchall() == [
        ("released",), ("held_unknown",),
    ]
    assert db.execute("SELECT state FROM v026_business_outcome").fetchone() == ("failed",)
    assert db.execute("SELECT state,write_released_at FROM v026_retirement").fetchone() == ("unconfirmed", None)


def test_v026_notification_deduplication_and_original_operation_binding(db):
    agy = add_operation(db, CASE["agy"])
    legacy = add_operation(db, CASE["legacy_unknown"], version=1)
    host = CASE["host"]
    db.execute("""INSERT INTO call_audit(invocation_id,connection_id,tool,timing_json,output_json)
                  VALUES (:origin_invocation_id,:connection_id,'dispatch','{}','{}')""", host)
    event_sql = """INSERT INTO v026_event(event_id,provider,task_id,operation_id,kind,revision,recorded_at,
                   binding_json,facts_json) VALUES (?,?,?,?,'start_unconfirmed','original-revision',?,'{}','{}')"""
    db.execute(event_sql, (1, *agy, OBSERVED_AT))
    db.execute(event_sql, (2, *legacy, OBSERVED_AT))
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        db.execute(event_sql, (3, *agy, OBSERVED_AT))
    db.execute("""INSERT INTO v026_subscription(ticket,provider,task_id,operation_id,host,recipient_key,host_session,
                  host_context,connection_id,origin_invocation_id,channel,progress_interval_seconds,state)
                  VALUES ('ticket',:provider,:task_id,:operation_id,:host,:recipient_key,:host_session,:host_context,
                          :connection_id,:origin_invocation_id,:channel,:progress_interval_seconds,'active')""",
               CASE["agy"] | host)
    delivery_sql = """INSERT INTO v026_delivery(notification_id,ticket,event_id,provider,task_id,operation_id,state)
                      VALUES (?,'ticket',?,?,?,?,'pending')"""
    db.execute(delivery_sql, ("notification", 1, *agy))
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        db.execute(delivery_sql, ("duplicate-notification", 1, *agy))
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
        db.execute(delivery_sql, ("wrong-event", 2, *agy))


def test_v026_serve_path_creates_target_schema_and_requires_explicit_legacy_migration(tmp_path):
    root = tmp_path / "state"
    with closing(State(root)) as state:
        with state.write() as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == v026_schema.SCHEMA_VERSION
            assert db.execute("SELECT 1 FROM sqlite_schema WHERE name='v026_operation'").fetchone() is not None
            db.execute("PRAGMA user_version=3")
    assert (root / "policy.toml").is_file()
    with pytest.raises(StateError, match="explicit state migrate"):
        State(root)


def test_v025_serve_path_fails_closed_at_new_cutover_marker(tmp_path):
    root = tmp_path / "state"
    with closing(State(root)):
        pass
    marker = {"schema": "chancery-state-cutover.v1", "token": "0" * 32, "phase": "fenced"}
    _mark(root, marker)
    with pytest.raises(StateError, match="Unfinished state maintenance"):
        State(root)
    assert json.loads((root / "maintenance.json").read_bytes()) == marker

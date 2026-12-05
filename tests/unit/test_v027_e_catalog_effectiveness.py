"""Report business and effective configuration evidence for the original route."""

from contextlib import closing
from dataclasses import replace
import json
from sqlite3 import SQLITE_DENY, SQLITE_OK, SQLITE_READ

from chancery.agents import read_catalog_effectiveness
from chancery.agents.catalog import ModelCombination, NativeObservation, public_catalog
from chancery.agents.routes import native_route, program_file_identity
from chancery.common import utc_now
from chancery.policy.config import parse_policy
from chancery.policy.selection import RouteBinding
from chancery.state import State
from chancery.state.policy_file import write_policy
from chancery.state.v026 import OperationRef
from chancery.state.v026_store import observations
from chancery.usage.codex import configuration_fields, effective_configuration
from contract.mcp_cases import accepted, retired, settled
from contract.test_v026_catalogs import _codex_menu
from contract.test_v026_turn_evidence import _agy_plan
from peers.codex_frames import turn_steps
from peers.control import BINARIES
from unit.codex_service_cases import delivered_answer, finish_turn, opening, serve_codex, wait_for_codex_retirement
from unit.test_v027_agy_probe import SESSION, _auth_steps


def _row(menu, effectiveness, tier=None, *, deny=False):
    selected = f', service_tier="{tier}"' if tier else ""
    denied = 'deny=[{provider="codex", model="model-a"}]' if deny else ""
    policy = parse_policy(f'''schema=1
        [delegation]
        allow=[{{provider="codex", model="model-a", effort="high"{selected}}}]
        {denied}
        '''.encode())
    catalog = public_catalog("codex", menu, policy=policy, binding=RouteBinding(), effectiveness=effectiveness)
    return catalog, catalog["combinations"][0]


def test_same_cached_menu_reads_late_original_evidence_without_attributing_other_tiers(lab):
    _codex_menu(lab, 1, ["high"], model="model-a")
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab)], connection=2)
    route = native_route("codex", str(BINARIES["codex"]), lab.env["CODEX_HOME"])
    assert route is not None
    menu = NativeObservation(utc_now(), combinations=(ModelCombination("model-a", "high"),),
                             complete_effort_menus=frozenset({"model-a"}), catalog_source="model/list",
                             program=(route.path, "cli", program_file_identity(route.path)))

    with closing(State(lab.root)) as state:
        def read(db, target=menu, *, policy_route=None, original=None):
            return read_catalog_effectiveness(db, route, target, connection_id=original or connection,
                                              route_id=policy_route)

        mcp = serve_codex(lab, client_name="claude-code")

        def public_row():
            report = mcp.call("info", section="agents", provider="codex")
            [row] = report["catalogs"]["codex"]["combinations"]
            return row

        assert public_row()["reason"] == "no_success_on_this_route"
        first = delivered_answer(mcp, accepted(mcp.dispatch("codex"), "codex"))
        wait_for_codex_retirement(lab, first["task_id"])
        # Apply a tier policy after the first turn. The same catalog remains cached.
        write_policy(lab.root, b"""
            schema=1
            [delegation]
            allow=[{provider="codex", model="model-a", effort="high", service_tier="standard"}]
        """)
        original = OperationRef("codex", first["task_id"], first["operation_id"])
        turn_id = first["turn_id"]
        with state.read() as db:
            [origin] = db.execute("""
                SELECT connection_id FROM call_audit WHERE operation_id=? AND tool='dispatch'
            """, (original.operation_id,)).fetchall()
            connection = origin[0]
            binding = json.loads(db.execute("SELECT evidence_json FROM v026_business_outcome").fetchone()[0])["binding"]
            config = observations.configuration(db, original, turn_id)

        def configure(*samples):
            steps = []
            for number, settings in enumerate(samples):
                step = f"rollout:{number + 2}"
                fields = configuration_fields(settings, binding | {"step_ref": step}, utc_now(),
                                              level="native_turn_config", source="turn_context",
                                              missing_reason="field_missing_from_turn_context")
                steps.append({"step_ref": step, "fields": fields})
            config["effective"] = effective_configuration(steps, binding)
            with state.write() as db:
                observations.record_configuration(db, original, turn_id, config)

        with state.read() as db:
            # The catalog queries may read durable metadata without loading either answer or raw native frames.
            forbidden = {"codex_answer_chunk", "answer_chunk", "codex_evidence_record", "codex_evidence", "native_event"}
            db.set_authorizer(lambda action, table, *_: SQLITE_DENY
                              if action == SQLITE_READ and table in forbidden else SQLITE_OK)
            catalog, unknown = _row(menu, read(db), "standard")
            assert catalog["business_outcome"]["state"] == "succeeded"
            assert "business_outcome" not in unknown and unknown["reason"] == "no_success_for_combination"

            # Requested and verified thread settings do not prove the actual service tier.
            for level, group in (("resolved", "requested"), ("native_session_setting", "thread_settings")):
                config[group].update(configuration_fields(
                    {"service_tier": "standard"}, binding, utc_now(), level=level,
                    source="thread/start" if group == "thread_settings" else "policy_default",
                    keys=("service_tier",), missing_reason="missing",
                ))
            configure({"model": "model-a", "reasoning_effort": "high"})
            assert _row(menu, read(db), "standard")[1] == unknown

        assert public_row()["reason"] == "service_tier_unverified"

        with state.read() as db:
            effectiveness = read(db)
            _, missing = _row(menu, effectiveness, "standard")
            assert missing["availability"] == "unverified" and missing["reason"] == "service_tier_unverified"
            assert missing["business_outcome"]["observed_at"]
            assert missing["business_outcome"]["ref"] == {k: first[k] for k in ("task_id", "operation_id", "turn_id")}
            assert set(missing["configuration_evidence"]) == {"model", "reasoning_effort"}
            assert _row(menu, effectiveness)[1]["availability"] == "available"
            for other in (replace(menu, program=(route.path, "standalone", menu.program[2])),
                          replace(menu, program=(route.path + "-other", "cli", menu.program[2])),
                          replace(menu, program=(route.path, "cli", "different-program-identity"))):
                assert _row(other, read(db, other), "standard")[1]["reason"] == "no_success_on_this_route"
            assert _row(menu, read(db, original="other-connection"), "standard")[1]["reason"] == "no_success_on_this_route"
            assert _row(menu, read(db, policy_route="other-route"), "standard")[1]["reason"] == "no_success_on_this_route"

        # A retained legacy field also needs turn-level provenance, even if its level looks authoritative.
        config["effective"]["fields"]["service_tier"] = {
            **config["thread_settings"]["service_tier"], "level": "server_reported",
        }
        with state.write() as db:
            observations.record_configuration(db, original, turn_id, config)
        with state.read() as db:
            assert _row(menu, read(db), "standard")[1]["reason"] == "service_tier_unverified"

        actual = {"model": "model-a", "reasoning_effort": "high", "service_tier": "standard"}
        configure(actual)
        assert public_row()["availability"] == "available"
        assert mcp.close() == 0
        with state.read() as db:
            effectiveness = read(db)
            _, available = _row(menu, effectiveness, "standard")
            assert available["availability"] == "available" and available["business_outcome"] == missing["business_outcome"]
            assert available["configuration_evidence"]["service_tier"]["source"] == "turn_context"
            _, other_tier = _row(menu, effectiveness, "priority")
            assert other_tier["reason"] == "no_success_for_combination" and "business_outcome" not in other_tier
            _, denied = _row(menu, effectiveness, "standard", deny=True)
            assert denied["availability"] == "unavailable" and denied["reason"] == "denied_by_policy"
            expired = replace(menu, observed_at="2000-01-01T00:00:00Z")
            _, stale = _row(expired, effectiveness, "standard")
            assert stale["availability"] == "stale" and stale["reason"] == "native_observation_expired"

        configure(actual, actual | {"service_tier": "priority"})
        with state.read() as db:
            effectiveness = read(db)
            assert _row(menu, effectiveness)[1]["availability"] == "available"
            assert _row(menu, effectiveness, "standard")[1]["reason"] == "no_success_for_combination"
            assert _row(menu, effectiveness, "priority")[1]["reason"] == "no_success_for_combination"

        configure(actual, actual | {"reasoning_effort": "low"})
        with state.read() as db:
            assert _row(menu, read(db))[1]["reason"] == "no_success_for_combination"

        with state.read() as db:
            no_identity = replace(menu, program=(route.path, "cli", None))
            _, unknown_program = _row(no_identity, read(db, no_identity))
            assert unknown_program["reason"] == "success_scope_unknown"
            assert unknown_program["business_outcome"] == {"state": "unknown"}

        # Missing just the program identity makes even a fully bound success unknown.
        with state.write() as db:
            db.execute("UPDATE codex_task_turn SET native_binding_json=json_remove(native_binding_json,'$.program_identity') "
                       "WHERE turn_id=?", (turn_id,))
        with state.read() as db:
            _, unbound = _row(menu, read(db))
            assert unbound["reason"] == "success_scope_unknown" and unbound["business_outcome"]["state"] == "unknown"

        # A legacy turn lacking its writer/program binding is in the unknown scope.
        with state.write() as db:
            db.execute("UPDATE codex_task_turn SET native_binding_json='{}' WHERE turn_id=?", (turn_id,))
        with state.read() as db:
            _, unbound = _row(menu, read(db), "standard")
            assert unbound["reason"] == "success_scope_unknown" and unbound["business_outcome"]["state"] == "unknown"


def test_directed_agy_menu_and_acp_turn_join_only_on_known_program_identity(lab):
    lab.peers.plan("agy", _auth_steps({"result": SESSION}, closes=True))
    _agy_plan(lab, connection=2)
    mcp = lab.serve("--agy-binary", BINARIES["agy"], client_name="claude-code")

    def read():
        catalog = mcp.call("info", section="agents", provider="agy")["catalogs"]["agy"]
        row = next(row for row in catalog["combinations"]
                   if (row["model"], row["effort"]) == ("gemini-4-neon", "low"))
        return catalog, row

    # The auth/menu observation already identifies the program before any task runs.
    assert read()[1]["reason"] == "no_success_on_this_route"
    receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon", reasoning_effort="low"), "agy")
    settled_turn = settled(mcp, receipt["task_id"])
    turn_id = settled_turn["turn_id"]
    retired(lab, mcp, receipt["task_id"])
    op = OperationRef("agy", receipt["task_id"], receipt["operation_id"])
    identity = program_file_identity(str(BINARIES["agy"]))
    with closing(State(lab.root)) as state:
        with state.write() as db:
            # Supply business and execution proof independently of ACP's early answer chunks.
            evidence = json.loads(db.execute("SELECT evidence_json FROM v026_business_outcome WHERE operation_id=?",
                                            (op.operation_id,)).fetchone()[0])
            evidence.update(observed_at=utc_now(), reason="fixture_confirmed_original_reply")
            observations.record_outcome(db, op, "succeeded", evidence)
            config = observations.configuration(db, op, turn_id)
            config["effective"]["fields"] = {
                field: {**config["thread_settings"][field], "level": "native_turn_config"}
                for field in ("model", "reasoning_effort")
            }
            observations.record_configuration(db, op, turn_id, config)
        current, row = read()
        assert current["business_outcome"]["state"] == "succeeded"
        assert row["business_outcome"]["ref"]["turn_id"] == turn_id
        assert row["availability"] == "available"
        with state.write() as db:
            db.execute("""UPDATE turn SET native_binding_json=json_remove(native_binding_json,'$.program_identity')
                          WHERE turn_id=?""", (turn_id,))
            db.execute("""
                UPDATE attachment SET facts_json=json_remove(facts_json,'$.program_identity')
                WHERE connection_id=(SELECT connection_id FROM turn WHERE turn_id=?)
            """, (turn_id,))
        before, unknown = read()
        assert "business_outcome" not in before and unknown["reason"] == "success_scope_unknown"
        assert unknown["business_outcome"] == {"state": "unknown"}

        def save_identity(value):
            with state.write() as db:
                db.execute("UPDATE turn SET native_binding_json=json_set(native_binding_json,'$.program_identity',?) "
                           "WHERE turn_id=?", (value, turn_id))

        save_identity("different-program")
        unrelated, row = read()
        assert "business_outcome" not in unrelated and row["reason"] == "no_success_on_this_route"
        assert identity
        with state.write() as db:
            # The connection and the turn are the two persisted launch bindings.
            db.execute("""
                UPDATE attachment SET facts_json=json_set(facts_json,'$.program_identity',?)
                WHERE connection_id=(SELECT connection_id FROM turn WHERE turn_id=?)
            """, (identity, turn_id))
        assert read()[1]["reason"] == "success_scope_unknown"
        save_identity(identity)
        verified, row = read()
        assert verified["business_outcome"]["ref"]["turn_id"] == turn_id
        assert row["availability"] == "available"
        assert row["configuration_evidence"]["model"]["value"] == "gemini-4-neon"
    assert mcp.close() == 0

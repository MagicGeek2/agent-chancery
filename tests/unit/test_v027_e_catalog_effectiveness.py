"""Report business and effective configuration evidence for the original route."""

from contextlib import closing
from dataclasses import replace
import json
from sqlite3 import SQLITE_DENY, SQLITE_OK, SQLITE_READ

from chancery.api.modeb_info import read_catalog_effectiveness
from chancery.agents.catalog import ModelCombination, NativeObservation, public_catalog
from chancery.agents.routes import native_route, program_file_identity
from chancery.common import utc_now
from chancery.policy.config import parse_policy
from chancery.policy.selection import RouteBinding
from chancery.state.generation import open_state
from tests.fixtures.modeb_policy import publish_fixture_policy
from chancery.state.modeb_store import read_turn_binding, read_turn_config
from chancery.usage.codex import configuration_fields, effective_configuration
from contract.mcp_cases import accepted, eventually, settled
from contract.test_v026_catalogs import _codex_menu
from contract.test_v026_turn_evidence import _agy_plan
from peers.codex_frames import turn_steps
from peers.control import BINARIES
from unit.codex_service_cases import finish_turn, opening, serve_codex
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
    steps = opening(lab)
    steps[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    lab.peers.plan("codex", [*steps, *turn_steps(), *finish_turn(lab)], connection=2)
    route = native_route("codex", str(BINARIES["codex"]), lab.env["CODEX_HOME"])
    assert route is not None
    menu = NativeObservation(utc_now(), combinations=(ModelCombination("model-a", "high"),),
                             complete_effort_menus=frozenset({"model-a"}), catalog_source="model/list",
                             program=(route.path, "cli", program_file_identity(route.path)))

    with closing(open_state(lab.root)) as state:
        def read(db, target=menu, *, policy_route=None, original=None):
            return read_catalog_effectiveness(db, route, target, connection_id=original or connection,
                                              route_id=policy_route, state_root_id=state.generation.state_root_id)

        mcp = serve_codex(lab, client_name="claude-code")

        def public_row():
            report = mcp.call("info", section="agents", provider="codex")
            [row] = report["catalogs"]["codex"]["combinations"]
            return row

        assert public_row()["reason"] == "no_success_on_this_route"
        receipt = accepted(mcp.dispatch("codex"), "codex")
        first = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                           lambda view: view.get("final") and view.get("business_outcome") == "succeeded")
        # Apply a tier policy after the first turn. The same catalog remains cached.
        publish_fixture_policy(lab.root, b"""
            schema=1
            [delegation]
            allow=[{provider="codex", model="model-a", effort="high", service_tier="standard"}]
        """)
        operation, turn_id = first["operation_id"], first["turn_id"]
        with state.read() as db:
            row = db.execute("""
                SELECT b.*,b.owner_epoch AS turn_epoch,o.operation_id,o.selection,t.task_id,a.connection_id AS origin
                FROM turn b JOIN operation o ON b.op=o.id JOIN task t ON t.id=o.task
                JOIN call_audit a ON a.op=o.id AND a.tool='dispatch' WHERE o.operation_id=?
            """, (operation,)).fetchone()
            connection = row["origin"]
            native = read_turn_binding(row)
            binding = {**{key: row[key] for key in ("task_id", "operation_id", "turn_id", "connection_id", "owner_epoch")},
                       "provider": "codex", "state_root_id": state.generation.state_root_id,
                       "native_session_id": native["session_id"], "prompt_rpc_id": native["prompt_rpc_id"],
                       "native_turn_id": json.loads(row["native_turn"])}
            config = read_turn_config(row["config"], row["selection"], operation, row["connection_id"])
            program = config["effective"]["program"]
            config["effective"] = {}
            config.setdefault("requested", {})
            config.setdefault("thread_settings", {})

        def save_config():
            if program:
                config["effective"]["program"] = program
            with state.write() as tx:
                tx._db.execute("UPDATE turn SET config=? WHERE turn_id=?", (json.dumps(config), turn_id))

        def configure(*samples):
            steps = []
            for number, settings in enumerate(samples):
                step = f"rollout:{number + 2}"
                fields = configuration_fields(settings, binding | {"step_ref": step}, utc_now(),
                                              level="native_turn_config", source="turn_context",
                                              missing_reason="field_missing_from_turn_context")
                steps.append({"step_ref": step, "fields": fields})
            config["effective"] = effective_configuration(steps, binding)
            save_config()

        save_config()
        with state.read() as db:
            # The catalog queries may read durable metadata without loading either answer or raw native frames.
            forbidden = {"answer_blob", "native_external"}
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
            for other in (replace(menu, program=(route.path + "-other", "cli", menu.program[2])),
                          replace(menu, program=(route.path, "cli", "different-program-identity"))):
                assert _row(other, read(db, other), "standard")[1]["reason"] == "no_success_on_this_route"
            assert _row(menu, read(db, original="other-connection"), "standard")[1]["reason"] == "no_success_on_this_route"
            assert _row(menu, read(db, policy_route="other-route"), "standard")[1]["reason"] == "no_success_on_this_route"

        # A retained legacy field also needs turn-level provenance, even if its level looks authoritative.
        config["effective"]["fields"]["service_tier"] = {
            **config["thread_settings"]["service_tier"], "level": "server_reported",
        }
        save_config()
        with state.read() as db:
            assert _row(menu, read(db), "standard")[1]["reason"] == "service_tier_unverified"

        actual = {"model": "model-a", "reasoning_effort": "high", "service_tier": "standard"}
        configure(actual)
        assert public_row()["availability"] == "available"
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

        # A missing launch identity keeps an otherwise successful turn unbound.
        with state.write() as tx:
            tx._db.execute("""UPDATE turn SET config=json_remove(config,'$.effective.program.value.identity')
                           WHERE turn_id=?""", (turn_id,))
        with state.read() as db:
            _, unbound = _row(menu, read(db))
            assert unbound["reason"] == "success_scope_unknown" and unbound["business_outcome"]["state"] == "unknown"
        assert mcp.close() == 0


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
    identity = program_file_identity(str(BINARIES["agy"]))
    with open_state(lab.root) as state:
        with state.write() as tx:
            row = tx._db.execute("""
                SELECT b.*,o.operation_id,o.selection FROM turn b JOIN operation o ON o.id=b.op WHERE b.turn_id=?
            """, (turn_id,)).fetchone()
            config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
            assert all(config["effective"][field]["level"] == "server_reported"
                       for field in ("model", "reasoning_effort"))
            tx._db.execute("UPDATE operation SET business='succeeded' WHERE id=?", (row["op"],))
            tx._db.execute("UPDATE turn SET attribution=json_set(attribution,'$.final',1),config=? WHERE turn_id=?",
                           (json.dumps(config), turn_id))
        current, sample = read()
        assert current["business_outcome"]["state"] == "succeeded"
        assert sample["business_outcome"]["ref"]["turn_id"] == turn_id
        assert sample["availability"] == "available"

        def save_identity(value):
            with state.write() as tx:
                tx._db.execute("UPDATE turn SET config=json_set(config,'$.effective.program.value.identity',?) "
                               "WHERE turn_id=?", (value, turn_id))

        save_identity(None)
        before, unknown = read()
        assert "business_outcome" not in before and unknown["reason"] == "success_scope_unknown"
        assert unknown["business_outcome"] == {"state": "unknown"}
        save_identity("different-program")
        unrelated, sample = read()
        assert "business_outcome" not in unrelated and sample["reason"] == "no_success_on_this_route"
        assert identity
        save_identity(identity)
        verified, sample = read()
        assert verified["business_outcome"]["ref"]["turn_id"] == turn_id
        assert sample["availability"] == "available"
        assert sample["configuration_evidence"]["model"]["value"] == "gemini-4-neon"
    assert mcp.close() == 0

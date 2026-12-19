"""Policy, live peer environment, lineage, and shared scheduling through MCP stdio."""

from contextlib import closing
from copy import deepcopy
import json
import sqlite3

import pytest

from tests.fixtures.delegation import _markers, _policy, _server
from chancery.native.env import DELEGATION_GRANT
from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from peers import codex_frames
from test_modeb_e2e import _call, _cli, _until
from test_modeb_provider import _acp_answer, _open_acp, _open_codex
from test_v027_agy_probe import SESSION, _auth_steps


_MODELS = {"kimi": "kimi-code/k3.1-pro", "dsh": "deepseek-v4-pro", "agy": "claude-opus-5-5"}
_SECOND = "00000000-0000-7000-8000-000000000099"


@pytest.fixture
def lab(default_lab):
    return default_lab


def _rows(lab):
    with closing(sqlite3.connect(f"file:{lab.root / 'store/state.sqlite3'}?mode=ro", uri=True)) as db:
        return db.execute("""
            SELECT t.task_id, o.kind, t.startup, o.facts, c.state FROM task t
            JOIN operation o ON o.task=t.id JOIN capacity c ON c.op=o.id ORDER BY o.id
        """).fetchall()


def _plan(lab, provider, *, follow=False, connection=1, model=None):
    if provider == "codex":
        turns = [(codex_frames.TURN_ID, "one"), (_SECOND, "two")][:2 if follow else 1]
        replies = {t: codex_frames.completed_steps(turn_id=t, text=answer) for t, answer in turns}
        items = {t: [[steps[-1]["send"]["params"]["turn"]["items"][0]]] for t, steps in replies.items()}
        opening = _open_codex(lab)
        steps = [*opening, *codex_frames.history_steps(lab.workspace, items=items),
                 *codex_frames.turn_steps(), {"gate": "running"}, *replies[codex_frames.TURN_ID]]
        if follow:
            steps.extend([*codex_frames.turn_steps(turn_id=_SECOND, label="follow"), *replies[_SECOND]])
        lab.peers.plan(provider, [*steps, {"gate": "open"}], connection=connection)
        return
    session = f"{provider}-session-{connection}"
    settings = {"model": model or _MODELS[provider]}
    lab.peers.plan(provider, [*_open_acp(provider, session, **settings), {"gate": "running"},
                              *_acp_answer(session, "one"), {"gate": "open"}], connection=connection)
    if follow:
        lab.peers.plan(provider, [*_open_acp(provider, session, followup=True, **settings),
                                  *_acp_answer(session, "two"), {"gate": "open"}], connection=connection + 1)


def _running(lab, mcp, provider, *, key="first", connection=1, **options):
    receipt = mcp.dispatch(provider, key=key, **options)
    assert "task_id" in receipt and "code" not in receipt, receipt
    task = receipt["task_id"]
    live = _until(lambda: _call(mcp, "status", task_id=task),
                  lambda head: head["write_status"] == "written" or head["state"] == "failed")
    assert live["write_status"] == "written", live
    lab.peers.wait_gate(provider, "running", connection=connection)
    return task


def _finished(lab, mcp, provider, task, connection=1):
    lab.peers.release(provider, "running", connection=connection)
    head = _call(mcp, "wait", task_id=task, seconds=3)
    assert head["final"] and head["state"] == "completed", head
    return head


def _denied(connection, target, code, depth, limit):
    row = _call(connection, "list_delegates", requested_name=target)["requested"]
    assert row["reason"] == code
    reply = connection.dispatch(target, key="never")
    assert reply["this_call_may_have_sent"] is False, reply
    if reply["code"] == "nested_delegation_denied":
        assert reply["read_only_tools_allowed"] and reply["delegation_id"]
        assert reply["escalate_to"] and reply["depth"] == depth
    else:
        assert reply["code"] == code
    assert (reply["delegation_depth"], reply["max_depth"]) == (depth, limit)


@pytest.mark.parametrize("provider", ["codex", "agy", "kimi", "dsh"])
def test_same_family_workers_deny_by_default_on_all_four_transports(lab, provider):
    _policy(lab, [provider], depth=2)
    _plan(lab, provider)
    owner = _server(lab, provider)
    table = _call(owner, "list_delegates", requested_name=provider)
    selected, = (row for row in table["rows"] if row["provider"] == provider)
    assert table["requested"]["status"] == "available" and selected["subject"]["harness"]["value"] == provider
    task = _running(lab, owner, provider)
    fields = _markers(lab, provider, task, 1, "deny")
    expected = {"same_family": True, "parent_task_id": None, "nested_delegation": "deny", "delegation_depth": 1}
    status = _call(owner, "status", task_id=task)["delegation"]
    assert status.items() >= expected.items()
    assert status["state"] == "active" and status["origin"] == "chancery_created"
    assert status["grant_summary"] == json.loads(fields[DELEGATION_GRANT])
    expected = status
    for view in ("summary", "full"):
        assert _call(owner, "tasks", view=view)["tasks"][0]["delegation"] == expected
    activity = _cli(lab, "control", "--json", "--state-dir", lab.root)
    assert activity["tasks"][0]["delegation"] == expected
    child = _server(lab, provider, env=fields)
    _denied(child, provider, "nested_delegation_denied", 1, 2)
    _denied(child, "kimi" if provider != "kimi" else "agy", "nested_delegation_denied", 1, 2)
    assert child.call("followup", task_id=task, request_key="next",
                      instruction="never")["code"] == "nested_delegation_denied"
    assert child.close() == 0
    _finished(lab, owner, provider, task)
    assert _call(owner, "result", task_id=task, section="answer")["delegation"] == expected
    [(saved, kind, startup, facts, state)] = _rows(lab)
    assert (saved, kind, state) == (task, "dispatch", "released")
    launch = json.loads(startup)["settings"]["delegation"]
    assert launch["grant"] == json.loads(facts)["delegation"]["grant"] == expected["grant_summary"]
    _markers(lab, provider, task, 1, "deny")
    assert owner.close() == 0


@pytest.mark.parametrize("provider,vendor", [("agy", "anthropic"), ("codex", "openai")])
def test_same_family_lifecycle_and_original_effective_configuration(lab, provider, vendor):
    _policy(lab, [provider])
    _plan(lab, provider, follow=True)
    owner = _server(lab, provider)
    task = _running(lab, owner, provider)
    assert owner.dispatch(provider)["replayed"]
    assert owner.dispatch(provider, nested_delegation="allow")["code"] == "request_key_conflict"
    first = _finished(lab, owner, provider, task)

    def check(head, text):
        args = {"task_id": task, "turn_id": head["turn_id"]}
        answer = _call(owner, "result", section="answer", **args)
        assert (answer["text"], answer["operation_id"]) == (text, head["operation_id"])
        for view in ("full", "summary"):
            config = _call(owner, "result", section="configuration", view=view, **args)
            assert config["delegation"] == head["delegation"] == answer["delegation"]
            assert config["subject"]["model_origin"] == {"level": "native_confirmed", "value": vendor}, config
            if provider == "agy":
                assert config["subject"]["account_scope"]["value"] == "claude_gpt"
            assert config["subject"]["harness"]["value"] == provider

    check(first, "one")
    follow = _call(owner, "followup", task_id=task, request_key="next", instruction="continue")
    second = _call(owner, "wait", task_id=task, seconds=3)
    assert second["final"] and second["operation_id"] == follow["operation_id"] != first["operation_id"], second
    check(second, "two")
    check(first, "one")
    assert _call(owner, "close", task_id=task)["task_closed"]
    assert _call(owner, "status", task_id=task)["task_closed"]
    _markers(lab, provider, task, 1, "deny", count=2 if provider == "agy" else 1)
    assert [row[1] for row in _rows(lab)] == ["dispatch", "followup"]
    assert owner.close() == 0


@pytest.mark.parametrize("provider", ["codex", "agy", "kimi", "dsh"])
def test_max_depth_two_allows_two_hops_and_denies_the_third_before_capacity(lab, provider):
    target = "kimi" if provider != "kimi" else "agy"
    _policy(lab, [provider, target], depth=2, extra="[delegation.concurrency]\nmax_open=2")
    _plan(lab, provider)
    _plan(lab, target)
    owner = _server(lab, provider)
    task = _running(lab, owner, provider, nested_delegation="allow")
    parent = _markers(lab, provider, task, 1, "allow")
    child = _server(lab, provider, env=parent)
    delegated = _running(lab, child, target, key="second", nested_delegation="allow")
    child_fields = _markers(lab, target, delegated, 2, "deny")
    expected = {"parent_task_id": task, "delegation_depth": 2, "same_family": False, "nested_delegation": "deny"}
    head = _call(child, "status", task_id=delegated)
    assert head["delegation"].items() >= expected.items()
    parent_id = json.loads(parent[DELEGATION_GRANT])["delegation_id"]
    assert head["escalate_to"] == head["delegation"]["parent_delegation_id"] == parent_id
    assert child.call("cancel", task_id=task)["code"] == "delegation_scope_denied"
    grandchild = _server(lab, target, env=child_fields)
    _denied(grandchild, target, "delegation_depth_exceeded", 2, 2)
    _denied(grandchild, provider, "delegation_depth_exceeded", 2, 2)
    assert grandchild.close() == 0
    assert [row[0] for row in _rows(lab)] == [task, delegated]
    _markers(lab, target, delegated, 2, "deny")
    _markers(lab, provider, task, 1, "allow")
    _finished(lab, child, target, delegated)
    _finished(lab, owner, provider, task)
    assert child.close() == owner.close() == 0


@pytest.mark.parametrize("strict", [False, True])
def test_default_or_unconfirmed_caller_cannot_self_delegate_even_with_a_known_target(lab, strict):
    if strict:
        _policy(lab, ["agy"], strict=True)
    owner = _server(lab, "agy")
    reason = "model_origin_unconfirmed" if strict else "same_family"
    assert _call(owner, "list_delegates", requested_name="agy")["requested"]["reason"] == reason
    rejected = owner.dispatch("agy", model="claude-opus-5-5")
    assert rejected["code"] == (reason if strict else "same_provider_delegation")
    assert rejected["this_call_may_have_sent"] is False and rejected["caller_family" if not strict else "provider"] == "agy"
    assert not _rows(lab) and not lab.peers.events("agy")
    assert owner.close() == 0


def test_catalog_then_actual_origin_gate_uses_only_the_live_bound_parent(lab):
    _policy(lab, ["agy"], depth=2, strict=True)
    _plan(lab, "agy", model="gemini-4-neon")
    owner = _server(lab, "kimi")
    task = _running(lab, owner, "agy")
    parent = _markers(lab, "agy", task, 1, "allow")
    catalog = lab.root / "model-catalog.toml"
    catalog.write_text("""schema = "agent-chancery-model-catalog/v1"
[models.gemini-5-future]
origin = "google"
quota_group = "gemini"
""")
    catalog.chmod(0o600)
    menu = deepcopy(SESSION)
    for model, label in (("claude-opus-5-5", "Claude Opus 5.5"), ("unknown-id", "Other"),
                         ("gemini-5-future", "Gemini Future")):
        menu["models"]["availableModels"].append({"modelId": model + "-high", "name": label + " (High)"})
        menu["configOptions"][0]["options"].append({"value": model, "name": label})
    listing = "\n".join(row["modelId"] + "\t" + row["name"] for row in menu["models"]["availableModels"])
    lab.peers.plan("agy", _auth_steps({"result": menu}, closes=True), connection=2)
    _plan(lab, "agy", connection=3)
    child = _server(lab, "agy", env={**parent, "TEST_AGY_MENU": listing})
    report = _call(child, "info", section="agents", provider="agy")
    options = report["catalogs"]["agy"]["combinations"]
    by_model = {row["model"]: row for row in options if row["effort"] == "high"}
    assert by_model["gemini-5-future"]["subject"]["account_scope"]["value"] == "gemini"
    for model, code in (("gemini-4-neon", "same_model_origin"), ("unknown-id", "model_origin_unconfirmed"),
                        ("gemini-5-future", "same_model_origin")):
        assert not by_model[model]["selectable"] and by_model[model]["reason"] == code, options
        reply = child.dispatch("agy", key=model, model=model, reasoning_effort="high")
        assert reply["code"] == code and not reply["this_call_may_have_sent"], reply
    assert len(_rows(lab)) == 1 and not lab.peers.events("agy", connection=3)
    item = by_model["claude-opus-5-5"]
    assert item["selectable"] and item["subject"]["model_origin"] == {"value": "anthropic", "level": "catalog"}
    listed = _call(child, "list_delegates")
    row, = (row for row in listed["rows"] if row["provider"] == "agy")
    assert row["subject"] == item["subject"] and row["combination"]["dispatch"] == item["dispatch"]
    worker = _running(lab, child, "agy", key="different", model="claude-opus-5-5", reasoning_effort="high", connection=3)
    _markers(lab, "agy", worker, 2, "deny", count=2)
    _finished(lab, child, "agy", worker, connection=3)
    actual = _call(child, "result", section="configuration", task_id=worker)
    assert actual["delegation"].items() >= {"same_family": True, "parent_task_id": task,
                                    "nested_delegation": "deny", "delegation_depth": 2}.items()
    assert actual["subject"]["model_origin"] == {"value": "anthropic", "level": "native_confirmed"}
    _finished(lab, owner, "agy", task)
    expired = child.call("followup", task_id=worker, request_key="expired", instruction="no live proof")
    assert expired["code"] == "model_origin_unconfirmed" and expired["reason"] == "caller_origin_unknown"
    assert len(_rows(lab)) == 2 and child.close() == owner.close() == 0



@pytest.mark.parametrize("scope,limits", [
    ("open", "[delegation.concurrency]\nmax_open=1"),
    ("global_execution", "[delegation]\nmax_active=1"),
    ("provider_execution", "[delegation.concurrency]\nmax_open=4\n[delegation.concurrency.providers.agy]\nmax_active=1"),
])
def test_same_and_cross_family_contend_for_the_same_last_slot(lab, scope, limits):
    _policy(lab, ["agy"], extra=limits)
    _plan(lab, "agy")
    callers = [_server(lab, "agy"), _server(lab, "kimi")]
    ids = [mcp.begin_call("dispatch", workspace=str(lab.workspace), instruction="one slot", provider="agy",
                          request_key=f"racer-{i}") for i, mcp in enumerate(callers)]
    replies = [mcp.receive_call(key) for mcp, key in zip(callers, ids)]
    [winner] = [i for i, reply in enumerate(replies) if "code" not in reply]
    task, denial = replies[winner]["task_id"], replies[1-winner]
    assert denial["code"] == "capacity_reached" and denial["limit_scope"] == scope
    assert denial["accepted"] is False and denial["this_call_may_have_sent"] is False
    assert [row["task_id"] for row in denial["occupants"]] == [task]
    assert [row[0] for row in _rows(lab)] == [task]
    lab.peers.wait_gate("agy", "running")
    not_free = _call(callers[0], "list_delegates", requested_name="agy")["requested"]
    assert not_free["reason"] == "capacity_reached"
    assert not lab.peers.events("agy", connection=2)
    _finished(lab, callers[winner], "agy", task)
    assert callers[0].close() == callers[1].close() == 0


def test_same_family_reconnects_cannot_claim_two_first_session_bursts(lab):
    _policy(lab, ["agy"], extra="""[delegation.concurrency]
max_open=4
[delegation.concurrency.providers.agy]
max_active=1
first_session_burst=2""")
    _plan(lab, "agy")
    _plan(lab, "agy", connection=2)
    other = _server(lab, "kimi")
    cross = _running(lab, other, "agy", key="regular")
    same = [_server(lab, "agy", env={"ANTIGRAVITY_CONVERSATION_ID": "one-session"}) for _ in range(2)]
    before = _call(same[0], "list_delegates", requested_name="agy")["requested"]["capacity"]
    assert before["active"] == 1 and before["burst_available"] == 2 and before["caller_granularity"] == "session"
    calls = [mcp.begin_call("dispatch", workspace=str(lab.workspace), provider="agy", request_key=f"burst-{i}",
                            instruction="claim burst") for i, mcp in enumerate(same)]
    replies = [mcp.receive_call(call) for mcp, call in zip(same, calls)]
    [index] = [i for i, reply in enumerate(replies) if "code" not in reply]
    second, refused = replies[index]["task_id"], replies[1-index]
    assert refused["code"] == "capacity_reached" and refused["reason"] == "caller_already_active", refused
    assert refused["pool"]["burst_available"] == 1 and refused["pool"]["caller_active"] == 1
    lab.peers.wait_gate("agy", "running", connection=2)
    again = _call(same[1-index], "list_delegates", requested_name="agy")["requested"]
    assert again["reason"] == "capacity_reached" and again["capacity"]["caller_active"] == 1
    assert [row[0] for row in _rows(lab)] == [cross, second] and not lab.peers.events("agy", connection=3)
    _finished(lab, same[index], "agy", second, connection=2)
    _finished(lab, other, "agy", cross)
    assert other.close() == same[0].close() == same[1].close() == 0



def test_modeb_rechecks_the_same_identity_and_resumes_without_promoting_it(lab):
    from contract.mcp_cases import settled
    from contract.v024_cases import plan_acp

    with open_state(lab.root):
        original = read_file(lab.root).data
    _policy(lab, ["kimi"], depth=2)
    plan_acp(lab, "kimi", None, answer="one", followup=(None, "two"))
    owner = _server(lab, "kimi")
    assert _call(owner, "list_delegates", requested_name="kimi")["requested"]["status"] == "available"
    task = owner.dispatch("kimi", instruction="first")["task_id"]
    first = settled(owner, task)
    prompt = lab.peers.received("kimi", method="session/prompt")[0]["params"]["prompt"][0]["text"]
    assert prompt.startswith("[CHANCERY_DELEGATION]") and prompt.endswith("\n\nfirst")
    fields = _markers(lab, "kimi", task, 1, "deny")
    child = _server(lab, "kimi", env=fields)
    _denied(child, "kimi", "nested_delegation_denied", 1, 2)
    assert child.close() == 0
    result = _call(owner, "result", task_id=task, section="configuration")
    assert result["subject"]["harness"]["value"] == "kimi"
    assert "delegation" not in json.loads(result["text"])["requested"]
    follow = _call(owner, "followup", task_id=task, request_key="again", instruction="next")
    assert settled(owner, task)["operation_id"] == follow["operation_id"] != first["operation_id"]
    assert _call(owner, "result", task_id=task)["text"] == "two"
    resumed = lab.peers.received("kimi", connection=2, method="session/prompt")[0]["params"]["prompt"][0]["text"]
    assert resumed == ("next\n\n[CHANCERY_DELEGATION_DELTA] event=recovered delegation_id="
                       + first["delegation"]["grant_summary"]["delegation_id"]
                       + " deliver_to=lead [/CHANCERY_DELEGATION_DELTA]")
    _markers(lab, "kimi", task, 1, "deny", count=2)
    with open_state(lab.root) as state:
        publish_policy(state, original, expected_revision=read_file(lab.root).revision, source="policy_edit")
    assert owner.call("followup", task_id=task, request_key="again",
                      instruction="next")["code"] == "same_provider_delegation"
    assert owner.close() == 0



def test_delegated_worker_without_native_session_cannot_reclaim_a_burst_on_reconnect(lab):
    _policy(lab, ["kimi"], depth=2, extra="""[delegation.concurrency]
max_open=4
[delegation.concurrency.providers.kimi]
max_active=1
first_session_burst=1""")
    _plan(lab, "dsh")
    _plan(lab, "kimi")
    owner = _server(lab, "agy")
    parent = _running(lab, owner, "dsh")
    fields = _markers(lab, "dsh", parent, 1, "allow")
    first, second = (_server(lab, "dsh", env=fields) for _ in range(2))
    task = _running(lab, first, "kimi", key="child")
    assert _call(second, "tasks", scope="mine")["tasks"][0]["task_id"] == task
    refused = second.dispatch("kimi", key="same-parent")
    assert refused["code"] == "capacity_reached" and refused["reason"] == "caller_already_active"
    assert not lab.peers.events("kimi", connection=2)
    _finished(lab, first, "kimi", task)
    _finished(lab, owner, "dsh", parent)
    assert first.close() == second.close() == owner.close() == 0


def test_same_family_codex_default_keeps_mcp_connected(lab):
    _policy(lab, ["codex"], depth=2)
    _plan(lab, "codex")
    owner = _server(lab, "codex")
    task = _running(lab, owner, "codex")
    assert owner.dispatch("codex", nested_delegation="deny")["replayed"]
    assert json.loads(_rows(lab)[0][2])["settings"]["nested_delegation"] == "deny"
    assert not lab.peers.received("codex", method="config/read")
    _finished(lab, owner, "codex", task)
    assert owner.close() == 0


@pytest.mark.parametrize("previous,actual,expected_vendor", [
    ("gpt-6.2-sol", "gpt-5", "openai"),
    ("gpt-6.2-sol", "unregistered-backend", None),
    ("unobserved-prior", "gpt-5", None),
])
def test_bound_model_reroute_cannot_leave_a_stale_vendor_claim(lab, previous, actual, expected_vendor):
    # Use an ordinary cross-family call to cover the shared read path independently of opt-in.
    completed = codex_frames.completed_steps(text="after reroute")
    item = completed[-1]["send"]["params"]["turn"]["items"][0]
    lab.peers.plan("codex", [
        *_open_codex(lab), *codex_frames.turn_steps(),
        *codex_frames.history_steps(lab.workspace, items={codex_frames.TURN_ID: [[item]]}),
        codex_frames.model_rerouted(from_model=previous, to_model=actual), *completed, {"gate": "open"},
    ])
    owner = _server(lab, "kimi")
    task = owner.dispatch("codex")["task_id"]
    head = _call(owner, "wait", task_id=task, seconds=3)
    assert head["final"], head
    for view in ("summary", "full"):
        result = _call(owner, "result", section="configuration", task_id=task, turn_id=head["turn_id"], view=view)
        fact = result["subject"]["model_origin"]
        assert fact == {"value": expected_vendor, "level": "native_confirmed" if expected_vendor else "unknown"}
        if previous == "gpt-6.2-sol":
            assert result["subject"]["model"] == {"value": actual, "level": "native_confirmed"}
        else:
            assert result["subject"]["model"]["level"] == "unknown"
    assert head["configuration"]["thread_settings"]["model"]["value"] == "gpt-6.2-sol"
    assert owner.close() == 0


@pytest.mark.parametrize("provider", ["agy", "codex"])
def test_tightened_depth_does_not_leave_a_live_worker_with_a_spare_hop(lab, provider):
    _policy(lab, [provider], depth=2)
    _plan(lab, provider, follow=True)
    owner = _server(lab, provider)
    task = _running(lab, owner, provider, nested_delegation="allow")
    first = _finished(lab, owner, provider, task)
    fields = _markers(lab, provider, task, 1, "allow")
    with open_state(lab.root) as state:
        raw = read_file(lab.root)
        limited = raw.data.replace(b"max_depth=2", b"max_depth=1")
        assert limited != raw.data
        publish_policy(state, limited, expected_revision=raw.revision, source="policy_edit")
    child = _server(lab, provider, env=fields)
    _denied(child, provider, "delegation_depth_exceeded", 1, 1)
    assert child.close() == 0
    response = owner.call("followup", task_id=task, request_key="under-limit", instruction="continue")
    if provider == "codex":
        # The existing server cannot replace its inherited environment between turns.
        assert response["code"] == "delegation_context_changed" and not response["this_call_may_have_sent"]
        assert len(lab.peers.received("codex", method="turn/start")) == 1 and len(_rows(lab)) == 1
        assert _call(owner, "status", task_id=task)["operation_id"] == first["operation_id"]
    else:
        # A new ACP connection receives the tightened permission on resume.
        second = _call(owner, "wait", task_id=task, seconds=3)
        assert second["state"] == "completed" and second["operation_id"] == response["operation_id"]
        assert second["delegation"]["nested_delegation"] == "deny" and len(_rows(lab)) == 2
        _markers(lab, provider, task, 1, "deny", count=2)
    earlier = _call(owner, "result", task_id=task, turn_id=first["turn_id"], section="configuration")
    assert earlier["delegation"]["nested_delegation"] == "allow"
    assert _call(owner, "close", task_id=task)["task_closed"] and owner.close() == 0


@pytest.mark.parametrize("first_has_session", [False, True])
def test_worker_burst_survives_native_session_metadata_changes(lab, first_has_session):
    _policy(lab, ["agy"], depth=2, extra="""[delegation.concurrency]
max_open=4
[delegation.concurrency.providers.agy]
max_active=1
first_session_burst=2""")
    _plan(lab, "agy")
    _plan(lab, "agy", connection=2)
    owner = _server(lab, "kimi")
    parent = _running(lab, owner, "agy")
    markers = _markers(lab, "agy", parent, 1, "allow")
    # A resumed worker may acquire or lose native conversation metadata.
    session = {"ANTIGRAVITY_CONVERSATION_ID": "worker-session"}
    first, restored = (_server(lab, "agy", env={**markers, **(session if known else {})})
                       for known in (first_has_session, not first_has_session))
    child = _running(lab, first, "agy", key="one", connection=2)
    refused = restored.dispatch("agy", key="no-second-burst")
    assert refused.get("code") == "capacity_reached" and refused["reason"] == "caller_already_active", refused
    assert refused["pool"]["caller_active"] == 1 and refused["pool"]["burst_available"] == 1
    listed = _call(restored, "list_delegates", requested_name="agy")["requested"]
    assert listed["reason"] == "capacity_reached" and listed["capacity"]["caller_active"] == 1
    assert [t["task_id"] for t in _call(restored, "tasks", scope="mine")["tasks"]] == [child]
    assert len(_rows(lab)) == 2 and not lab.peers.events("agy", connection=3)
    _finished(lab, first, "agy", child, connection=2)
    _finished(lab, owner, "agy", parent)
    assert first.close() == restored.close() == owner.close() == 0

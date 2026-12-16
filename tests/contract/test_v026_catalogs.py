"""Discover the native catalog on the MCP connection without starting a business turn."""

from contextlib import closing
import json
from pathlib import Path
import sys
from textwrap import dedent

import pytest

from chancery.common import utc_now
from chancery.state.generation import open_state
from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.contract.mcp_cases import accepted, db_read, eventually, native_result, prompt, retired, settled
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v026_agy_respond import _start
from tests.contract.test_v026_turn_evidence import _agy_plan
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import begin_codex, final_turn, opening
from tests.peers.codex_frames import THREAD_ID, frame, initialize_steps, resume_steps, settings_updated, turn_steps
from tests.peers.control import BINARIES, startup_steps


def read_steps(lab, model, effort, path, label):
    result = frame("thread-start-result", workspace=lab.workspace)["result"]["thread"]
    result.update(model=model, reasoningEffort=effort, path=str(path))
    return [
        {"recv": {"method": "thread/read", "params": {"threadId": THREAD_ID, "includeTurns": False}},
         "capture_id": label},
        {"send": {"result": {"thread": result}}, "reply_to": label},
    ]


def _catalog_program(path, *, unsupported=False, timed_out=False, quota=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!{sys.executable}\n" + dedent(f"""
        import json
        import os
        from pathlib import Path
        import sys

        if sys.argv[1:] == ["--version"]:
            print("fixture-codex 1")
            raise SystemExit(0)
        assert sys.argv[1:] == ["app-server", "--listen", "stdio://"]
        home = Path(os.environ["CODEX_HOME"])
        with (home / "catalog-wire.jsonl").open("a", encoding="utf-8", buffering=1) as log:
            for line in sys.stdin:
                message = json.loads(line)
                log.write(line)
                method = message["method"]
                if method == "initialized":
                    continue
                reply = {{"id": message["id"]}}
                if method == "initialize":
                    reply["result"] = {{"userAgent": "fixture-codex/1", "codexHome": str(home)}}
                elif method == "model/list":
                    if {timed_out!r}:
                        continue
                    if {unsupported!r}:
                        reply["error"] = {{"code": -32601, "message": "method not found"}}
                    else:
                        cursor = message["params"].get("cursor")
                        rows = [("fixture-astra", ["xhigh"]), ("fixture-terra", ["high"])] if cursor else [
                            ("fixture-sol", ["low", "high", "max"])
                        ]
                        reply["result"] = {{
                            "data": [{{"model": model, "supportedReasoningEfforts": [
                                {{"reasoningEffort": effort}} for effort in efforts
                            ]}} for model, efforts in rows],
                            "nextCursor": None if cursor else "next-models",
                        }}
                elif method == "account/rateLimits/read":
                    if {quota is None!r}:
                        reply["error"] = {{"code": -32601, "message": "method not found"}}
                    else:
                        reply["result"] = {quota!r}
                else:
                    raise AssertionError("unexpected business RPC: " + method)
                print(json.dumps(reply), flush=True)
    """), encoding="utf-8")
    path.chmod(0o700)


def test_codex_available_combinations_and_exclusions_before_first_dispatch(lab):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary)
    with open_state(lab.root):
        publish_fixture_policy(lab.root, b"""schema=1
        [delegation]
        allow = [
            {provider="codex", model="fixture-sol", effort="high", service_tier="standard"},
            {provider="codex", model="fixture-sol", effort="max", service_tier="standard"},
            {provider="codex", model="fixture-astra", effort="xhigh", service_tier="standard"},
            {provider="codex", model="fixture-terra", effort="high", service_tier="standard"},
        ]
        """)
    first = lab.serve("--codex-binary", binary, client_name="claude-code")
    arguments = {"section": "agents", "provider": "codex"}
    lookup = 'info(section="agents", provider="codex")'
    note = first.greeting["instructions"]
    assert "codex 的省参首派缺少可确认的默认模型配置" in note and lookup in note
    assert "暂不可委派 codex" not in note
    general = first.call("info")
    assert general["candidate_scope"] == "default_dispatch"
    assert general["unavailable"]["codex"] == "model_configuration_unknown"
    assert any(lookup in hint for hint in general["agent_diagnostics"])
    rejection = first.dispatch("codex", key="missing-default")
    assert rejection["code"] == "delegation_unresolved" and rejection["accepted"] is False
    assert rejection["reason"] == rejection["unavailable_reason"] == "model_configuration_unknown"
    assert rejection["this_call_may_have_sent"] is False
    assert all(text in rejection["message"] for text in ("省参首派", "显式选获准组合", "备选清单按省参派发", lookup))
    directed = first.call("info", **arguments)
    assert "quota_hint" not in directed
    assert directed["entries"][0]["reason"] == "model_configuration_unknown"
    assert any(lookup in hint for hint in directed["diagnostics"])
    catalog = directed["catalogs"]["codex"]
    assert catalog["status"] == "observed" and catalog["source"] == "model/list"
    catalog_modules = {"chancery.agents.codex_catalog", "chancery.native.codex",
                       "chancery.native.codex.connection"}
    assert catalog_modules <= {row["module"] for row in first.call("info", section="source")["modules"]}
    assert catalog["auth"] == "unknown"
    allowed = {(row["model"], row["effort"]) for row in catalog["combinations"] if row["selectable"]}
    assert allowed == {("fixture-sol", "high"), ("fixture-sol", "max"),
                       ("fixture-astra", "xhigh"), ("fixture-terra", "high")}
    [excluded] = [row for row in catalog["combinations"] if row["effort"] == "low"]
    assert excluded["availability"] == "unavailable" and excluded["reason"] == "not_in_allowlist"
    for row in catalog["combinations"]:
        if row["selectable"]:
            assert row["service_tier"] == "standard" and row["availability"] == "unverified"
    assert first.call("info", section="agents")["catalogs"]["codex"] == catalog
    assert first.call("tasks")["tasks"] == []
    native_log = Path(lab.env["CODEX_HOME"]) / "catalog-wire.jsonl"
    frames = [json.loads(line) for line in native_log.read_text().splitlines()]
    assert [frame["method"] for frame in frames] == [
        "initialize", "initialized", "model/list", "model/list", "account/rateLimits/read",
    ]
    assert frames[-2]["params"]["cursor"] == "next-models"
    assert "params" not in frames[-1]

    # A new connection and home never borrow the first observation.
    other_home = lab.home / "other-codex"
    other_home.mkdir()
    second = lab.serve("--codex-binary", binary, "--codex-home", other_home, client_name="claude-code")
    unobserved = second.call("info", section="agents")["catalogs"]["codex"]
    assert unobserved["reason"] == "native_catalog_not_requested" and unobserved["next_step"]
    assert not (other_home / "catalog-wire.jsonl").exists()
    second_modules = {row["module"] for row in second.call("info", section="source")["modules"]}
    assert "chancery.agents.codex_catalog" not in second_modules
    assert second.call("info", **arguments)["catalogs"]["codex"]["status"] == "observed"
    assert (other_home / "catalog-wire.jsonl").is_file()
    assert first.close() == second.close() == 0


def test_explicit_native_catalog_rejection_reports_unsupported(lab):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary, unsupported=True)
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code")
    catalog = mcp.call("info", section="agents", provider="codex")["catalogs"]["codex"]
    assert catalog["status"] == "unsupported" and catalog["reason"] == "native_model_list_method_not_found"
    assert "combinations" not in catalog and catalog["next_step"]


_GUARD_PROBES = """
from pathlib import Path
import sys

guard = Path.cwd().parent / "block-probes"
def refuse_spawn(event, args):
    if event in ("subprocess.Popen", "os.posix_spawn", "os.fork", "os.system", "os.exec") and guard.exists():
        raise AssertionError("this catalog call attempted to launch a child")
sys.addaudithook(refuse_spawn)
"""


def test_codex_catalog_cached_read_and_cooldown_avoid_a_second_process(lab):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary, timed_out=True)
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code", env=_child_patch(lab, _GUARD_PROBES))
    arguments = {"section": "agents", "provider": "codex"}
    refresh = {"tool": "info", "arguments": arguments | {"refresh": True}}
    log = Path(lab.env["CODEX_HOME"]) / "catalog-wire.jsonl"
    guard = lab.directory / "block-probes"
    guard.touch()
    empty = mcp.call("info", **arguments, refresh=False)["catalogs"]["codex"]
    assert empty["observed_at"] is None and not empty["stale"] and empty["last_failure_reason"] is None
    assert empty["refresh"] == refresh and not log.exists()
    guard.unlink()

    probe_id = mcp.begin_call("info", **arguments)
    first = mcp.receive_call(probe_id)["catalogs"]["codex"]
    assert first["status"] == "unverified" and first["reason"] == "native_catalog_timeout"
    first_log = log.read_bytes()
    assert first_log.count(b'"method":"model/list"') == 1

    guard.touch()
    assert mcp.call("info", **arguments)["catalogs"]["codex"] == first
    cached = mcp.call("info", **arguments, refresh=False)["catalogs"]["codex"]
    assert cached["observed_at"] == first["observed_at"] and not cached["stale"]
    assert cached["last_failure_reason"] == "native_catalog_timeout" and cached["refresh"] == refresh
    assert log.read_bytes() == first_log
    guard.unlink()

    forced = mcp.call("info", **refresh["arguments"])["catalogs"]["codex"]
    assert forced["last_failure_reason"] == "native_catalog_timeout"
    assert forced["observed_at"] > first["observed_at"]
    assert log.read_bytes().count(b'"method":"model/list"') == 2
    guard.touch()
    assert mcp.call("info", **arguments)["catalogs"]["codex"]["observed_at"] == forced["observed_at"]
    guard.unlink()

    # Replacing the program bypasses the failed binary's cooldown.
    _catalog_program(binary)
    replaced = mcp.call("info", **arguments)["catalogs"]["codex"]
    assert replaced["status"] == "observed" and replaced["combinations"]
    output = eventually(
        lambda: next((row["output"] for row in mcp.call("info", section="calls")["records"]
                      if row["jsonrpc_id"] == probe_id), None),
        lambda output: output is not None,
    )
    assert output["stage"] == "catalog_probe" and output["flushed"] is True
    assert output["reason"] == output["code"] == "native_catalog_timeout"
    assert "catalogs" not in output and "observed_at" not in output


def test_agy_cached_catalog_keeps_expired_observations_and_the_latest_probe_failure(lab):
    from tests.unit.test_v027_agy_probe import SESSION, _auth_steps

    with closing(open_state(lab.root)):
        publish_fixture_policy(lab.root, INITIAL_POLICY_WITH_AGY)
    lab.peers.plan("agy", _auth_steps({"result": SESSION}, closes=True))
    lab.peers.plan("agy", _auth_steps({"result": SESSION}, closes=True), connection=2)
    mcp = connect(lab, "--agy-binary", BINARIES["agy"], env=_child_patch(lab, _GUARD_PROBES))
    arguments = {"section": "agents", "provider": "agy"}
    guard = lab.directory / "block-probes"
    guard.touch()
    empty = mcp.call("info", **arguments, refresh=False)["catalogs"]["agy"]
    assert empty["observed_at"] is None and empty["last_failure_reason"] is None
    assert empty["refresh"] == {"tool": "info", "arguments": arguments | {"refresh": True}}
    assert not lab.peers.events("agy")
    guard.unlink()

    live = mcp.call("info", **arguments, refresh=True)["catalogs"]["agy"]
    assert live["cli_menu"]["auth"]["status"] == "authenticated"
    forced = mcp.call("info", **arguments, refresh=True)["catalogs"]["agy"]
    assert forced["observed_at"] > live["observed_at"]
    assert lab.peers.received("agy", method="session/new", connection=2)
    guard.touch()
    cached = mcp.call("info", **arguments, refresh=False)["catalogs"]["agy"]
    assert cached == forced and not cached["stale"]

    expired_at = "2000-01-01T00:00:00Z"
    from chancery.state.modeb_schema import read_meta

    with open_state(lab.root) as state, state.write() as tx:
        for kind in ("menu", "auth"):
            [row] = tx._db.execute("SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ?",
                                   (f"probe/agy-{kind}-*",))
            key = row["k"]
            metadata = read_meta(tx._db, "inventory", key)
            saved = metadata["settings"]
            saved["evidence"]["observed_at"] = expired_at
            saved["attempt"] = (saved["evidence"] if kind == "auth"
                                else {"status": "timeout", "observed_at": utc_now()})
            tx.put_meta("inventory", key, metadata)
    stale = mcp.call("info", **arguments, refresh=False)["catalogs"]["agy"]
    assert stale["observed_at"] == expired_at and stale["stale"] and stale["status"] == "stale"
    assert stale["last_failure_reason"] == "agy_menu_timed_out"
    assert stale["cli_menu"]["items"] and all("dispatch" not in row for row in stale["cli_menu"]["items"])


@pytest.mark.parametrize("provider", ("kimi", "dsh"))
def test_acp_catalog_explains_missing_original_session_before_dispatch(lab, provider):
    mcp = lab.serve(client_name="claude-code")
    catalog = mcp.call("info", section="agents", provider=provider)["catalogs"][provider]
    assert catalog["status"] == "unverified" and catalog["reason"] == "native_catalog_requires_session"
    assert catalog["next_step"] and "combinations" not in catalog
    assert mcp.call("tasks")["tasks"] == []


@pytest.mark.parametrize("provider", ("kimi", "dsh"))
def test_acp_catalog_is_populated_by_original_native_negotiation(lab, provider):
    next_input = "second turn"
    plan_acp(lab, provider, "first turn", followup=(next_input, "second answer"))
    mcp = lab.serve(client_name="claude-code")
    receipt = accepted(mcp.dispatch(provider, instruction="first turn"), provider)
    task = receipt["task_id"]
    settled(mcp, task)
    catalog = mcp.call("info", section="agents")["catalogs"][provider]
    assert catalog["status"] == "observed" and catalog["source"] == "acp.configOptions"
    [high] = [row for row in catalog["combinations"] if row["effort"] == "high" and row["selectable"]]
    assert high["dispatch"]["model"] == high["model"]
    second = lab.serve(client_name="claude-code")
    assert second.call("info", section="agents", provider=provider)["catalogs"][provider]["reason"] == "native_catalog_requires_session"
    retired(lab, mcp, task)
    rejected = mcp.call("followup", task_id=task, instruction=next_input, request_key="bad-effort",
                        model=high["model"], reasoning_effort="absent-fixture-effort")
    assert rejected["code"] == "model_combination_unavailable" and rejected["this_call_may_have_sent"] is False
    assert "high" in rejected["available_efforts"]
    assert not lab.peers.received(provider, connection=2, method="session/prompt")


def test_dsh_legacy_unique_display_name_is_sent_as_native_id(lab):
    plan_acp(lab, "dsh", "native name alias")
    mcp = lab.serve(client_name="claude-code")
    receipt = accepted(mcp.dispatch("dsh", instruction="native name alias", model="DeepSeek-V4.1-Flash"), "dsh")
    head = settled(mcp, receipt["task_id"])
    from chancery.state.modeb_store import read_turn_config

    [(config, selection, operation, connection)] = db_read(lab, """
        SELECT t.config,o.selection,o.operation_id,t.connection_id
        FROM turn t JOIN operation o ON t.op=o.id WHERE t.turn_id=?
    """, (head["turn_id"],))
    saved = read_turn_config(config, selection, operation, connection)
    assert saved["effective"]["model"]["value"] == '["deepseek-account","deepseek-flash"]'
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


def test_pinned_codex_menu_gives_alternatives_before_an_incompatible_dispatch(lab):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary)
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code")
    assert mcp.call("info", section="agents", provider="codex")["catalogs"]["codex"]["status"] == "observed"
    rejected = mcp.dispatch("codex", model="fixture-terra", reasoning_effort="ultra")
    assert rejected["code"] == "model_combination_unavailable"
    assert rejected["available_efforts"] == ["high"] and rejected["accepted"] is False
    assert mcp.call("tasks")["tasks"] == []


@pytest.mark.parametrize("provider", ("codex", "kimi", "dsh", "agy"))
def test_inventory_entries_and_catalogs_share_delegation_block(lab, enable_agy, provider):
    with open_state(lab.root):
        publish_fixture_policy(lab.root, f'schema=1\n[delegation]\ndeny=[{{provider="{provider}"}}]\n'.encode())
    mcp = lab.serve(client_name="claude-code")
    view = mcp.call("info", section="agents", provider=provider)
    [entry] = view["entries"]
    assert entry["dispatchable"] is False
    assert entry["reason"] == view["catalogs"][provider]["reason"] == "denied_by_policy"
    assert mcp.dispatch(provider)["reason"] == entry["reason"]
    candidates = mcp.call("info")
    assert all(row["family"] != provider for row in candidates["candidates"])
    assert candidates["unavailable"][provider] == entry["reason"]


@pytest.mark.parametrize("blocker", ("capacity_reached", "policy_invalid", "policy_missing"))
def test_every_public_dispatch_view_uses_the_admission_blocker(lab, enable_agy, blocker):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary)
    with open_state(lab.root):
        publish_fixture_policy(lab.root, b"schema=1\n[delegation]\nmax_active=1\n")
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code")
    catalog = mcp.call("info", section="agents", provider="codex")["catalogs"]["codex"]
    assert any(row["selectable"] for row in catalog["combinations"])
    policy = lab.root / "policy.toml"
    if blocker == "policy_invalid":
        from hashlib import sha256

        data = b"[delegation\n"
        policy.write_bytes(data)
        revision = sha256(data).hexdigest()
        with open_state(lab.root) as state, state.write() as tx:
            tx.put_meta("policy", "current", {"v": 1, "revision": revision, "sha256": revision})
    elif blocker == "policy_missing":
        policy.unlink()
    else:
        session = "offline-occupied"
        lab.peers.plan("kimi", [
            *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "held"),
            {"gate": "occupied"}, native_result("held", stopReason="end_turn"),
        ])
        accepted(mcp.dispatch("kimi", key="holding-slot"), "kimi")
        lab.peers.wait_gate("kimi", "occupied")
    try:
        summary = mcp.call("info")
        assert summary["candidates"] == []
        view = mcp.call("info", section="agents")
        for provider in ("codex", "dsh", "kimi", "agy"):
            [entry] = [row for row in view["entries"] if row["family"] == provider]
            assert not entry["dispatchable"] and entry["reason"] == blocker
            assert view["catalogs"][provider]["reason"] == blocker
            assert summary["unavailable"][provider] == blocker
            denied = mcp.dispatch(provider, key=f"blocked-{provider}")
            assert denied["accepted"] is False and denied["reason"] == blocker
            assert denied["code"] == ("capacity_reached" if blocker == "capacity_reached" else "policy_unavailable")
        cached = view["catalogs"]["codex"]["combinations"]
        assert len(cached) == len(catalog["combinations"])
        assert all(not row["selectable"] and row["reason"] == blocker for row in cached)
        inventory = lab.cli("agents", "list", "--state-dir", lab.root, "--json")
        assert inventory.returncode == 0, inventory.stderr
        inventory_view = json.loads(inventory.stdout)
        assert inventory_view["scope"] == "inventory_only"
        assert all("dispatchable" not in row for row in inventory_view["entries"])
    finally:
        if blocker == "capacity_reached":
            lab.peers.release("kimi", "occupied")
    assert mcp.close() == 0


def test_default_dispatch_and_explicit_catalog_use_their_own_policy_selection(lab):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary)
    with open_state(lab.root):
        publish_fixture_policy(lab.root, b"""schema=1
[defaults.codex]
model="fixture-sol"
effort="low"
[delegation]
deny=["codex/fixture-sol/low", "dsh"]
""")
    mcp = lab.serve("--codex-binary", binary, "--dsh-binary", lab.directory / "missing-dsh", client_name="claude-code")
    greeting = mcp.greeting["instructions"]
    assert "省参 codex 策略明确禁止" in greeting
    assert "暂不可委派 codex" not in greeting
    assert "dsh 策略明确禁止、服务找不到程序" in greeting
    before = mcp.call("list_delegates", requested_name="Codex")
    assert before["requested"]["status"] == "needs_verification"
    assert before["requested"]["default_reason"] == "denied_by_policy"
    summary = mcp.call("info")
    assert all(row["family"] != "codex" for row in summary["candidates"])
    view = mcp.call("info", section="agents", provider="codex")
    entry, = view["entries"]
    refused = mcp.dispatch("codex")
    assert refused["accepted"] is False and refused["reason"] == "denied_by_policy"
    assert entry["dispatchable"] is False and entry["reason"] == summary["unavailable"]["codex"] == refused["reason"]
    assert summary["candidate_scope"] == view["candidate_scope"] == "default_dispatch"
    rows = view["catalogs"]["codex"]["combinations"]
    low, = [row for row in rows if row["effort"] == "low"]
    assert low["selectable"] is False and low["reason"] == refused["reason"]
    assert any(row["model"] == "fixture-sol" and row["effort"] == "high" and row["selectable"] for row in rows)
    expected = {"blocker": "denied_by_policy", "program_reason": "program_missing"}
    assert expected.items() <= summary["route_facts"]["dsh"].items()
    assert summary["route_facts"]["codex"]["default_reason"] == "denied_by_policy"
    for page in (view, mcp.call("info", section="agents")):
        assert page["route_facts"]["codex"]["default_reason"] == "denied_by_policy"
        [codex] = [row for row in page["entries"] if row["family"] == "codex"]
        assert codex["default_reason"] == "denied_by_policy" and "blocker" not in codex
    named_dsh = mcp.call("list_delegates", requested_name="DSH")
    assert named_dsh["requested"]["status"] == "unavailable"
    assert expected.items() <= named_dsh["requested"].items()
    for reply in (named_dsh, mcp.call("info", section="agents")["delegates"]):
        [dsh] = [row for row in reply["excluded"] if row["provider"] == "dsh"]
        assert expected.items() <= dsh.items()
    named_codex = mcp.call("list_delegates", requested_name="Codex")
    assert named_codex["requested"]["status"] == "available"
    assert "blocker" not in named_codex["requested"]
    row = _delegate(named_codex, "codex")
    assert row["basis"] == "explicit_dispatch" and row["default_reason"] == "denied_by_policy"
    assert "denied_by_policy" not in row["limitations"]
    assert row["combination"]["availability"] == "unverified"
    dsh_refused = mcp.dispatch("dsh")
    assert dsh_refused["reason"] == "program_missing" and not dsh_refused["accepted"]
    assert expected.items() <= dsh_refused["route_facts"].items()
    assert dsh_refused["candidate_checks"] == [row]
    assert not mcp.call("tasks")["tasks"]
    assert mcp.close() == 0


@pytest.mark.parametrize("provider", ("kimi", "dsh", "agy"))
def test_acp_dispatch_compatibility_refusal_uses_the_native_effort_menu(lab, enable_agy, provider):
    if provider == "agy":
        lab.peers.plan(provider, _start(lab, "agy-select-menu")[:6])
        model = {"model": "gemini-4-neon"}
    else:
        lab.peers.plan(provider, startup_steps(provider, lab.workspace))
        model = {}
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch(provider, **model, reasoning_effort="not-a-native-effort"), provider)
    failed = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                        lambda row: row.get("write_status") == "not_written")
    assert "low" in failed["diagnostic"]["available_efforts"]
    assert not lab.peers.received(provider, method="session/prompt")


def test_agy_followup_checks_the_same_session_menu_before_prompt(lab, enable_agy):
    _agy_plan(lab)
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
    task = receipt["task_id"]
    settled(mcp, task)
    retired(lab, mcp, task)
    menu = mcp.call("info", section="agents", provider="agy")["catalogs"]["agy"]
    rejected = mcp.call("followup", task_id=task, request_key="new-agy", instruction="continue",
                        reasoning_effort="not-a-native-effort")
    assert rejected["code"] == "model_combination_unavailable" and rejected["this_call_may_have_sent"] is False
    expected = [item["effort"] for item in menu["combinations"] if item["model"] == "gemini-4-neon"]
    assert "low" in expected and rejected["available_efforts"] == expected
    assert not lab.peers.received("agy", connection=2, method="session/prompt")


def _codex_menu(lab, connection, efforts, *, model="gpt-6-luna"):
    initialize = initialize_steps()
    initialize[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    lab.peers.plan("codex", [
        *initialize, {"recv": {"method": "model/list", "params": {"limit": 100}}, "capture_id": "catalog"},
        {"send": {"result": {
            "data": [{"model": model, "supportedReasoningEfforts": [
                {"reasoningEffort": effort} for effort in efforts
            ]}], "nextCursor": None,
        }}, "reply_to": "catalog"},
    ], connection=connection)


@pytest.mark.parametrize("operation", ("dispatch", "followup"))
@pytest.mark.parametrize("menu_observed", (False, True))
def test_codex_native_guard_includes_bound_menu_or_missing_reason(lab, operation, menu_observed):
    requested = "max" if menu_observed else "ultra"
    menu = ["low", "medium", "high", "xhigh", "max"]
    mcp = connect(lab, codex=True)
    path = lab.directory / "no-rollout.jsonl"
    before = ("gpt-6.2-sol", requested)
    connection = 1
    if operation == "followup":
        lab.peers.plan("codex", [
            *opening(lab), *read_steps(lab, *before, path, "before-first"), *turn_steps(),
            *final_turn(lab),
        ])
        original, _ = begin_codex(mcp, lab, model=before[0], reasoning_effort=requested)
        task = settled(mcp, original["task_id"], stop="completed")["task_id"]
        assert mcp.close() == 0
        mcp = connect(lab, codex=True)
        connection += 1
    if menu_observed:
        _codex_menu(lab, connection, menu)
        catalog = mcp.call("info", section="agents", provider="codex")["catalogs"]["codex"]
        assert catalog["status"] == "observed"
        connection += 1
    startup = opening(lab) if operation == "dispatch" else [*initialize_steps(), *resume_steps(lab.workspace)]
    lab.peers.plan("codex", [
        *startup, *read_steps(lab, *before, path, "original-settings"),
        {"recv": {"method": "thread/settings/update",
                  "params": {"threadId": THREAD_ID, "model": "gpt-6-luna", "effort": requested}}, "capture_id": "change"},
        {"send": {"result": {}}, "reply_to": "change"},
        *read_steps(lab, "gpt-6-luna", "low", path, "not-confirmed"),
        settings_updated(lab.workspace, model="gpt-6-luna", effort="low", serviceTier="default"),
    ], connection=connection)
    if operation == "dispatch":
        receipt, _ = begin_codex(mcp, lab, model="gpt-6-luna", reasoning_effort=requested)
        task = receipt["task_id"]
    else:
        receipt = accepted(mcp.call("followup", task_id=task, request_key="model-only",
                                    instruction="continue", model="gpt-6-luna"), "codex")
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda row: row.get("operation_id") == receipt["operation_id"] and row.get("state") == "failed")
    assert head["write_status"] == "not_written"
    refusal = head["diagnostic"]
    assert refusal["code"] == "native_settings_mismatch"
    if menu_observed:
        assert refusal["available_efforts"] == menu
    else:
        assert refusal["available_efforts_reason"] == "native_effort_menu_not_observed_for_model"
    assert not lab.peers.received("codex", connection=connection, method="turn/start")


def test_codex_catalog_rejects_inherited_ultra_on_luna_before_starting_followup(lab):
    path = lab.directory / "no-rollout.jsonl"
    first = ("gpt-6.2-sol", "ultra")
    lab.peers.plan("codex", [
        *opening(lab), *read_steps(lab, *first, path, "initial-settings"), *turn_steps(),
        *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab, model=first[0], reasoning_effort=first[1])
    task = settled(mcp, receipt["task_id"], stop="completed")["task_id"]
    assert mcp.close() == 0
    mcp = connect(lab, codex=True)
    available = ["low", "medium", "high", "xhigh", "max"]
    _codex_menu(lab, 2, available)
    assert mcp.call("info", section="agents", provider="codex")["catalogs"]["codex"]["status"] == "observed"
    refusal = mcp.call("followup", task_id=task, request_key="no-ultra", model="gpt-6-luna", instruction="continue")
    assert refusal["code"] == "model_combination_unavailable" and refusal["this_call_may_have_sent"] is False
    assert refusal["available_efforts"] == available
    assert not lab.peers.events("codex", connection=3)


def test_native_prompt_guard_publishes_effort_reason_in_the_first_not_written_result(lab):
    fault = _child_patch(lab, """
from contextlib import contextmanager
from chancery.tasks.modeb_controller import ModeBController

original = ModeBController.codex_guard
@contextmanager
def guard(self, binding):
    with original(self, binding):
        if binding is not None and self.native is not None:
            self.native.config["reasoningEffort"] = "offline-changed-before-write"
        yield
ModeBController.codex_guard = guard
""")
    lab.peers.plan("codex", opening(lab))
    mcp = connect(lab, codex=True, env=fault)
    receipt, _ = begin_codex(mcp, lab)
    head = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                      lambda row: row.get("state") == "failed")
    assert head["write_status"] == "not_written"
    assert head["diagnostic"]["code"] == "native_settings_mismatch"
    assert head["diagnostic"]["available_efforts_reason"] == "native_effort_menu_not_observed_for_model"
    assert not lab.peers.received("codex", method="turn/start")


def _route_inventory(lab):
    open_state(lab.root).close()


def _delegate(reply, provider):
    [row] = [row for row in reply["rows"] if row["provider"] == provider]
    return row


@pytest.mark.parametrize("evidence", ("observed", "timeout", "expired", "expired-empty"))
def test_candidates_use_only_the_catalog_already_observed_in_this_connection(lab, evidence):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary, timed_out=evidence == "timeout", unsupported=evidence == "expired-empty")
    env = None
    if evidence.startswith("expired"):
        env = _child_patch(lab, """
from dataclasses import replace
from chancery.agents import codex_catalog

original = codex_catalog.read_codex_catalog
def read_expired(*args, **kwargs):
    return replace(original(*args, **kwargs), observed_at="2000-01-01T00:00:00Z")
codex_catalog.read_codex_catalog = read_expired
""")
    _route_inventory(lab)
    publish_fixture_policy(lab.root, b"""
schema=1
[delegation]
allow = ["dsh", {provider="codex", model="fixture-terra", effort="high"}]
deny = ["kimi"]
""")
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code", env=env)
    log = Path(lab.env["CODEX_HOME"]) / "catalog-wire.jsonl"
    table = mcp.call("list_delegates", requested_name="Codex")
    row = _delegate(table, "codex")
    assert row["basis"] == table["requested"]["status"] == "needs_verification"
    assert row["missing_fields"] == ["model", "reasoning_effort"]
    assert row["read"] == {"tool": "info", "arguments": {"section": "agents", "provider": "codex"}}
    refused = mcp.dispatch("kimi")
    assert refused["code"] == "delegation_denied" and refused["reason"] == "denied_by_policy"
    assert refused["candidate_scope"] == "default_dispatch" and refused["inventory_present"] is True
    assert [item["family"] for item in refused["candidates"]] == ["dsh"]
    assert refused["candidate_checks"] == [row]
    assert not log.exists()

    directed = mcp.call(row["read"]["tool"], **row["read"]["arguments"])
    assert directed["scope"] == "single_provider" and directed["provider"] == "codex"
    assert "delegates" not in directed and set(directed["catalogs"]) == {"codex"}
    native = directed["catalogs"]["codex"]
    before = log.read_bytes()
    updated_table = mcp.call("list_delegates", requested_name="OpenAI Codex")
    updated = _delegate(updated_table, "codex")
    if evidence != "observed":
        if evidence == "timeout":
            assert native["reason"] == "native_catalog_timeout"
            assert "native_catalog_timeout" in updated["limitations"]
        else:
            assert native["status"] == "stale"
            assert "native_observation_expired" in updated["limitations"]
            observed = {"observed_at": "2000-01-01T00:00:00Z", "stale": True, "source": "model/list"}
            assert observed.items() <= updated["catalog_evidence"].items()
            assert updated["catalog_evidence"] == updated_table["requested"]["catalog_evidence"]
            assert mcp.call("info")["route_facts"]["codex"]["catalog_evidence"] == native["observation"]
            if evidence == "expired-empty":
                assert native["reason"] == "native_model_list_method_not_found"
                assert "combinations" not in native and native["observation"]["status"] == "unsupported"
                assert native["reason"] == updated["catalog_evidence"]["reason"]
                assert native["reason"] not in updated["limitations"]
                assert mcp.dispatch("kimi")["candidate_checks"] == [updated]
        assert updated_table["requested"]["status"] == updated["basis"] == "needs_verification"
        assert "combination" not in updated
    else:
        [matching] = [item for item in native["combinations"] if item["selectable"]]
        assert updated_table["requested"]["status"] == "available" and updated["basis"] == "explicit_dispatch"
        assert updated["combination"] == ({
            key: matching[key] for key in ("dispatch", "selectable", "availability")
        } | {"evidence": {key: native[key] for key in ("observed_at", "source")}})
        assert updated["combination"]["availability"] == "unverified"
        assert "no_success_on_this_route" not in updated["limitations"]
        assert "success_scope_unknown" not in updated["limitations"]
        assert mcp.dispatch("kimi")["candidate_checks"] == [updated]
    general = mcp.call("info", section="agents")
    assert _delegate(general["delegates"], "codex") == updated
    assert log.read_bytes() == before
    assert not mcp.call("tasks")["tasks"]
    assert not lab.peers.events("kimi") and not lab.peers.events("dsh")


def test_missing_inventory_keeps_directed_diagnostics(lab):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary)
    with closing(open_state(lab.root)):
        pass
    publish_fixture_policy(lab.root, b"""
schema=1
[delegation]
allow = ["kimi", "dsh", {provider="codex", model="fixture-terra", effort="high"}]
""")
    env = _child_patch(lab, """
from contextlib import nullcontext
from chancery.agents import probe
probe.service_probe_storage = lambda *args: nullcontext()
""")
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code", env=env)
    table = mcp.call("list_delegates", requested_name="Kimi Code")
    assert table["inventory_present"] is False and table["requested"]["status"] == "needs_verification"
    assert "inventory_not_available" in _delegate(table, "kimi")["limitations"]
    assert "没有库存清单" in mcp.greeting["instructions"]
    current = mcp.call("info")
    assert current["inventory_present"] is False and current["candidates"] == []
    assert any("codex" in diagnostic for diagnostic in current["agent_diagnostics"])
    directed = mcp.call("info", section="agents", provider="codex")
    assert directed["inventory_present"] is False and directed["entries"] == []
    assert directed["route_facts"]["codex"]["missing_fields"] == ["model", "reasoning_effort"]
    assert any("codex" in diagnostic for diagnostic in directed["diagnostics"])


@pytest.mark.parametrize("program_missing", [False, True], ids=["tier-only", "program-and-tier"])
def test_tier_only_repair_preserves_explicit_model_and_effort(lab, program_missing):
    binary = lab.directory / "catalog-codex"
    if not program_missing:
        _catalog_program(binary)
    _route_inventory(lab)
    policy = b"""
schema=1
[defaults.codex]
model="fixture-terra"
effort="high"
[delegation]
allow = [
    {provider="codex", model="fixture-terra", effort="high", service_tier="standard"},
    {provider="codex", model="fixture-terra", effort="high", service_tier="fast"},
]
"""
    publish_fixture_policy(lab.root, policy)
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code")
    read = mcp.call("info")
    selected = {"model": "fixture-terra", "reasoning_effort": "high"}
    facts = read["route_facts"]["codex"]
    assert facts["selected"] == selected and facts["missing_fields"] == ["service_tier"]
    assert facts.get("program_reason") == ("program_missing" if program_missing else None)
    assert read["candidate_scope"] == "default_dispatch"
    instructions = mcp.greeting["instructions"]
    assert "没有可确认的档位" in instructions and "保留已选模型和强度" in instructions
    assert len(instructions) <= 1200 and "显式选获准组合" not in instructions.split("\n\n")[1]

    refusal = mcp.dispatch("codex", **selected)
    blocker = ("provider_unavailable", "program_missing") if program_missing else (
        "delegation_unresolved", "model_configuration_unknown",
    )
    assert (refusal["code"], refusal["reason"]) == blocker, refusal
    repair = refusal["route_facts"] if program_missing else refusal
    assert repair["selected"] == selected and repair["missing_fields"] == ["service_tier"]
    assert repair["repair"] == facts["repair"]
    assert {entry["arguments"]["section"] for entry in repair["repair"].values()} == {"agents", "policy"}
    assert "显式选获准组合" not in refusal["message"]
    assert refusal["this_call_may_have_sent"] is False
    assert not mcp.call("tasks")["tasks"]

    table = mcp.call("list_delegates", requested_name="Codex")
    directed = mcp.call("info", section="agents", provider="codex")
    if program_missing:
        [excluded] = [item for item in table["excluded"] if item["provider"] == "codex"]
        assert excluded["reason"] == repair["program_reason"] == "program_missing"
        assert excluded["missing_fields"] == ["service_tier"]
        assert "没有可确认的档位" in instructions
        assert directed["catalogs"]["codex"]["reason"] == "program_missing"
    else:
        candidate = _delegate(table, "codex")
        assert candidate["basis"] == "needs_verification" and candidate["missing_fields"] == ["service_tier"]
        menu = directed["catalogs"]["codex"]["combinations"]
        [blocked] = [item for item in menu if item["model"] == selected["model"]]
        assert blocked["reason"] == "model_configuration_unknown" and blocked["selectable"] is False
        assert blocked["selected"] == selected and blocked["missing_fields"] == ["service_tier"]
        assert "service_tier" not in blocked["dispatch"] and blocked["repair"] == refusal["repair"]
        single_tier = policy.replace(
            b'    {provider="codex", model="fixture-terra", effort="high", service_tier="fast"},\n', b"",
        )
        publish_fixture_policy(lab.root, single_tier)
        assert _delegate(mcp.call("list_delegates"), "codex")["basis"] == "default_dispatch"
        next_menu = mcp.call("info", section="agents", provider="codex")["catalogs"]["codex"]["combinations"]
        [allowed] = [item for item in next_menu if item["model"] == selected["model"]]
        assert allowed["selectable"] and allowed["service_tier"] == "standard"
        assert "service_tier" not in allowed["dispatch"]
    assert not lab.peers.events("codex")

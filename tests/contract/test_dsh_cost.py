"""Local cost windows must agree between CLI, MCP, and the delegated rows."""

from datetime import UTC, datetime
from decimal import Decimal
import json
from pathlib import Path

from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from chancery.state.modeb_store import UsageUnit
from peers.control import startup_steps
from tests.contract.mcp_cases import chunk, eventually, native_result, prompt, refused


def _seed(lab):
    stamp = int(datetime(2026, 11, 13, 2, tzinfo=UTC).timestamp()) * 1_000_000
    basis = {"provider": "dsh", "billing_dimensions": {"billing_method": "api_equivalent", "route": "standard"}}
    with open_state(lab.root) as state, state.write() as tx:
        for key, model in (("known", "deepseek-v4-flash"), ("gap", "unknown")):
            tx.apply_usage(UsageUnit("fixture", key, "unit", "dsh-v4", "settled", 1,
                                     {"total": 1000000, "cache_read": 0, "output": 0}, basis,
                                     native_us=stamp, model=model))
        tx.apply_usage(UsageUnit("fixture", "selected", "scope", "dsh-v4", "settled", 1, basis={
            "provider": "dsh", "project": "fixture", "selected": ["unit:known", "unit:gap"],
        }))
    return _clock(lab)


def _clock(lab):
    clock = lab.directory / "clock"
    clock.mkdir()
    (clock / "sitecustomize.py").write_text(
        "from datetime import UTC, datetime\n"
        "from chancery.agents import quota_service\n"
        "from chancery import control\n"
        "from chancery.policy import cli\n"
        "class Frozen(datetime):\n"
        "    @classmethod\n"
        "    def now(cls, tz=None):\n"
        "        return cls(2026, 11, 13, 3, tzinfo=UTC).astimezone(tz)\n"
        "quota_service.datetime = control.datetime = cli.datetime = Frozen\n"
    )
    return {"PYTHONPATH": str(clock)}


def _json(lab, *args, **kwargs):
    done = lab.cli(*args, "--state-dir", lab.root, **kwargs)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def test_cost_preview_patch_refresh_and_exhausted_stays_advisory(default_lab):
    lab = default_lab
    env = _seed(lab)
    command = ("policy", "budget", "dsh", "--state-dir", lab.root)
    before = (lab.root / "policy.toml").read_bytes()
    options = ("--max-cost-usd-24h", "0.25", "--max-cost-usd-7d", "2", "--timezone", "UTC")
    preview = lab.cli(*command, *options)
    assert preview.returncode == 0 and 'max_cost_usd_24h = "0.25"' in preview.stdout
    assert preview.stdout.count("remaining <= USD") == preview.stdout.count("unpriced/unsettled") == 2
    assert (lab.root / "policy.toml").read_bytes() == before
    published = lab.cli(*command, *options, "--apply")
    assert published.returncode == 0, published.stderr
    patch = lab.cli(*command, "--max-cost-usd-month", "6", "--max-runs-5h", "3", "--apply")
    assert patch.returncode == 0, patch.stderr
    assert set(json.loads(patch.stdout)["cost_budget"]["windows"]) == {"24h", "7d", "month"}
    assert set(_json(lab, "policy", "show")["cost_budget"]["windows"]) == {"24h", "7d", "month"}
    assert json.loads(patch.stdout)["delegation"]["budget"]["dsh"] == {
        "max_cost_usd_24h": "0.25", "max_cost_usd_7d": "2", "max_cost_usd_month": "6",
        "timezone": "UTC", "max_runs_5h": 3,
    }
    cli = _json(lab, "quota", "--provider", "dsh", "--json", env=env)["quotas"]["dsh"]
    assert cli["groups"][0]["state"] == "exhausted" and not cli["groups"][0]["complete"]
    costs = cli["cost_budget"]
    assert _json(lab, "control", "--json", env=env)["recent_usage"]["dsh"]["cost_budget"] == costs
    assert _json(lab, "policy", "show", env=env)["cost_budget"] == costs
    for slot, upper in (("24h", "0"), ("7d", "1.70"), ("month", "5.70")):
        row = costs["windows"][slot]
        assert Decimal(row["accounted_usd"]) == Decimal("0.3") and row["unpriced_or_unsettled"] == 1
        assert Decimal(row["remaining_upper_bound_usd"]) == Decimal(upper)
    text = lab.cli("quota", "--provider", "dsh", "--state-dir", lab.root, env=env)
    assert text.returncode == 0 and text.stdout.count("1 unpriced/unsettled") == 3
    assert text.stdout.count("remaining <= USD") == 3

    session = "offline-dsh"
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session),
        prompt(session, "first"), chunk("dsh", session, "one"), native_result("first", stopReason="end_turn"),
    ])
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session, resume=True),
        prompt(session, "next"), chunk("dsh", session, "two", message="second"),
        native_result("next", stopReason="end_turn"), {"gate": "hold"},
    ], connection=2)
    mcp = lab.serve(env=env, client_name="claude-code")
    assert mcp.call("info", section="quota", provider="dsh")["quotas"]["dsh"]["cost_budget"] == costs
    assert mcp.call("info", section="policy", provider="dsh")["recent_usage"]["dsh"]["cost_budget"] == costs
    row = next(r for r in mcp.call("list_delegates")["rows"] if r["provider"] == "dsh")
    assert row["quota"]["cost_budget"] == costs
    # 24h / 7d / month are uniformly hard-enforced: with $0.30 spent against $0.25 24h cap, dispatch is refused.
    blocked = mcp.dispatch("dsh", key="blocked-24h")
    refused(blocked, "budget_exhausted")
    # Raising the 24h limit above accounted spend + conservative P90 admits both dispatch and followup cleanly.
    assert lab.cli(*command, "--max-cost-usd-24h", "2.00", "--apply").returncode == 0
    original = mcp.dispatch("dsh")
    assert original.get("acceptance") == "accepted", original
    task = original["task_id"]
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    followup = mcp.call("followup", task_id=task, instruction="continue", request_key="next")
    assert followup.get("acceptance") == "accepted", followup
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    assert mcp.close() == 0
    assert lab.cli(*command, "--clear", "--apply").returncode == 0
    assert "cost_budget" not in _json(lab, "quota", "--provider", "dsh", "--json")["quotas"]["dsh"]


def test_empty_budget_and_invalid_cli(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    command = ("policy", "budget", "dsh", "--state-dir", lab.root)
    for value in ("0", "NaN", "0.01e6", "-2"):
        bad = lab.cli(*command, "--max-cost-usd-month", value, "--apply")
        assert bad.returncode != 0 and "Traceback" not in bad.stderr
    assert lab.cli(*command, "--max-cost-usd-month", "0.01", "--apply").returncode == 0
    local = _json(lab, "quota", "--provider", "dsh", "--json")["quotas"]["dsh"]["cost_budget"]
    window = local["windows"]["month"]
    assert window["accounted_usd"] == "0" and window["unpriced_or_unsettled"] == 0
    assert window["remaining_upper_bound_usd"] == "0.01"


def test_real_collector_prices_the_original_dsh_fixture_once_per_window(default_lab):
    lab = default_lab
    env = _clock(lab)
    with open_state(lab.root) as state:
        publish_policy(state, b'schema=1\n[delegation.budget.dsh]\nmax_cost_usd_24h=1.00\n',
                       expected_revision=read_file(lab.root).revision, source="policy_edit")
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "usage" / "dsh-new.session.v4.jsonl"
    raw = fixture.read_bytes().replace(b"<WORKSPACE>", str(lab.workspace).encode())
    session = json.loads(raw.splitlines()[0])["id"]
    project = "-" + str(lab.workspace).replace("/", "-") + "--"
    wire = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / "session.v4.jsonl"
    wire.parent.mkdir(parents=True, mode=0o700)
    wire.write_bytes(raw)
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session),
        prompt(session, "round"), chunk("dsh", session, "done"), native_result("round", stopReason="end_turn"),
        {"gate": "open"},
    ])
    service = lab.serve(env=env)
    task = service.dispatch("dsh", instruction="Fixture usage round one.")["task_id"]
    assert service.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    costs = eventually(
        lambda: service.call("info", section="quota", provider="dsh")["quotas"]["dsh"]["cost_budget"],
        lambda r: r["windows"]["24h"]["priced_records"] == 1,
    )
    report = _json(lab, "usage", "report", "--task-id", task)
    record, = report["records"]
    assert record["state"] == "settled" and record["total_tokens"] == 5621
    amount = costs["windows"]["24h"]
    assert amount["accounted_usd"] == record["pricing"]["cost_usd"]
    assert Decimal(amount["accounted_usd"]) == Decimal("0.000151488")
    assert amount["unpriced_or_unsettled"] == 0
    assert Decimal(amount["remaining_upper_bound_usd"]) == Decimal("0.999848512")
    assert _json(lab, "control", "--json", env=env)["recent_usage"]["dsh"]["cost_budget"] == costs
    assert service.close() == 0


def test_patching_numeric_toml_preserves_every_decimal_and_existing_notes(default_lab):
    lab = default_lab
    with open_state(lab.root) as state:
        publish_policy(state, b'schema=1\n[delegation.budget.dsh]\nmax_cost_usd_7d=123456789.000000000001\n'
                       b'note="keep"\n', expected_revision=read_file(lab.root).revision, source="policy_edit")
    result = _json(lab, "policy", "budget", "dsh", "--max-cost-usd-month", "5.0", "--apply")
    assert result["cost_budget"]["windows"]["7d"]["limit_usd"] == "123456789.000000000001"
    assert result["delegation"]["budget"]["dsh"]["note"] == "keep"
    assert b"max_cost_usd_7d=123456789.000000000001" in (lab.root / "policy.toml").read_bytes()

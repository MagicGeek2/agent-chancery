"""Fixed-point local DSH pricing, including incomplete and migrated evidence."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
import json

import pytest

from chancery.policy.config import Budget, InvalidPolicy, parse_policy
from chancery.policy.presentation import budget_fields
from chancery.state.generation import open_state
from chancery.state.modeb_store import UsageUnit
from chancery.usage.budget import cost_budget
from test_modeb_cli_inspectors import _bind, _reserve


NOW = datetime(2026, 11, 13, 2, tzinfo=UTC)
COST = Budget(max_cost_usd_24h=Decimal("0.0000003"), max_cost_usd_7d=Decimal("2"),
              max_cost_usd_month=Decimal("4"), timezone="Asia/Shanghai")
PARTS = {"total_tokens": 1, "cache_read_input_tokens": 0, "output_tokens": 0}
BASIS = {"billing_dimensions": {"billing_method": "api_equivalent", "route": "standard"}, "provider": "dsh"}


def _us(at):
    return (at - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


def _unit(ref, key, at=NOW, *, model="deepseek-v4-flash", state="settled", counts=PARTS):
    return UsageUnit("fixture", key, "unit", "dsh-v4", state, 1, counts, BASIS, ref=ref, model=model,
                     native_us=_us(at) if at else None)


def _windows(state, budget=COST, now=NOW):
    with state.read() as db:
        return cost_budget(db, budget, now)["windows"]


@pytest.mark.parametrize(("provider", "body"), [
    ("kimi", "max_cost_usd_7d=0"), ("codex", 'max_cost_usd_24h="-0.10"'),
    ("dsh", "max_cost_usd_7d=0"), ("dsh", 'max_cost_usd_7d="-1.0"'), ("dsh", "max_cost_usd_24h=true"),
    ("dsh", "max_cost_usd_month=nan"), ("dsh", "max_cost_usd_month=inf"), ("dsh", "max_cost_usd_month=1e100000"),
    ("dsh", 'max_cost_usd_month=1\ntimezone="invalid/region"'), ("dsh", 'timezone="UTC"'),
    ("dsh", 'max_cost_usd_24h=1\ntimezone="../../bad"'), ("dsh", 'max_cost_usd_24h="0.0000000000001"'),
])
def test_reject_invalid_money_and_zone(provider, body):
    with pytest.raises(InvalidPolicy, match="delegation.budget"):
        parse_policy(f"schema=1\n[delegation.budget.{provider}]\n{body}".encode())


def test_toml_numbers_never_pass_through_float():
    money = parse_policy(b'schema=1\n[delegation.budget.dsh]\nmax_cost_usd_month=123456789.000000000001').budget["dsh"]
    assert money.max_cost_usd_month == Decimal("123456789.000000000001")
    assert budget_fields(money) == {"max_cost_usd_month": "123456789.000000000001", "timezone": "Asia/Shanghai"}


def test_rolling_month_peak_and_inclusive_edges(tmp_path):
    with open_state(tmp_path / "state") as state:
        task = _reserve(state, "cost", tmp_path, provider="dsh", stamp=_us(NOW))
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            for key, at in enumerate((
                NOW, NOW - timedelta(days=1), NOW - timedelta(days=1, microseconds=1),
                NOW - timedelta(days=7), NOW - timedelta(days=7, microseconds=1),
                datetime(2026, 10, 31, 16, tzinfo=UTC), datetime(2026, 10, 31, 15, 59, 59, 999999, tzinfo=UTC),
                NOW + timedelta(microseconds=1),
            )):
                tx.apply_usage(_unit(ref, str(key), at))
        with localcontext() as ctx:
            ctx.prec = 3
            windows = _windows(state)
        assert [window["priced_records"] for window in windows.values()] == [2, 4, 6]
        assert all(w["unpriced_or_unsettled"] == 0 for w in windows.values())
        assert Decimal(windows["24h"]["accounted_usd"]) == Decimal("0.0000006")
        assert windows["24h"]["remaining_upper_bound_usd"] == "0" and windows["24h"]["state"] == "exhausted"
        assert Decimal(windows["month"]["accounted_usd"]) == Decimal("0.00000165")
        assert Decimal(windows["month"]["remaining_upper_bound_usd"]) == Decimal("3.99999835")
        utc = Budget(max_cost_usd_month=Decimal("4"), timezone="UTC")
        assert _windows(state, utc)["month"]["priced_records"] == 5


def test_unknowns_are_not_costed_as_zero_or_credited_to_known_spend(tmp_path):
    with open_state(tmp_path / "state") as state:
        task = _reserve(state, "cost", tmp_path, provider="dsh", stamp=_us(NOW))
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            tx.apply_usage(_unit(ref, "priced", model="deepseek-flash"))
            tx.apply_usage(_unit(ref, "missing-model", model="new-model"))
            tx.apply_usage(_unit(ref, "missing-time", None))
            tx.apply_usage(_unit(ref, "bad", counts={"total": 1, "output": 2, "cache_read": 0}))
            tx.apply_usage(_unit(ref, "partial", state="partial"))
            tx.apply_usage(_unit(ref, "observed", state="observed"))
            tx.apply_usage(_unit(ref, "not-applicable", state="not_applicable", counts={}))
            tx.apply_usage(UsageUnit("fixture", "pending", "scan", "provider", "pending", 0, ref=ref))
        value = _windows(state)["7d"]
        assert value["unpriced_or_unsettled"] == 6 and value["priced_records"] == 1
        assert Decimal(value["accounted_usd"]) == Decimal("0.0000003")
        assert value["state"] == "unknown" and Decimal(value["remaining_upper_bound_usd"]) == Decimal("1.9999997")
        assert json.loads(json.dumps(value)) == value


def test_selected_import_counted_once_and_unknown_calendar_is_a_gap(tmp_path):
    with open_state(tmp_path / "state") as state:
        with state.write() as tx:
            tx.apply_usage(_unit(None, "selected"))
            tx.apply_usage(_unit(None, "baseline"))
            tx.apply_usage(_unit(None, "future", NOW.replace(year=2027)))
            for key in ("first", "second"):
                tx.apply_usage(UsageUnit("fixture", key, "scope", "dsh-v4", "settled", 1, basis={
                    "provider": "dsh", "project": key, "baseline": ["unit:baseline"],
                    "selected": ["unit:selected", "unit:future"],
                }))
        assert _windows(state)["24h"]["priced_records"] == 1
        future = _windows(state, now=NOW.replace(year=2027))["24h"]
        assert future["unpriced_or_unsettled"] == 1 and future["priced_records"] == 0
        assert future["state"] == "unknown"


def test_missing_time_is_a_gap_only_in_overlapping_import_windows(tmp_path):
    with open_state(tmp_path / "state") as state:
        with state.write() as tx:
            tx.apply_usage(_unit(None, "undated", None))
            for key, days in (("recent", 3), ("earlier", 9)):
                point = (NOW - timedelta(days=days)).isoformat()
                tx.apply_usage(UsageUnit("fixture", key, "scope", "dsh-v4", "settled", 1, basis={
                    "provider": "dsh", "scope": {"since": point, "until": point}, "selected": ["unit:undated"],
                }))
            tx.apply_usage(UsageUnit("fixture", "empty", "scope", "dsh-v4", "settled", 1,
                                     basis={"provider": "dsh", "selected": []}))
            tx.apply_usage(UsageUnit("fixture", "partial", "scope", "dsh-v4", "partial", 1, basis={
                "provider": "dsh", "selected": [], "scope": {"until": (NOW - timedelta(days=8)).isoformat()},
            }))
        windows = _windows(state)
        assert [r["unpriced_or_unsettled"] for r in windows.values()] == [0, 1, 2]
        assert [r["state"] for r in windows.values()] == ["ok", "unknown", "unknown"]


def test_cost_conflicting_aliases_and_ledger_revisions_never_double_count(tmp_path):
    with open_state(tmp_path / "state") as state:
        with state.write() as tx:
            tx.apply_usage(_unit(None, "conflicting", counts={**PARTS, "total": 2}))
            tx.apply_usage(_unit(None, "known"))
            tx.apply_usage(UsageUnit("fixture", "import", "scope", "dsh-v4", "settled", 1, basis={
                "provider": "dsh", "selected": ["unit:known", "unit:conflicting"],
            }))
        window = _windows(state)["7d"]
        assert window["priced_records"] == 1 and window["unpriced_or_unsettled"] == 1
        with state.write() as tx:
            changed = tx.apply_usage(_unit(None, "known", counts={**PARTS, "total_tokens": 2}))
            assert changed.state == "conflict"
        window = _windows(state)["7d"]
        assert window["priced_records"] == 0 and window["unpriced_or_unsettled"] == 2
        assert window["remaining_upper_bound_usd"] == "2" and window["state"] == "unknown"


@pytest.mark.parametrize(("limit", "expected"), [
    ("0.000005999999", "low_remaining"), ("0.000006", "low_remaining"), ("0.000006000001", "ok"),
])
def test_money_low_threshold_is_exact_to_the_last_configurable_digit(tmp_path, limit, expected):
    with open_state(tmp_path / "state") as state:
        with state.write() as tx:
            tx.apply_usage(_unit(None, "exact", counts={**PARTS, "total_tokens": 17}))
            tx.apply_usage(UsageUnit("fixture", "import", "scope", "dsh-v4", "settled", 1, basis={
                "provider": "dsh", "selected": ["unit:exact"],
            }))
        window = _windows(state, Budget(max_cost_usd_24h=Decimal(limit)))["24h"]
        assert Decimal(window["accounted_usd"]) == Decimal("0.0000051") and window["state"] == expected


def test_mode_b_settlement_agrees_across_budget_quota_and_control(lab):
    from test_a_usage_bridge import _settled_dsh
    from tests.contract.test_dsh_cost import _clock

    service, receipt, _ = _settled_dsh(lab)
    assert service.close() == 0
    clock = _clock(lab)

    def result(*args, env=None):
        done = lab.cli(*args, "--state-dir", lab.root, env=env)
        assert done.returncode == 0, (done.stdout, done.stderr)
        return json.loads(done.stdout)

    row, = result("usage", "report", "--task-id", receipt["task_id"])["records"]
    original = result("policy", "budget", "dsh", "--max-cost-usd-24h", "2.5", "--apply", env=clock)
    previous = original["cost_budget"]
    window = previous["windows"]["24h"]
    assert window["priced_records"] == 1 and window["unpriced_or_unsettled"] == 0
    assert window["accounted_usd"] == row["pricing"]["cost_usd"]
    assert result("quota", "--provider", "dsh", "--json", env=clock)["quotas"]["dsh"]["cost_budget"] == previous
    control = result("control", "--json", env=clock)
    assert control["recent_usage"]["dsh"]["cost_budget"] == previous


@pytest.mark.parametrize(("start", "switch", "end", "amount"), [
    ("2026-03-01T05:00:00Z", "2026-03-08T07:00:00Z", "2026-04-01T04:00:00Z", "0.00000075"),
    ("2026-11-01T04:00:00Z", "2026-11-01T06:00:00Z", "2026-12-01T05:00:00Z", "0.00000060"),
])
def test_new_york_month_keeps_both_sides_of_dst_and_resets_at_local_midnight(tmp_path, start, switch, end, amount):
    start, switch, end = map(datetime.fromisoformat, (start, switch, end))
    tick, half_hour = timedelta(microseconds=1), timedelta(minutes=30)
    budget = Budget(max_cost_usd_month=Decimal("1"), timezone="America/New_York")
    with open_state(tmp_path / "state") as state:
        task = _reserve(state, "dst", tmp_path, provider="dsh", stamp=_us(start - tick))
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            # In November these distinct instants are both 01:30 on the local clock.
            for key, at in enumerate((start - tick, start, switch - half_hour, switch + half_hour, end - tick, end)):
                tx.apply_usage(_unit(ref, str(key), at))
        month = _windows(state, budget, end - tick)["month"]
        assert datetime.fromisoformat(month["since"]) == start
        assert month["priced_records"] == 4 and month["unpriced_or_unsettled"] == 0
        assert Decimal(month["accounted_usd"]) == Decimal(amount)
        assert Decimal(month["remaining_upper_bound_usd"]) == 1 - Decimal(amount)
        following = _windows(state, budget, end)["month"]
        assert datetime.fromisoformat(following["since"]) == end
        assert following["priced_records"] == 1 and following["unpriced_or_unsettled"] == 0
        assert Decimal(following["accounted_usd"]) == Decimal("0.00000015")

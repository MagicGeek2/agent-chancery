"""Provider-scoped costs must never use another provider's price table."""

from datetime import UTC, datetime
from decimal import Decimal
import json

import pytest

from chancery.cli import main
from chancery.common import utc_microseconds
from chancery.policy.config import parse_policy
from chancery.state.generation import open_state
from chancery.state.modeb_store import UsageUnit
from chancery.usage.budget import policy_usage
from test_modeb_cli_inspectors import _bind, _reserve


@pytest.mark.parametrize("provider", ["kimi", "codex", "agy"])
def test_preview_apply_and_ledger(tmp_path, capsys, provider):
    root = tmp_path / "state"
    now = datetime.now(UTC)
    with open_state(root) as state:
        task = _reserve(state, "cost", tmp_path, provider=provider)
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            tx.apply_usage(UsageUnit("fixture", "cost", "unit", "provider", "settled", 1,
                                     {"total_tokens": 1}, {"provider": provider}, ref=ref,
                                     model="deepseek-v4-flash", native_us=utc_microseconds(now)))
    args = ["policy", "budget", provider, "--max-cost-usd-24h", "0.01", "--max-cost-usd-7d", "1",
            "--max-cost-usd-month", "2", "--timezone", "UTC", "--json", "--state-dir", str(root)]
    assert main(args) == 0
    preview = json.loads(capsys.readouterr().out)
    assert not preview["applied"]
    assert main([*args, "--apply", "--expected-revision", preview["base_revision"]]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["revision"] == preview["proposed"]["revision"]
    assert report["cost_budget"]["timezone"] == "UTC"
    for window in report["cost_budget"]["windows"].values():
        assert window["state"] == "unknown" and window["unpriced_or_unsettled"] == 1
    policy = parse_policy((root / "policy.toml").read_bytes() + b'\n[delegation.budget.dsh]\nmax_cost_usd_month=3')
    assert policy.budget[provider].max_cost_usd_24h == Decimal("0.01")
    with open_state(root) as state, state.read() as db:
        usage = policy_usage(db, policy, now)
        assert usage["dsh"]["cost_budget"]["windows"]["month"]["unpriced_or_unsettled"] == 0
        assert usage[provider]["cost_budget"]["windows"]["7d"]["unpriced_or_unsettled"] == 1

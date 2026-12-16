"""Swift's control-plane/1 field types, including cold-start behavior."""

import json

from tests.contract.test_policy_impact import _manifest, _publish


def test_v1_contract_on_cold_root_and_pending_queue(default_lab):
    lab = default_lab
    _publish(lab.root, b'''schema=1
[delegation.budget.kimi]
max_cost_usd_24h="0.01"
[[capabilities.tiers]]
id="review"
qualified=[{model="gpt-6-astra", effort="high"}]
''')
    config = lab.directory / "user"
    before = _manifest(lab.root)
    assert not any(str(path).endswith(("-wal", "-shm")) for path in before)
    flags = ("--state-dir", lab.root, "--config-dir", config, "--json")

    def control():
        done = lab.cli("control", *flags)
        assert done.returncode == 0 and len(done.stdout.splitlines()) == 1
        assert before == _manifest(lab.root)
        return json.loads(done.stdout)

    report = control()
    assert not config.exists()
    assert report["contract_version"] == "control-plane/1"
    assert report["health"] == {"status": "ok", "reason": None}
    assert report["sessions"] == [] and report["delegations"] == []
    assert report["halt_snapshot"] is None
    assert report.keys() >= {"state_root_id", "as_of", "route_id", "native_quota", "quota_scope", "recent_usage",
                             "task_usage", "slots", "tasks", "waiting_for_approval", "programs"}
    policy = report["policy"]
    assert policy["active_overrides"] == []
    assert policy["capabilities"]["tiers"][0]["id"] == "review"
    assert policy["capabilities"]["caveats"] == policy["capabilities"]["hard_bans"] == []
    assert policy["budgets"] == policy["delegation"]["budget"]
    assert policy["budgets"]["kimi"]["max_cost_usd_24h"] == "0.01"
    assert report["observations_pending"] == {"count": 0, "items": []}
    added = lab.cli("observations", "add", "--model-spec", "x", "--scenario", "y", "--summary", "z",
                    "--apply", *flags)
    item = json.loads(added.stdout)["item"]
    assert all(isinstance(item[k], str) for k in ("id", "date", "model_spec", "scenario", "summary"))
    assert control()["observations_pending"] == {"count": 1, "items": [item]}
    assert lab.cli("observations", "dismiss", item["id"], "--apply", *flags).returncode == 0
    assert control()["observations_pending"]["count"] == 0

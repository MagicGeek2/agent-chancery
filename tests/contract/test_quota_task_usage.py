"""The production summary is task-based, bounded and independent of subscription changes."""

from datetime import UTC, datetime
import json

from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from chancery.usage.task_summary import task_summary
from tests.contract.test_control import _control
from tests.contract.test_quota_signal_replay import NOW, _record


def test_ledger_groups_complete_tasks_without_disclosing_usage_proofs(default_lab):
    lab = default_lab
    with open_state(lab.root) as state:
        _record(state, lab.cwd, "private-first", 0, {"total": 90}, {"total_tokens": 10}, scan="settled")
        _record(state, lab.cwd, "private-more", 25, {"total_tokens": 50}, parent="private-first")
        _record(state, lab.cwd, "private-second", 40, {"total_tokens": 250, "total": 250})
        _record(state, lab.cwd, "private-third", 55, {"total": 5}, provider="codex")
        _record(state, lab.cwd, "private-dsh", 65, {"total": 999}, provider="dsh")
        _record(state, lab.cwd, "private-incomplete", 75, {"total": 100})
        _record(state, lab.cwd, "private-pending", 90, {"total": 80}, parent="private-incomplete", scan="pending")
        _record(state, lab.cwd, "bad-amount", 100, {"total": 100, "total_tokens": 90})
        _record(state, lab.cwd, "mismatch", 110, {"total": 80}, model="other")
        _record(state, lab.cwd, "failed", 120, {"total": 70}, failed=True)
        _record(state, lab.cwd, "foreign", 130, {"total": 80}, source="agy")
        _record(state, lab.cwd, "pending", 140, {"total": 70}, status="partial")
        _record(state, lab.cwd, "missing", 150)
        publish_policy(state, b'schema=1\n[delegation]\ndeny=["dsh"]\n',
                       expected_revision=read_file(lab.root).revision, source="policy_edit")
    expected = [
        {"provider": "codex", "model": "fixture-model", "effort": "high", "sample_tasks": 1,
         "mean_tokens": 5, "p90_tokens": 5, "mean_operation_seconds_per_task": 5, "shared_subscription": True},
        {"provider": "kimi", "model": "fixture-model", "effort": "high", "sample_tasks": 2,
         "mean_tokens": 200, "p90_tokens": 250, "mean_operation_seconds_per_task": 7.5, "shared_subscription": True},
    ]
    report = _control(lab)
    assert report["task_usage"] == expected
    assert _control(lab, "--route-id", "somewhere-else")["task_usage"] == []
    client = lab.serve(client_name="claude-code")
    quota = client.call("info", section="quota", refresh=False)
    assert quota["task_usage"] == expected and "dsh" not in quota["quotas"]
    assert "private-" not in json.dumps(quota)
    assert client.call("info", section="quota", provider="kimi")["task_usage"] == expected[1:]
    assert client.close() == 0


def test_live_sample_is_limited_to_the_last_256_tasks_and_nearest_rank(tmp_path):
    with open_state(tmp_path / "state") as state:
        for index in range(257):
            _record(state, tmp_path, f"sample-{index}", index * 10, {"total_tokens": index or 9999})
        now = datetime.fromtimestamp(NOW, UTC)
        with state.read() as db:
            before = db.total_changes
            row, = task_summary(db, {"kimi"}, now=now)["task_usage"]
            assert (row["sample_tasks"], row["mean_tokens"], row["p90_tokens"]) == (256, 128.5, 231)
            assert task_summary(db, {"agy"}, now=now)["task_usage"] == []
            assert db.total_changes == before


def test_excess_units_do_not_create_a_partial_task_or_bias_the_sample(tmp_path):
    with open_state(tmp_path / "state") as state:
        _record(state, tmp_path, "large", 0, {"total": 10})
        _record(state, tmp_path, "small", 10, {"total": 2})
        with state.write() as tx:
            tx._db.execute("""
                WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<4096)
                INSERT INTO usage_ledger(stream,unit_key,kind,op,source_kind,state,revision,model,native_us,parts,basis)
                SELECT stream,'another-'||x,kind,op,source_kind,state,revision,model,native_us,parts,basis
                FROM usage_ledger CROSS JOIN n WHERE id=1
            """)
        with state.read() as db:
            assert db.execute("SELECT COUNT(*) FROM usage_ledger").fetchone()[0] == 4098
            assert task_summary(db, {"kimi"}, now=datetime.fromtimestamp(NOW, UTC)) == {
                "task_usage": [], "task_usage_reason": "row_limit",
            }

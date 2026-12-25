"""Unit and CLI tests for ADR-0006 token-efficient JSON compaction."""

import json
import subprocess
import sys

from chancery.api.compact import (
    compact_control_payload,
    compact_mcp_summary,
    compact_ps_payload,
    compact_quota_payload,
    dumps_compact,
    prune_empty,
)
from chancery.state.generation import open_state


def test_prune_empty_omits_null_and_empty_while_preserving_diagnostics():
    raw = {
        "status": "ok",
        "reason": None,
        "notes": None,
        "empty_map": {},
        "empty_list": [],
        "confirmed_not_sent": [],
        "nested": {"keep": 1, "drop_none": None, "state": "unknown"},
    }
    pruned = prune_empty(raw)
    assert pruned == {
        "status": "ok",
        "reason": None,
        "confirmed_not_sent": [],
        "nested": {"keep": 1, "state": "unknown"},
    }


def test_compact_ps_and_quota_payloads_reduce_size_without_losing_facts():
    ps_raw = {
        "slots": {
            "limit": None,
            "active": 1,
            "uncertain": 0,
            "available": None,
            "over_limit": False,
            "providers": {
                "codex": {"limit": 6, "active": 1, "waiting": 0, "open": 1, "over_limit": False},
            },
        },
        "tasks": [
            {
                "task_id": "t-1",
                "provider": "codex",
                "state": "running",
                "attention": "running",
                "model": "gpt-6.3-astra",
                "reasoning_effort": "high",
                "label": None,
                "workspace": "/tmp/ws",
            }
        ],
    }
    compacted = compact_ps_payload(ps_raw)
    assert "attention" not in compacted["tasks"][0]
    assert "label" not in compacted["tasks"][0]
    assert compacted["tasks"][0]["task_id"] == "t-1"
    assert compacted["slots"]["providers"]["codex"]["limit"] == 6
    assert len(dumps_compact(compacted)) < len(json.dumps(ps_raw, indent=2)) * 0.7

    quota_raw = {
        "quotas": {
            "codex": {
                "basis": "native_live",
                "freshness": "unobserved",
                "observed_at": None,
                "hint": None,
                "groups": [],
                "last_attempt": {"at": "2026-12-14T00:00:00Z", "outcome": "failed", "reason": "timeout"},
            }
        }
    }
    q_compact = compact_quota_payload(quota_raw)
    assert q_compact["quotas"]["codex"]["freshness"] == "unobserved"
    assert q_compact["quotas"]["codex"]["last_attempt"]["reason"] == "timeout"
    assert "observed_at" not in q_compact["quotas"]["codex"]


def test_compact_control_and_mcp_summary_preserve_contract_keys():
    control = {
        "contract_version": "control-plane/1",
        "health": {"status": "ok", "reason": None},
        "policy": {"revision": "abc", "active_overrides": [], "budgets": {}},
        "observations_pending": {"count": 0, "items": []},
        "tasks": [],
        "sessions": None,
        "delegations": None,
        "halt_snapshot": None,
    }
    out = compact_control_payload(control)
    assert out["contract_version"] == "control-plane/1"
    assert out["health"] == {"status": "ok", "reason": None}
    assert out["observations_pending"] == {"count": 0, "items": []}
    assert out["tasks"] == []
    assert "sessions" not in out
    assert "halt_snapshot" not in out
    line = dumps_compact(out)
    assert "\n" not in line

    summary = compact_mcp_summary({"tasks": [], "next_cursor": None, "extra": {}})
    assert summary == {"tasks": []}


def test_cli_ps_and_quota_support_compact_json(tmp_path):
    root = tmp_path / "state"
    state = open_state(root)
    state.close()

    ps_res = subprocess.run(
        [sys.executable, "-m", "chancery.cli", "ps", "--state-dir", str(root), "--json", "--compact"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert len(ps_res.stdout.strip().splitlines()) == 1
    parsed = json.loads(ps_res.stdout)
    assert parsed["tasks"] == []
    assert "slots" in parsed

    quota_res = subprocess.run(
        [sys.executable, "-m", "chancery.cli", "quota", "--provider", "dsh", "--state-dir", str(root), "--json", "--compact"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert len(quota_res.stdout.strip().splitlines()) == 1
    parsed_q = json.loads(quota_res.stdout)
    assert "dsh" in parsed_q["quotas"]

"""Offline handoffs bind work, ownership, upstream artifacts and original request keys."""

from copy import deepcopy
from hashlib import sha256
from itertools import permutations
import json
from pathlib import Path
import subprocess
import sys

import pytest

from tools.orchestration.check import check_plan


ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "tools" / "orchestration" / "example.json"


def _manifest():
    return json.loads(EXAMPLE.read_bytes())


def _report(plan):
    result = check_plan(plan)
    assert result["valid"], result
    return {row["id"]: row for row in result["tasks"]}


def _reject(plan, code):
    result = check_plan(plan)
    assert not result["valid"] and result["error"]["code"] == code
    assert result["tasks"] == result["layers"] == []
    return result["error"]["tasks"]


def _record(plan, name, state="verified"):
    task, = [task for task in plan["tasks"] if task["id"] == name]
    row = {"id": name, "request_key": task["request_key"], "state": state,
           "fingerprint": _report(plan)[name]["fingerprint"]}
    if state == "verified":
        row.update(reviewer=task["reviewer"], artifact_sha256=sha256(name.encode()).hexdigest())
    plan["receipts"].append(row)
    return row


def test_stable_layers_and_digest_ignore_listing_order_without_editing_inputs():
    plan = _manifest()
    plan["tasks"][0]["writes"].append("examples/demo.md")
    original = deepcopy(plan)
    result = check_plan(plan)
    assert plan == original and result["layers"] == [["checks", "usage"], ["verify"]]
    assert _report(plan)["verify"] == {"id": "verify", "next": "wait_for_dependencies",
                                       "waiting_on": ["checks", "usage"], "fingerprint": None}
    for order in permutations(plan["tasks"]):
        for task in order:
            task["writes"].reverse()
            task["depends_on"].reverse()
        assert check_plan(plan | {"tasks": list(order)}) == result


@pytest.mark.parametrize(("change", "code"), [
    ({"id": "checks"}, "duplicate_task"), ({"request_key": "demo-checks"}, "reused_request_key"),
    ({"reviewer": ""}, "invalid_reviewer"), ({"owner": "bad name"}, "invalid_owner"),
    ({"work_sha256": "invalid"}, "invalid_task"), ({"depends_on": ["missing"]}, "unknown_dependency"),
    ({"depends_on": ["checks", "checks"]}, "invalid_dependencies"), ({"depends_on": ["verify"]}, "blocked_by_cycle"),
    ({"depends_on": ["usage"]}, "blocked_by_cycle"), ({"writes": ["path", "PATH"]}, "duplicate_write"),
])
def test_unbound_owners_dependencies_and_request_keys_stop_the_whole_plan(change, code):
    plan = _manifest()
    plan["tasks"][0].update(change)
    _reject(plan, code)


@pytest.mark.parametrize("path", [
    "/absolute", "a/../b", "./src", "a//test", "a/", "C:/dir", "a\\b", "*", "x[1]", "~user/x", " .git", "x\x00",
])
def test_paths_are_workspace_relative_and_lexically_unambiguous(path):
    plan = _manifest()
    plan["tasks"][0]["writes"] = [path]
    _reject(plan, "invalid_write_path")


def test_ownership_requires_causal_order_even_if_the_writers_appear_in_different_layers():
    plan = _manifest()
    a, b, c = plan["tasks"]
    a["writes"], b["writes"], c["writes"] = ["src/É"], ["src/Études"], ["SRC/E\u0301/data.py"]
    c["depends_on"] = [b["id"]]
    assert _reject(plan, "parallel_write_conflict") == ["usage", "verify"]
    b["depends_on"] = [a["id"]]
    assert check_plan(plan)["layers"] == [["usage"], ["checks"], ["verify"]]
    c["writes"] = ["src/é"]
    assert check_plan(plan)["valid"]
    b["depends_on"] = []
    _reject(plan, "parallel_write_conflict")


@pytest.mark.parametrize(("state", "action"), [
    ("send_unknown", "trace_original"), ("accepted", "observe_original"), ("completed", "verify_artifact"),
    ("failed", "review_terminal"), ("cancelled", "review_terminal"), ("not_sent", "review_not_sent"),
    ("verified", "verified"),
])
def test_no_recorded_outcome_is_a_fresh_candidate_and_only_verification_unblocks_a_successor(state, action):
    plan = _manifest()
    _record(plan, "checks")
    _record(plan, "usage", state)
    rows = _report(plan)
    assert rows["usage"]["next"] == action and rows["checks"]["next"] == "verified"
    assert rows["verify"]["next"] == ("candidate" if state == "verified" else "wait_for_dependencies")
    assert rows["verify"]["waiting_on"] == ([] if state == "verified" else ["usage"])
    plan["receipts"].reverse()
    assert _report(plan) == rows


@pytest.mark.parametrize("field", ["request_key", "reviewer", "owner", "work_sha256", "writes", "scope"])
def test_changing_the_original_scope_or_work_does_not_reset_an_unknown_send(field):
    plan = _manifest()
    _record(plan, "usage", "send_unknown")
    if field == "scope":
        plan[field] = "different"
    else:
        plan["tasks"][0][field] = {"writes": [], "work_sha256": "f" * 64}.get(field, "changed")
    _reject(plan, "receipt_mismatch")


def test_a_changed_upstream_artifact_invalidates_existing_downstream_receipts():
    plan = _manifest()
    artifact = _record(plan, "usage")
    _record(plan, "checks")
    downstream = _record(plan, "verify", "accepted")
    assert _report(plan)["verify"]["next"] == "observe_original"
    artifact["artifact_sha256"] = "a" * 64
    assert _reject(plan, "receipt_mismatch") == ["verify"]
    plan["receipts"].remove(downstream)
    assert _report(plan)["verify"]["fingerprint"] != downstream["fingerprint"]


def test_wrong_reviewer_duplicate_receipt_and_premature_handoff_are_invalid():
    plan = _manifest()
    row = _record(plan, "usage")
    plan["receipts"].append(row)
    _reject(plan, "duplicate_receipt")
    plan["receipts"].pop()
    row["reviewer"] = "stranger"
    _reject(plan, "invalid_verification")
    row["reviewer"] = "editor"
    row["artifact_sha256"] = ""
    _reject(plan, "invalid_verification")
    plan["receipts"] = [dict(id="verify", request_key="demo-verify", state="accepted", fingerprint="0" * 64)]
    _reject(plan, "unverified_predecessors")


def test_long_chains_are_iterative_and_report_all_blocked_nodes():
    plan = _manifest()
    row = plan["tasks"][0]
    plan["tasks"] = [row | {"id": str(i), "writes": [], "request_key": f"key-{i}",
                             "depends_on": [str(i-1)] if i else []} for i in range(1200)]
    result = check_plan(plan)
    assert result["valid"] and len(result["layers"]) == 1200
    assert [r["id"] for r in result["tasks"] if r["next"] == "candidate"] == ["0"]
    plan["tasks"][0]["depends_on"] = ["7"]
    assert len(_reject(plan, "blocked_by_cycle")) == 1200


def test_stdin_reports_invalid_json_and_never_prints_task_content():
    def run(body):
        result = subprocess.run([sys.executable, "-m", "tools.orchestration.check"], input=body, capture_output=True,
                                cwd=ROOT, timeout=10)
        assert not result.stderr and b"private message" not in result.stdout
        return result.returncode, json.loads(result.stdout)

    assert run(EXAMPLE.read_bytes()) == (0, check_plan(_manifest()))
    for data, code in ((b'{"version":1,"version":2}', "duplicate_json_key"), (b"{}", "invalid_manifest"),
                       (b"\xff", "invalid_json"), (b'{"body":"private message"}', "invalid_manifest")):
        status, result = run(data)
        assert status == 1 and result["error"]["code"] == code and not result["tasks"]


def test_documented_unknown_send_matches_the_shipped_example():
    guide = EXAMPLE.with_name("README.md").read_text()
    receipt = json.loads(guide.split("```json\n", 1)[1].split("\n```", 1)[0])
    plan = _manifest()
    plan["receipts"].append(receipt)
    result = _report(plan)
    assert result["checks"]["next"] == "trace_original"
    assert result["verify"]["waiting_on"] == ["checks", "usage"]


@pytest.mark.parametrize(("change", "code"), [
    ({"id": "missing"}, "unbound_receipt"), ({"request_key": "new"}, "receipt_mismatch"),
    ({"fingerprint": "broken"}, "receipt_mismatch"), ({"state": "finished"}, "invalid_receipt_state"),
    ({"state": "verified"}, "invalid_receipt"), ({"private": "unnecessary"}, "invalid_receipt"),
])
def test_invalid_receipt_never_returns_a_partial_candidate_list(change, code):
    plan = _manifest()
    prior = _record(plan, "checks", "send_unknown")
    prior.update(change)
    _reject(plan, code)


def test_missing_receipt_list_or_unknown_manifest_field_is_not_an_empty_history():
    plan = _manifest()
    _reject(plan | {"version": True}, "invalid_manifest")
    _reject(plan | {"old_receipts": []}, "invalid_manifest")
    del plan["receipts"]
    _reject(plan, "invalid_manifest")


@pytest.mark.parametrize("task_index", [0, 2])
def test_self_review_is_invalid_even_without_a_receipt_or_writes(task_index):
    plan = _manifest()
    task = plan["tasks"][task_index]
    task["reviewer"] = task["owner"]
    assert _reject(plan, "self_review") == [task["id"]]


def test_owner_and_reviewer_differing_only_in_case_are_self_review():
    plan = _manifest()
    plan["tasks"][0].update(owner="Owner", reviewer="owner")
    assert _reject(plan, "self_review") == ["usage"]


@pytest.mark.parametrize(("owner", "reviewer"), [("author", "author"), ("Owner", "owner")])
def test_self_signed_verified_receipt_cannot_make_downstream_a_candidate(owner, reviewer):
    plan = _manifest()
    _record(plan, "checks")
    task = plan["tasks"][0]
    task.update(owner=owner, reviewer=reviewer)
    # A matching fingerprint from the old format must not hide self-review.
    signed = {"version": 1, "scope": plan["scope"], "task": task, "inputs": {}}
    wire = json.dumps(signed, sort_keys=True, separators=(",", ":")).encode("ascii")
    plan["receipts"].append({
        "id": task["id"], "request_key": task["request_key"], "fingerprint": sha256(wire).hexdigest(),
        "state": "verified", "reviewer": task["reviewer"], "artifact_sha256": sha256(b"artifact").hexdigest(),
    })
    assert _reject(plan, "self_review") == ["usage"]
    result = subprocess.run([sys.executable, "-m", "tools.orchestration.check"], cwd=ROOT, text=True,
                            input=json.dumps(plan), capture_output=True, timeout=10)
    assert result.returncode == 1 and not result.stderr
    assert json.loads(result.stdout) == {
        "valid": False, "error": {"code": "self_review", "tasks": ["usage"]}, "tasks": [], "layers": [],
    }


@pytest.mark.parametrize(("field", "error"), [
    ("id", "unbound_receipt"), ("request_key", "receipt_mismatch"), ("reviewer", "invalid_verification"),
])
def test_receipt_binding_still_requires_exact_case(field, error):
    plan = _manifest()
    row = _record(plan, "usage")
    row[field] = row[field].upper()
    _reject(plan, error)


def test_distinct_task_ids_and_request_keys_preserve_case():
    plan = _manifest()
    plan["tasks"][1].update(id="Usage", request_key="demo-Usage")
    plan["tasks"][2]["depends_on"] = ["usage", "Usage"]
    _record(plan, "usage")
    assert _report(plan)["verify"]["waiting_on"] == ["Usage"]
    _record(plan, "Usage")
    assert _report(plan)["verify"]["next"] == "candidate"

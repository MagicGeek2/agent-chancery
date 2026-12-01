"""Explicit-source usage tests through the installed CLI and retained state."""

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta
from decimal import Decimal
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
from threading import Barrier
import time

import pytest

from peers.control import recorded_steps
from tests.contract.mcp_cases import plan_acp_resume


INPUT_SCHEMA = "agent-chancery-usage-input-v1"
CALLER = "caller-session"
PROJECT = "fixture-project"
RUN = "fixture-run"
AT = "2026-11-13T01:00:00Z"
KIMI_USAGE = {"inputOther": 19321, "inputCacheRead": 6656, "inputCacheCreation": 0, "output": 68}
DSH_USAGE = {"inputTokens": 364, "cacheReadTokens": 5248, "cacheWriteTokens": 0, "outputTokens": 9,
             "totalTokens": 5621}


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def jsonl(rows):
    return b"".join((json.dumps(row, ensure_ascii=False) + "\n").encode() for row in rows)


def write(root, name, data):
    path = root / name
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    raw = data if isinstance(data, bytes) else jsonl([data])
    path.write_bytes(raw)
    return path


def cli_json(lab, *args):
    response = lab.cli("usage", *args)
    assert response.returncode == 0, response.stderr
    body = json.loads(response.stdout)
    assert isinstance(body, dict), body
    return body


def cli_reject(lab, *args):
    response = lab.cli("usage", *args)
    assert response.returncode != 0 and response.stderr.strip(), response
    assert "Traceback (most recent call last)" not in response.stderr, response.stderr


def report(lab, evidence, manifest="input.json", *options):
    return cli_json(lab, "report", "--evidence-root", evidence, "--manifest", manifest, *options)


def original(path, base):
    raw = path.read_bytes()
    return {"path": path.relative_to(base).as_posix(), "bytes": len(raw), "sha256": sha(raw)}


def usage_rows(lab, source_kind):
    # Check the stored usage identities directly after the public import.
    file = lab.root / "store" / "state.sqlite3"
    with sqlite3.connect(file.as_uri() + "?mode=ro", uri=True) as db:
        db.row_factory = sqlite3.Row
        return db.execute(
            """
            SELECT usage_id,source_id,source_kind,native_scope,native_unit_key,usage_record.provider,
                   task_id,operation_id,turn_id,native_at,state,token_parts_json,reason_json
            FROM usage_record JOIN usage_stream USING(source_id)
            WHERE source_kind=?
            ORDER BY usage_id
            """, (source_kind,),
        ).fetchall()


def retained_sources(lab, usage_id):
    file = lab.root / "store" / "state.sqlite3"
    with sqlite3.connect(file.as_uri() + "?mode=ro", uri=True) as db:
        rows = db.execute(
            "SELECT body_sha256,file_rel,prefix_bytes,prefix_sha256 FROM usage_evidence WHERE usage_id=?",
            (usage_id,),
        ).fetchall()
    assert rows, usage_id
    for digest, relative, size, prefix in rows:
        assert not Path(relative).is_absolute() and ".." not in Path(relative).parts
        assert sha((file.parent / relative).read_bytes()) == digest
        assert size is None or (size >= 0 and len(prefix) == 64)
    return rows


def counters(response):
    total = response["totals"]
    return total["total_tokens"], total["reported_settled_tokens"]


def codex_frontier(input_tokens, output, *, cache=None, reasoning=None, at=AT):
    counts = {"input_tokens": input_tokens, "output_tokens": output, "total_tokens": input_tokens + output}
    if cache is not None:
        counts["cached_input_tokens"] = cache
    if reasoning is not None:
        counts["reasoning_output_tokens"] = reasoning
    return {"timestamp": at, "type": "event_msg",
            "payload": {"type": "token_count", "info": {"total_token_usage": counts}}}


def codex_header(session=CALLER):
    return {"timestamp": AT, "type": "session_meta", "payload": {"id": session}}


def codex_evidence(frontier):
    usage = frontier["payload"]["info"]["total_token_usage"]
    return {"timestamp": frontier["timestamp"], "type": "token_usage_record",
            "payload": {"session_id": CALLER, "total_token_usage": usage}}


def caller_call(identifier, provider="kimi", turn=0, *, failed=False, page_text=None, task=None):
    task = task or f"{provider}-fixture-task"
    payload = {"task_id": task, "operation_id": f"{task}-op-{turn}", "turn_id": f"{task}-turn-{turn}"}
    arguments = {"task_id": task}
    if page_text is not None:
        payload.update(source="answer", text=page_text, next_offset=len(page_text), eof=True,
                       snapshot_sha256=sha(page_text.encode()), state="completed", final=True)
        arguments["offset"] = 0
    item = {"id": identifier, "type": "mcp_tool_call", "tool": f"{provider}_result",
            "arguments": arguments, "status": "failed" if failed else "completed",
            "result": {"content": [{"type": "text", "text": json.dumps({"result": payload})}]}}
    if failed:
        item["error"] = {"message": "fixture call error"}
    return {"type": "item.completed", "item": item}


def manifest_phase(evidence, name, calls=(), *, caller=None, explicit_baseline=None, session=CALLER):
    phase = evidence / name
    events = [{"type": "thread.started", "thread_id": session}, *calls, {"type": "turn.completed"}]
    write(phase, "events.jsonl", jsonl(events))
    entry = {"source_project": PROJECT, "run_id": RUN, "phase": name, "kind": "daily",
             "path": name, "events": "events.jsonl"}
    if caller is not None:
        write(phase, "caller.jsonl", jsonl(caller))
        source = {"path": "caller.jsonl", "provider": "codex"}
        if explicit_baseline is not None:
            write(phase, "baseline.jsonl", jsonl(explicit_baseline))
            source["baseline"] = "baseline.jsonl"
        entry["caller"] = [source]
    return entry


def manifest(evidence, *phases, name="input.json"):
    return write(evidence, name, {"schema": INPUT_SCHEMA, "runs": list(phases)})


def kimi_wire(turn, *, prompt=None, variant="complete"):
    prompt_id = f"kimi-prompt-{turn}"
    usage = dict(KIMI_USAGE)
    if turn:
        usage["output"] += turn
    opening = {"type": "turn.prompt", "turnId": turn, "promptId": prompt_id,
               "input": [{"type": "text", "text": prompt or f"fixture instruction {turn}"}]}
    start = [opening, {"type": "llm.request", "turnId": turn}]
    finish = {"type": "prompt.completed", "promptId": prompt_id, "finishedAt": AT,
              "reason": "failed" if variant == "failed" else "completed"}
    usage_line = {"type": "usage.record", "turnId": turn, "promptId": prompt_id, "time": AT, "usage": usage}
    step_line = {"type": "context.append_loop_event",
                 "event": {"type": "step.end", "finishReason": "stop", "usage": usage}}
    if variant == "early":
        return start + [usage_line]
    if variant == "failed":
        return start + [{"type": "turn.ended", "turnId": turn, "reason": "failed"}, finish]
    if variant == "step-mismatch":
        step_line = deepcopy(step_line)
        step_line["event"]["usage"]["output"] += 1
    return start + [usage_line, step_line, finish]


def dsh_wire(*steps, session="dsh-session", prompt="fixture instruction 0", variant="complete"):
    # These rows are synthetic session-v4, not the ACP context-usage stream.
    # Numbering starts at 0 after the distinct session header.
    steps = steps or (AT,)
    started = steps[0]
    events = [
        ("turn/start", {"turn": 1}, started),
        ("user/message", {"source": {"kind": "user"}, "content": [{"type": "text", "text": prompt}]}, started),
        ("user/message", {"source": {"kind": "runtime-context"}, "content": [{"type": "text", "text": "fixture context"}]}, started),
    ]
    for step, at in enumerate(steps, 1):
        settled = (datetime.fromisoformat(at.replace("Z", "+00:00")) + timedelta(seconds=1)).isoformat()
        identity = {"turn": 1, "step": step}
        values = dict(DSH_USAGE)
        if variant == "missing-cache":
            values = {"inputTokens": 364, "outputTokens": 9}
        if variant == "bad-total":
            values["totalTokens"] -= 1
        early = dict(DSH_USAGE, outputTokens=3, totalTokens=5615)
        snapshots = [early, values] if variant != "cancelled" else []
        stream = [{"type": "chunk", "chunk": {"type": "usage", "usage": value}} for value in snapshots]
        finish = "aborted" if variant == "cancelled" else "stop"
        stream.append({"type": "chunk", "chunk": {"type": "finish", "reason": {"kind": finish}}})
        data = {**identity, "stream": stream,
                "message": {"source": {"model": "deepseek-v4-pro"}}}
        if variant == "cancelled":
            assistant_event = "assistant/attempt"
            data["interrupted"] = True
        else:
            assistant_event = "assistant/message"
            data["usage"] = values if variant != "usage-conflict" else dict(values, outputTokens=10)
        events.extend([("step/start", identity, at), (assistant_event, data, settled),
                       ("step/end", identity, settled)])
    kind = "aborted" if variant == "cancelled" else "completed"
    events.append(("turn/end", {"turn": 1, "reason": {"kind": kind}}, settled))
    return [{"type": "session", "id": session, "version": 4}, *[
        {"type": kind, "data": data, "seq": index,
         "time": int(datetime.fromisoformat(at.replace("Z", "+00:00")).timestamp() * 1000)}
        for index, (kind, data, at) in enumerate(events)
    ]]


def attach_delegate(evidence, phase, provider, rows, turns=(0,), *, task=None, session=None,
                    previous=False, include_state=True, mismatch_digest=False, leaf=None):
    folder = evidence / phase["path"]
    task = task or f"{provider}-fixture-task"
    session = session or f"{provider}-session"
    leaf = leaf or ("wire.jsonl" if provider == "kimi" else "session.v4.jsonl")
    native = write(folder, f"native/{task}/{leaf}", jsonl(rows))
    copies = [original(native, folder)]
    if mismatch_digest:
        copies[0]["sha256"] = "0" * 64
    bindings = []
    for turn in turns:
        identity = {"task_id": task, "operation_id": f"{task}-op-{turn}", "turn_id": f"{task}-turn-{turn}"}
        prompt_sha = sha(f"fixture instruction {turn}".encode())
        if provider == "kimi":
            bindings.append({"mcp": identity, "native_turn_id": turn, "prompt_sha256": prompt_sha})
        else:
            bindings.append({**identity, "native_turn": turn + 1, "prompt_sha256": prompt_sha})
    if provider == "kimi" and include_state:
        copies.append(original(write(folder, f"native/{task}/state.json", {"id": session}), folder))
    name = f"{provider}-native.json"
    write(folder, name, {"sessions": [{"task_id": task, "native_session_id": session, "copies": copies,
                                       "prompt_bindings": bindings, "prior_prefix_verified": previous}]})
    # The old manifest spelling is accepted and normalized to the new Provider.
    phase.setdefault("native_reports", []).append(
        {"provider": "deepseek-harness" if provider == "dsh" else provider, "path": name})
    return native


def delegate_row(run, provider):
    row, = [row for row in run["delegated_usage"] if row["provider"] == provider]
    return row


def assert_turn_counts(row, numbers, status):
    assert (row["reported_input_tokens"], row["reported_output_tokens"],
            row["reported_settled_tokens"], row["total_tokens"]) == numbers
    assert row["accounting_status"] == status
    if status != "complete":
        assert row["unknown_limits"], row


def test_manifest_caller_and_delegate_frontiers_remain_scoped_to_original_phases(lab, tmp_path):
    known = codex_frontier(90, 10, cache=64, reasoning=4)
    more = codex_frontier(140, 18, cache=98, reasoning=7, at="2026-11-13T04:00:00Z")
    original_rollout = [codex_header(), known, codex_evidence(known)]
    first = manifest_phase(tmp_path, "phase-1", [caller_call("call-0"), caller_call("dsh-0", "dsh")],
                           caller=original_rollout)
    kimi_prior = kimi_wire(0)
    attach_delegate(tmp_path, first, "kimi", kimi_prior)
    attach_delegate(tmp_path, first, "dsh", dsh_wire())
    second = manifest_phase(
        tmp_path, "phase-2", [caller_call("call-0"), caller_call("call-1", turn=1)],
        caller=original_rollout + [more, codex_evidence(more)], explicit_baseline=original_rollout,
    )
    attach_delegate(tmp_path, second, "kimi", kimi_prior + kimi_wire(1), (0, 1), previous=True)
    manifest(tmp_path, first, second)

    value = report(lab, tmp_path)

    a, b = value["runs"]
    assert [(run["source_project"], run["run_id"], run["phase"]) for run in (a, b)] == [
        (PROJECT, RUN, "phase-1"), (PROJECT, RUN, "phase-2"),
    ]
    assert value["projects"][PROJECT]["caller"]["total_tokens"] == 158
    assert value["totals"]["caller"]["total_tokens"] == 158
    assert [run["caller_usage"][0]["total_tokens"] for run in (a, b)] == [100, 58]
    assert b["caller_usage"][0]["original_frontier"]["prior_prefix_sha256"] == sha(jsonl(original_rollout))
    assert b["caller_usage"][0]["original_frontier"]["new_token_count_lines"] == [4]
    # The redundant token_usage_record and cache/reasoning subsets add no tokens.
    assert value["totals"]["observed_calls"] == 3
    assert_turn_counts(delegate_row(a, "kimi"), (25977, 68, 26045, 26045), "complete")
    assert_turn_counts(delegate_row(b, "kimi"), (25977, 69, 26046, 26046), "complete")
    assert_turn_counts(delegate_row(a, "dsh"), (5612, 9, 5621, 5621), "complete")
    assert value["totals"]["delegates_by_provider"]["kimi"]["total_tokens"] == 52091


def test_manifest_accepts_dsh_log_with_a_different_version(tmp_path, lab):
    phase = manifest_phase(tmp_path, "dsh-format", [caller_call("read", "dsh")])
    wire = dsh_wire()
    wire[0]["version"] = 17
    attach_delegate(tmp_path, phase, "dsh", wire, leaf="session.vfuture-2.jsonl")
    manifest(tmp_path, phase)
    run, = report(lab, tmp_path)["runs"]
    row = delegate_row(run, "dsh")
    assert_turn_counts(row, (5612, 9, 5621, 5621), "complete")
    assert row["original_frontier"]["native_format_version"] == 17


@pytest.mark.parametrize("change", ("order", "new-settlement", "extra-total"))
def test_manifest_reports_the_readable_dsh_records_without_a_format_proof(tmp_path, lab, change):
    phase = manifest_phase(tmp_path, "incomplete-dsh", [caller_call("read", "dsh")])
    wire = dsh_wire()
    wire[0]["version"] = 17
    start = next(i for i, row in enumerate(wire) if row["type"] == "step/start")
    if change == "order":
        wire.insert(start, wire.pop(start + 2))
    elif change == "new-settlement":
        extra = deepcopy(wire[start + 1])
        extra["type"] = "assistant/settlement"
        extra["data"]["attemptId"] = "new-attempt"
        wire.insert(start + 2, extra)
    else:
        wire[start + 1]["data"]["stream"][-2]["chunk"]["totalTokens"] = 5622
    for seq, row in enumerate(wire[1:]):
        row["seq"] = seq
    attach_delegate(tmp_path, phase, "dsh", wire, leaf="session.v17.jsonl")
    manifest(tmp_path, phase)
    [run] = report(lab, tmp_path)["runs"]
    row = delegate_row(run, "dsh")
    assert_turn_counts(row, (5612, 9, 5621, 5621), "complete")
    assert row["original_frontier"]["native_format_version"] == 17


@pytest.mark.parametrize("attachment", ("identical", "prefix", "longer", "other-task", "other-session", "bad-digest", "conflict"))
def test_manifest_selects_one_readable_dsh_original_from_task_bound_copies(tmp_path, lab, attachment):
    phase = manifest_phase(tmp_path, "dsh-copies", [caller_call("read", "dsh")])
    wire = dsh_wire()
    native = attach_delegate(tmp_path, phase, "dsh", wire)
    base = tmp_path / phase["path"]
    native_report = base / "dsh-native.json"
    doc = json.loads(native_report.read_text())
    copies = doc["sessions"][0]["copies"]
    alt_path = native.with_name("session.v17.jsonl")
    alt = native.read_bytes()
    if attachment == "prefix":
        alt = jsonl(wire[:-1])
    elif attachment == "longer":
        native.write_bytes(jsonl(wire[:-1]))
        copies[0] = original(native, base)
    elif attachment == "other-task":
        alt_path = native.parent.with_name("unrelated-task") / alt_path.name
        alt = b"unrelated evidence"
    elif attachment == "other-session":
        alt = jsonl(dsh_wire(session="unrelated-session"))
    elif attachment in {"bad-digest", "conflict"}:
        alt = jsonl(wire[:-1] + [{**wire[-1], "time": wire[-1]["time"] + 1}])
    write(base, alt_path.relative_to(base), alt)
    attached = original(alt_path, base)
    if attachment == "bad-digest":
        attached["sha256"] = "0" * 64
    copies.append(attached)
    native_report.write_bytes(jsonl([doc]))
    manifest(tmp_path, phase)

    [run] = report(lab, tmp_path)["runs"]
    row = delegate_row(run, "dsh")
    assert_turn_counts(row, (5612, 9, 5621, 5621), "complete")
    assert row["request_counts"]["reported_usage_records"] == 1


@pytest.mark.parametrize("decoder_available", (False, True))
def test_manifest_reports_and_imports_one_dsh_copy_with_a_conflicting_compressed_copy(tmp_path, lab, decoder_available):
    phase = manifest_phase(tmp_path, "dsh-alternate", [caller_call("read", "dsh")])
    native = attach_delegate(tmp_path, phase, "dsh", dsh_wire())
    base = tmp_path / phase["path"]
    native_report = base / "dsh-native.json"
    doc = json.loads(native_report.read_text())
    alt = native.with_name("session.v17.jsonl.zstd")
    different = native.read_bytes().replace(b"5621", b"5622")
    assert different != native.read_bytes()
    alt.write_bytes(subprocess.run(["zstd", "-qc"], input=different, capture_output=True, timeout=5, check=True).stdout)
    doc["sessions"][0]["copies"].append(original(alt, base))
    native_report.write_bytes(jsonl([doc]))
    manifest(tmp_path, phase)

    zstd = Path(shutil.which("zstd")).parent
    commands = os.pathsep.join((str(zstd), lab.env["PATH"])) if decoder_available else str(tmp_path / "no-commands")
    env = {"PATH": commands}
    options = ("--evidence-root", tmp_path, "--manifest", "input.json")
    result = lab.cli("usage", "report", *options, env=env)
    assert result.returncode == 0, result.stderr
    [run] = json.loads(result.stdout)["runs"]
    row = delegate_row(run, "dsh")
    assert_turn_counts(row, (5612, 9, 5621, 5621), "complete")
    assert row["request_counts"]["reported_usage_records"] == 1

    imported = lab.cli("usage", "import", "--state-dir", lab.root, *options, env=env)
    assert imported.returncode == 0, imported.stderr
    readback = cli_json(lab, "report", "--state-dir", lab.root, "--project", PROJECT, "--provider", "dsh")
    [record] = readback["records"]
    assert record["total_tokens"] == readback["totals"]["total_tokens"] == 5621
    assert record["native_format_version"] == 4


def test_manifest_bad_prefix_and_wrong_session_do_not_erase_previous_caller_settlement(lab, tmp_path):
    initial = [codex_header(), codex_frontier(90, 10)]
    first = manifest_phase(tmp_path, "phase-1", caller=initial)
    parts = [codex_header(), codex_frontier(89, 11), codex_frontier(130, 20)]
    rewritten = manifest_phase(tmp_path, "phase-2", caller=parts, explicit_baseline=initial)
    wrong = manifest_phase(tmp_path, "phase-3", caller=[codex_header("other-session"), codex_frontier(99, 1)])
    manifest(tmp_path, first, rewritten, wrong)

    value = report(lab, tmp_path)
    a, b, c = [phase["caller_usage"][0] for phase in value["runs"]]
    assert a["total_tokens"] == 100
    assert b["total_tokens"] is c["total_tokens"] is None
    assert any("prefix" in reason.lower() for reason in b["unknown_limits"])
    assert any("thread" in reason.lower() or "session" in reason.lower() for reason in c["unknown_limits"])
    assert value["totals"]["caller"]["reported_settled_tokens"] == 100
    assert value["totals"]["caller"]["total_tokens"] is None


@pytest.mark.parametrize(("provider", "variant", "numbers"), [
    ("kimi", "early", (25977, 68, 26045, None)),
    ("kimi", "failed", (None, None, None, None)),
    ("kimi", "step-mismatch", (25977, 68, 26045, None)),
    ("dsh", "cancelled", (None, None, None, None)),
    ("dsh", "missing-cache", (364, 9, 373, 373)),
    ("dsh", "usage-conflict", (5611, 10, 5621, 5621)),
    ("dsh", "bad-total", (5611, 9, 5620, 5620)),
], ids=[
    "kimi-early", "kimi-failed", "kimi-step-mismatch", "dsh-cancelled", "dsh-cache-unknown",
    "dsh-usage-conflict", "dsh-total-conflict",
])
def test_native_settlement_uses_each_providers_reporting_contract(lab, tmp_path, provider, variant, numbers):
    phase = manifest_phase(tmp_path, "partial", [caller_call("read", provider)])
    wire = kimi_wire(0, variant=variant) if provider == "kimi" else dsh_wire(variant=variant)
    attach_delegate(tmp_path, phase, provider, wire)
    manifest(tmp_path, phase)
    run, = report(lab, tmp_path)["runs"]
    row = delegate_row(run, provider)
    assert_turn_counts(row, numbers, "unknown_unsettled" if numbers[-1] is None else "complete")
    if provider == "dsh":
        assert row["request_counts"]["native_persisted_attempt_settlements"] == 1
        assert row["request_counts"]["http_sends"] is None
    if variant in {"usage-conflict", "bad-total"}:
        [pricing] = row["pricing"]["records"]
        assert pricing["cost_usd"] is None and pricing["unknown_limits"]


@pytest.mark.parametrize("problem", ["state-missing", "digest-mismatch", "task-mismatch"])
def test_manifest_requires_verified_native_copy_and_identity_even_with_valid_usage(lab, tmp_path, problem):
    phase = manifest_phase(tmp_path, "sources", [caller_call("bad"), caller_call("healthy", "dsh")])
    attach_delegate(tmp_path, phase, "dsh", dsh_wire())
    attach_delegate(tmp_path, phase, "kimi", kimi_wire(0),
                    include_state=(problem != "state-missing"), mismatch_digest=(problem == "digest-mismatch"),
                    task="other-task" if problem == "task-mismatch" else None)
    manifest(tmp_path, phase)

    value = report(lab, tmp_path)
    run, = value["runs"]
    bad = [row for row in run["delegated_usage"] if row["provider"] == "kimi" and row.get("unknown_limits")]
    assert bad and all(row["total_tokens"] is None and row["reported_settled_tokens"] is None for row in bad)
    reasons = " ".join(reason.lower() for row in bad for reason in row["unknown_limits"])
    expected = {"state-missing": "state", "digest-mismatch": "digest", "task-mismatch": "binding"}
    assert expected[problem] in reasons
    assert_turn_counts(delegate_row(run, "dsh"), (5612, 9, 5621, 5621), "complete")


def test_manifest_retains_call_read_requests_elapsed_disk_and_explicit_human_facts(lab, tmp_path):
    answer = "original answer 甲"
    calls = [caller_call("failed", failed=True), caller_call("read", page_text=answer)]
    phase = manifest_phase(tmp_path, "evidence", calls)
    native = attach_delegate(tmp_path, phase, "kimi", kimi_wire(0))
    root = tmp_path / phase["path"]
    write(root, "end.json", {"started_at": AT, "ended_at": "2026-11-13T01:00:10Z"})
    entries = (root / "events.jsonl").read_bytes().splitlines(keepends=True)
    timing, offset = [], 0
    for index, line in enumerate(entries):
        timing.append({"at": f"2026-11-13T01:00:0{index}Z", "offset": offset, "length": len(line),
                       "elapsed_seconds": index})
        offset += len(line)
    write(root, "timing.jsonl", jsonl(timing))
    for name, size in (("before", 10), ("after", 30)):
        write(root, f"{name}.json", {"scopes": {"work": {"root": "fixture-workspace", "file_logical_bytes": size,
                                                        "file_blocks_bytes": 4096, "errors": []}}})
    write(root, "operator.jsonl", jsonl([{"message": "selected narrower scope"}, {"message": "manual data repair"}]))
    write(root, "humans.json", {"coverage": "partial", "events": [
        {"event_id": "choose-scope", "kind": "business_decision", "source_ref": "operator.jsonl#1"},
        {"event_id": "manual-repair", "kind": "manual_rescue", "source_ref": "operator.jsonl#2"},
    ]})
    phase.update(end="end.json", event_timing="timing.jsonl", human_events="humans.json",
                 disk={"before": "before.json", "after": "after.json", "expected_scopes": ["work", "cache"]})
    manifest(tmp_path, phase)

    value = report(lab, tmp_path)
    run, = value["runs"]
    assert run["elapsed_seconds"] == 10
    assert run["call_summary"]["observed_calls"] == 2
    assert run["call_summary"]["observed_errors"] == 1
    reads = [row for row in run["public_evidence"]["reads"] if row["status"] == "complete_snapshot_received"]
    assert len(reads) == 1 and reads[0]["characters"] == len(answer)
    assert run["disk"]["scopes"]["work"]["logical_delta_bytes"] == 20
    assert run["disk"]["missing_scopes"] == ["cache"]
    assert run["disk"]["exclusive_physical_delta_bytes"] is None
    human = run["human_interventions"]
    assert human["observed_manual_rescues"] == human["observed_business_decisions"] == 1
    assert human["manual_rescues"] is human["business_decisions"] is None
    requests = delegate_row(run, "kimi")["request_counts"]
    assert requests["native_model_request_records"] == requests["reported_usage_records"] == 1
    assert requests["http_sends"] is None
    source = next(row for row in value["sources"] if row["path"] == native.relative_to(tmp_path).as_posix())
    assert source["sha256"] == sha(native.read_bytes())


def test_manifest_dsh_price_uses_each_step_clock_and_preserves_exact_fee(lab, tmp_path):
    phase = manifest_phase(tmp_path, "price", [caller_call("dsh", "dsh")])
    attach_delegate(tmp_path, phase, "dsh", dsh_wire(
        "2026-10-01T01:00:00Z",  # Chinese public holiday
        "2026-11-13T01:00:00Z",  # Friday, 09:00 in Beijing, peak begins
        "2026-11-13T03:59:59Z",  # Peak start clock, off-peak settlement clock
        "2026-11-13T04:00:00Z",  # Friday, 12:00 in Beijing, peak ends
        "2026-11-14T01:00:00Z",  # Saturday, 09:00 in Beijing
    ))
    manifest(tmp_path, phase)

    run, = report(lab, tmp_path)["runs"]
    row = delegate_row(run, "dsh")
    assert_turn_counts(row, (28060, 45, 28105, 28105), "complete")
    prices = row["pricing"]["records"]
    peak = (Decimal(364) * Decimal("1.32") + Decimal(5248) * Decimal(".044") +
            Decimal(9) * Decimal("3.96")) / 1_000_000
    assert [price["time_tier"] for price in prices] == ["off_peak", "peak", "peak", "off_peak", "off_peak"]
    assert [Decimal(price["cost_usd"]) for price in prices] == [peak / 2, peak, peak, peak / 2, peak / 2]
    assert all(price["native_time_basis"] == "step/start" for price in prices)
    assert Decimal(row["pricing"]["cost_usd"]) == peak * Decimal("3.5")
    assert Decimal(row["pricing"]["credits"]) == peak * Decimal("87.5")


def claude_reply(identity, at=AT, *, session="claude-session", model="claude-opus-5-5", **overrides):
    usage = {"input_tokens": 10, "cache_creation_input_tokens": 5, "cache_read_input_tokens": 20,
             "output_tokens": 7, "cache_creation": {"ephemeral_5m_input_tokens": 2, "ephemeral_1h_input_tokens": 3}}
    usage.update(overrides)
    return {"type": "assistant", "sessionId": session, "timestamp": at,
            "message": {"id": identity, "role": "assistant", "model": model, "usage": usage,
                        "content": [{"type": "text", "text": "sanitized sample"}]}}


def test_claude_named_and_gzip_sources_deduplicate_and_include_only_selected_children(lab, tmp_path):
    early = claude_reply("too-early", "2026-11-13T00:59:59Z")
    late = claude_reply("too-late", "2026-11-13T01:15:01Z")
    boundary = claude_reply("start")
    duplicate = deepcopy(boundary)
    duplicate["message"]["content"] = [{"type": "thinking", "thinking": "second fragment"}]
    stop = claude_reply("end", "2026-11-13T01:15:00Z")
    child = dict(claude_reply("child", "2026-11-13T01:05:00Z"), agentId="child-agent", isSidechain=True)
    plain = write(tmp_path, "main.jsonl", jsonl([early, boundary, duplicate, stop, late]))
    renamed = write(tmp_path, "renamed.jsonl.gz", gzip.compress(plain.read_bytes(), mtime=123))
    write(tmp_path, "main/subagents/child.jsonl", jsonl([child, boundary]))
    write(tmp_path, "unselected/subagents/not-authorized.jsonl", jsonl([claude_reply("foreign")]))
    options = ["--claude-session", plain, "--claude-session", renamed, "--claude-session", plain,
               "--since", "2026-11-13T09:00:00+08:00", "--until", "2026-11-13T01:15:00Z"]

    main = cli_json(lab, "report", *options)
    with_children = cli_json(lab, "report", *options, "--include-subagents")

    assert counters(main) == (84, 84)
    assert counters(with_children) == (126, 126)
    assert with_children["totals"]["model_replies_observed"] == 3
    assert Decimal(with_children["totals"]["pricing"]["cost_usd"]) == Decimal("0.000654")
    assert Decimal(with_children["totals"]["pricing"]["credits"]) == Decimal("0.016350")
    assert with_children["account_reconciliation"] == "not_reconciled"
    replies = [row for group in with_children["sessions"] for row in group["replies"]]
    assert {row["message_id"] for row in replies} == {"start", "end", "child"}
    agent, = [row for row in replies if row["message_id"] == "child"]
    assert agent["sidechain"] is True and agent["agent_id"] == "child-agent"
    assert len(with_children["sources"]) == 3


def test_claude_conflicting_reply_and_unpriced_ttl_leave_valid_neighbor_counts_and_cost(lab, tmp_path):
    good = claude_reply("good")
    identity = claude_reply("conflict")
    contradictory = claude_reply("conflict", output_tokens=99)
    unknown_ttl = claude_reply("ttl", cache_creation=None)
    zero = claude_reply("explicit-zero", model="fixture-unknown-model", input_tokens=0,
                        cache_creation_input_tokens=0, cache_read_input_tokens=0, output_tokens=0,
                        cache_creation=None)
    path = write(tmp_path, "caller.jsonl", jsonl([good, identity, contradictory, unknown_ttl, zero]))

    value = cli_json(lab, "report", "--claude-session", path)

    assert counters(value) == (None, 84)
    assert value["totals"]["model_replies_observed"] == 4
    pricing = value["totals"]["pricing"]
    assert pricing["cost_usd"] is None
    assert Decimal(pricing["reported_cost_usd"]) == Decimal("0.000218")
    assert {row["message_id"] for row in value["unpriced_records"]} == {"conflict", "ttl"}
    replies = {row["message_id"]: row for group in value["sessions"] for row in group["replies"]}
    assert len(replies["conflict"]["source_refs"]) == 2
    assert replies["explicit-zero"]["token_components"]["output_tokens"] == 0
    assert Decimal(replies["explicit-zero"]["pricing"]["cost_usd"]) == 0


def test_reports_require_one_explicit_mode_and_cannot_write_outside_or_overwrite(lab, tmp_path):
    evidence = tmp_path / "evidence"
    phase = manifest_phase(evidence, "only", caller=[codex_header(), codex_frontier(90, 10)])
    manifest(evidence, phase)
    caller = write(tmp_path, "named.jsonl", jsonl([claude_reply("named")]))
    common = ("report", "--evidence-root", evidence, "--manifest", "input.json")
    cli_reject(lab, "report")
    cli_reject(lab, *common, "--state-dir", lab.root)
    cli_reject(lab, *common, "--claude-session", caller)
    cli_reject(lab, *common, "--output", "../outside.json")
    assert not (tmp_path / "outside.json").exists()
    output = evidence / "report.json"
    receipt = cli_json(lab, *common, "--output", output.name)
    assert receipt["schema"] and Path(receipt["output"]).name == output.name
    contents = output.read_bytes()
    assert json.loads(contents)["totals"]["caller"]["total_tokens"] == 100
    cli_reject(lab, *common, "--output", output.name)
    assert output.read_bytes() == contents
    outside = write(tmp_path, "outside.json", b"untouched")
    (evidence / "indirect").symlink_to(tmp_path, target_is_directory=True)
    cli_reject(lab, *common, "--output", "indirect/outside.json")
    assert outside.read_bytes() == b"untouched"
    original = evidence / "only" / "caller.jsonl"
    original.unlink()
    original.symlink_to(caller)
    response = lab.cli(*common)
    if response.returncode:
        assert response.stderr.strip()
    else:
        run, = json.loads(response.stdout)["runs"]
        assert run["caller_usage"][0]["total_tokens"] is None


@pytest.mark.parametrize("start,end", [
    ("2026-11-13T01:00:00", AT),
    ("2026-11-13T02:00:00Z", AT),
])
def test_claude_time_selection_requires_timezone_and_order(lab, tmp_path, start, end):
    source = write(tmp_path, "named.jsonl", jsonl([claude_reply("one")]))
    selected = ("--claude-session", source)
    cli_json(lab, "report", *selected)
    cli_json(lab, "import", "--state-dir", lab.root, *selected)
    args = (*selected, "--since", start, "--until", end)
    cli_reject(lab, "report", *args)
    cli_reject(lab, "import", "--state-dir", lab.root, *args)


def import_manifest(lab, evidence, name="input.json"):
    return cli_json(lab, "import", "--state-dir", lab.root, "--evidence-root", evidence, "--manifest", name)


def test_late_native_completion_updates_one_ledger_identity_without_rewriting_old_manifest(lab, tmp_path):
    phase_early = manifest_phase(tmp_path, "early", [caller_call("first")])
    early_source = attach_delegate(tmp_path, phase_early, "kimi", kimi_wire(0, variant="early"))
    manifest(tmp_path, phase_early, name="original-window.json")
    original = report(lab, tmp_path, "original-window.json")
    assert_turn_counts(delegate_row(original["runs"][0], "kimi"), (25977, 68, 26045, None), "unknown_unsettled")
    import_manifest(lab, tmp_path, "original-window.json")
    pending, = usage_rows(lab, "kimi-wire")
    assert pending["state"] == "observed"
    assert json.loads(pending["native_scope"]) == ["kimi-session", "main"]
    assert json.loads(pending["native_unit_key"]) == [0, "kimi-prompt-0", 3]
    assert pending["task_id"] is pending["operation_id"] is pending["turn_id"] is None
    original_refs = retained_sources(lab, pending["usage_id"])

    phase_late = manifest_phase(tmp_path, "complete", [caller_call("later")])
    complete_source = attach_delegate(tmp_path, phase_late, "kimi", kimi_wire(0))
    assert complete_source.read_bytes().startswith(early_source.read_bytes())
    manifest(tmp_path, phase_late)
    import_manifest(lab, tmp_path)
    import_manifest(lab, tmp_path)

    settled, = usage_rows(lab, "kimi-wire")
    assert settled["usage_id"] == pending["usage_id"]
    assert settled["native_unit_key"] == pending["native_unit_key"]
    assert settled["state"] == "settled"
    assert set(original_refs) <= set(retained_sources(lab, settled["usage_id"]))
    assert_turn_counts(delegate_row(report(lab, tmp_path)["runs"][0], "kimi"),
                       (25977, 68, 26045, 26045), "complete")
    assert_turn_counts(delegate_row(report(lab, tmp_path, "original-window.json")["runs"][0], "kimi"),
                       (25977, 68, 26045, None), "unknown_unsettled")
    assert len(usage_rows(lab, "kimi-wire")) == 1


def test_codex_import_concurrent_overlapping_frontiers_count_each_original_line_once(lab, tmp_path):
    first = codex_frontier(90, 10, cache=64, reasoning=4)
    second = codex_frontier(140, 18, cache=98, reasoning=7, at="2026-11-13T04:00:00Z")
    early = [codex_header(), first, codex_evidence(first)]
    short = write(tmp_path, "short.jsonl", jsonl(early))
    full = write(tmp_path, "full.jsonl", jsonl(early + [second, codex_evidence(second), second]))
    assert full.read_bytes().startswith(short.read_bytes())
    ready = lab.serve()
    ready.close()
    start = Barrier(2, timeout=3)

    def ingest(path):
        start.wait()
        return lab.cli("usage", "import", "--state-dir", lab.root, "--codex-rollout", path)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(ingest, (short, full)))
    for result in results:
        assert result.returncode == 0, result.stderr
        assert isinstance(json.loads(result.stdout), dict)

    rows = usage_rows(lab, "codex-rollout")
    assert {tuple(json.loads(row["native_unit_key"])) for row in rows} == {(2,), (4,)}
    assert len({row["source_id"] for row in rows}) == 1
    for row in rows:
        assert json.loads(row["native_scope"]) == [CALLER]
        assert row["state"] == "settled"
        assert row["task_id"] is row["operation_id"] is row["turn_id"] is None
        retained_sources(lab, row["usage_id"])
    cli_json(lab, "import", "--state-dir", lab.root, "--codex-rollout", full, "--codex-rollout", short)
    assert [row["usage_id"] for row in usage_rows(lab, "codex-rollout")] == [row["usage_id"] for row in rows]
    ledger = cli_json(lab, "report", "--state-dir", lab.root, "--provider", "codex")
    # Both the public report and physical ledger are read. The report's
    # packaging schema is independent from the source identity assertions.
    assert ledger["schema"]


def test_claude_import_conflict_retains_both_originals_with_no_double_booking(lab, tmp_path):
    first = claude_reply("same-reply")
    path = write(tmp_path, "source.jsonl", jsonl([first]))
    copy = write(tmp_path, "different-file.jsonl.gz", gzip.compress(path.read_bytes(), mtime=123))
    provided = ("import", "--state-dir", lab.root, "--claude-session", path)
    cli_json(lab, *provided, "--claude-session", copy)

    initial, = usage_rows(lab, "claude-jsonl")
    assert json.loads(initial["native_scope"]) == ["claude-session"]
    assert json.loads(initial["native_unit_key"]) == ["same-reply"]
    assert initial["task_id"] is initial["operation_id"] is initial["turn_id"] is None
    assert initial["state"] == "settled"
    initial_refs = retained_sources(lab, initial["usage_id"])

    contradictory = write(tmp_path, "different-count.jsonl", jsonl([claude_reply("same-reply", output_tokens=9)]))
    cli_json(lab, "import", "--state-dir", lab.root, "--claude-session", contradictory)
    conflicted, = usage_rows(lab, "claude-jsonl")
    assert conflicted["usage_id"] == initial["usage_id"]
    assert conflicted["state"] == "conflict"
    assert json.loads(conflicted["reason_json"])
    all_refs = retained_sources(lab, conflicted["usage_id"])
    assert set(initial_refs) <= set(all_refs) and len({digest for digest, *_ in all_refs}) == 2


def test_usage_ledger_and_sealed_evidence_survive_compact_backup_and_restore(lab, tmp_path):
    native = write(tmp_path, "source.jsonl", jsonl([claude_reply("before-cut")]))
    cli_json(lab, "import", "--state-dir", lab.root, "--claude-session", native)
    initial, = usage_rows(lab, "claude-jsonl")
    refs = retained_sources(lab, initial["usage_id"])
    results = tmp_path / "archives"
    results.mkdir(mode=0o700)

    backup_result = lab.cli("state", "compact", "--state-dir", lab.root, "--backup-dir", results)
    assert backup_result.returncode == 0, backup_result.stderr
    before_cut, = results.iterdir()
    assert usage_rows(lab, "claude-jsonl") == [initial]
    assert retained_sources(lab, initial["usage_id"]) == refs

    late = write(tmp_path, "late.jsonl", jsonl([claude_reply("after-cut")]))
    cli_json(lab, "import", "--state-dir", lab.root, "--claude-session", late)
    assert len(usage_rows(lab, "claude-jsonl")) == 2
    restore = lab.cli("state", "restore", "--state-dir", lab.root, "--backup", before_cut, "--backup-dir", results)
    assert restore.returncode == 0, restore.stderr
    assert usage_rows(lab, "claude-jsonl") == [initial]
    assert retained_sources(lab, initial["usage_id"]) == refs
    verification = lab.cli("state", "verify", "--backup", before_cut)
    assert verification.returncode == 0, verification.stderr
    assert json.loads(verification.stdout)["status"] == "verified"


def test_usage_import_checks_explicit_source_kind_and_keeps_bad_manifest_out_of_ledger(lab, tmp_path):
    caller = [codex_header(), codex_frontier(90, 10)]
    selected = write(tmp_path, "codex.jsonl", jsonl(caller))
    claude = write(tmp_path, "claude.jsonl", jsonl([claude_reply("one")]))
    root = tmp_path / "evidence"
    phase = manifest_phase(root, "phase", [caller_call("first")], caller=caller)
    attach_delegate(root, phase, "kimi", kimi_wire(0), mismatch_digest=True)
    manifest(root, phase)

    cli_reject(lab, "import", "--state-dir", lab.root)
    cli_reject(lab, "import", "--state-dir", lab.root, "--codex-rollout", selected, "--claude-session", claude)
    cli_reject(lab, "import", "--state-dir", lab.root, "--evidence-root", root, "--manifest", "input.json",
               "--codex-rollout", selected)
    import_manifest(lab, root)
    assert not usage_rows(lab, "kimi-wire")
    assert len(usage_rows(lab, "codex-rollout")) == 1


def wait_for_native_usage(lab, kind, count):
    end = time.monotonic() + 5
    while True:
        rows = usage_rows(lab, kind)
        if len(rows) >= count and all(row["state"] == "settled" for row in rows):
            return rows
        if time.monotonic() >= end:
            pytest.fail(f"expected {count} settled {kind} records, saw {[dict(row) for row in rows]!r}")
        time.sleep(0.03)


def test_kimi_terminal_collection_binds_two_same_text_turns_to_their_original_home(lab):
    first_prompt = (
        "Remember this verification code for later turns: CHANCERY_CEDAR_742. "
        "Reply only with CHANCERY_CEDAR_742. Do not use tools."
    )
    next_prompt = (
        "Reply only with the exact verification code I asked you to remember, "
        "followed by one space and the word AGAIN. No tools."
    )
    session = "session_ee2c2457-9b85-4e03-be30-2d3fad1cd8b0"
    substitutions = {"<SESSION:kimi-base:1>": session, next_prompt: first_prompt}
    lab.peers.plan("kimi", recorded_steps("kimi-new", workspace=lab.workspace, negotiate=True,
                                        substitutions=substitutions))
    resume = recorded_steps("kimi-followup", workspace=lab.workspace, substitutions=substitutions)
    [send] = [i for i, step in enumerate(resume) if step.get("recv", {}).get("method") == "session/prompt"]
    resume.insert(send + 1, {"gate": "second-original-ready"})
    plan_acp_resume(lab, "kimi", session, resume)

    home = lab.home / ".kimi-code"
    workspace = lab.workspace.resolve()
    workspace_key = f"wd_{workspace.name}_{sha(str(workspace).encode('utf-8'))[:12]}"
    folder = f"sessions/{workspace_key}/{session}"
    write(home, f"{folder}/state.json", {"id": session})
    wire = write(home, f"{folder}/agents/main/wire.jsonl", jsonl(kimi_wire(0, prompt=first_prompt)))
    # A same-ID, same-text source from a different home must not be borrowed.
    other_home = lab.home / "other-kimi-home"
    wrong = kimi_wire(0, prompt=first_prompt)
    wrong = json.loads(json.dumps(wrong))
    wrong[2]["usage"]["output"] = 200
    wrong[3]["event"]["usage"]["output"] = 200
    write(other_home, f"{folder}/state.json", {"id": session})
    write(other_home, f"{folder}/agents/main/wire.jsonl", jsonl(wrong + kimi_wire(1, prompt=first_prompt)))
    mcp = lab.serve(env={"KIMI_CODE_HOME": str(home), "KIMI_HOME": str(home)})

    first = mcp.dispatch("kimi", key="usage-first", instruction=first_prompt)
    initial = mcp.call("wait", task_id=first["task_id"], seconds=3)
    assert initial["prompt_terminal"] and initial["operation_id"] == first["operation_id"]
    first_row, = wait_for_native_usage(lab, "kimi-wire", 1)
    assert first_row["turn_id"] == initial["turn_id"]

    next_receipt = mcp.call("followup", task_id=first["task_id"], instruction=first_prompt,
                            request_key="usage-same-text")
    lab.peers.wait_gate("kimi", "second-original-ready", connection=2)
    with wire.open("ab") as stream:
        stream.write(jsonl(kimi_wire(1, prompt=first_prompt)))
    lab.peers.release("kimi", "second-original-ready", connection=2)
    latest = mcp.call("wait", task_id=first["task_id"], seconds=3)
    assert latest["prompt_terminal"] and latest["operation_id"] == next_receipt["operation_id"]
    rows = wait_for_native_usage(lab, "kimi-wire", 2)

    assert len(rows) == 2 and rows[0]["usage_id"] == first_row["usage_id"]
    assert [json.loads(row["native_unit_key"]) for row in rows] == [
        [0, "kimi-prompt-0", 3], [1, "kimi-prompt-1", 8],
    ]
    assert [(row["task_id"], row["operation_id"], row["turn_id"]) for row in rows] == [
        (first["task_id"], initial["operation_id"], initial["turn_id"]),
        (first["task_id"], latest["operation_id"], latest["turn_id"]),
    ]
    for row in rows:
        evidence = retained_sources(lab, row["usage_id"])
        for _, path, *_ in evidence:
            saved = (lab.root / "store" / path).read_bytes()
            assert b'"output":200' not in saved.replace(b" ", b"")

    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert len(lab.peers.received("kimi", connection=2, method="session/prompt")) == 1

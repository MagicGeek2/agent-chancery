"""Offline regressions for the independent usage review."""

from contextlib import contextmanager
from decimal import Decimal
import json
from pathlib import Path
import sqlite3

import chancery
import pytest

from chancery.state.generation import open_state
from chancery.usage import ledger
from chancery.state.modeb_usage import usage_stream
from chancery.usage.ledger import Importer
from chancery.usage.native import scan_native
from chancery.usage.pricing import Pricing, _scaled, aggregate
from chancery.usage.report import ledger_report
from chancery.usage.source import Batch
from test_b_cli import AT, LATER, frontier, header, invoke, lines, reply, write
from test_b_collector import rows, state  # noqa: F401
from test_b_manifest_evidence import BINDING, call, digest
from test_b_native import DSH_USAGE, FIXTURES, KIMI_USAGE, dsh_attempt, dsh_step, dsh_turn, kimi, kimi_step, kimi_usage, source


def _usage_review(lab, *args):
    env = {"PYTHONPATH": str(Path(chancery.__file__).parent.parent)}
    response = lab.cli("usage", *args, env=env)
    assert response.returncode == 0, response.stderr
    return json.loads(response.stdout)


def test_import_scope_rejects_members_outside_batch_and_releases_claim(state):
    batch = Batch("claude-jsonl", ("session",), "empty.jsonl", b"", [], 0)
    binding = {"provider": "claude-code", "caller_session_id": "session", "source": batch.source}
    scope = ledger.Scope(project=None, run=None, phase=None, binding=binding, roles={("absent",): "selected"})

    with pytest.raises(ValueError, match="Usage scope references a unit outside the selected source"):
        ledger.Importer(state).capture(batch.kind, batch.scope, lambda: (None, batch, [scope]))

    assert rows(state, "SELECT * FROM usage_ledger") == []
    stream = usage_stream("claude-code", batch.kind, batch.scope)
    with state.leases.try_acquire("host", f"usage:{stream}") as lease:
        assert lease is not None


def test_review_03_short_source_ending_at_nonsettlement_selects_old_member(lab):
    root = lab.cwd / "evidence"
    original = lines(header(), frontier(90, 10), {"type": "event_msg", "payload": {"type": "task_complete"}})
    short = write(root / "short.jsonl", original)
    long = original + lines(frontier(140, 10))
    write(root / "long.jsonl", long)
    write(root / "events.jsonl", lines({"type": "thread.started", "thread_id": "thread"}, {"type": "turn.completed"}))
    manifest = {"schema": "agent-chancery-usage-input-v1", "runs": [{"source_project": "sample", "run_id": "r",
                "kind": "daily", "phase": "phase", "events": "events.jsonl",
                "caller": [{"provider": "codex", "path": "long.jsonl", "baseline": "short.jsonl"}]}]}
    write(root / "input.json", json.dumps(manifest).encode())
    imports = [("--evidence-root", root, "--manifest", "input.json"), ("--codex-rollout", short)]
    roles = []
    for index, order in enumerate((imports, imports[::-1])):
        state_dir = lab.cwd / f"ledger-{index}"
        for args in order:
            receipt = _usage_review(lab, "import", "--state-dir", state_dir, *args)
            assert receipt["counts"]["unknown"] == 0
        report = _usage_review(lab, "report", "--state-dir", state_dir)
        assert report["totals"]["total_tokens"] == 150
        with sqlite3.connect(state_dir / "store/state.sqlite3") as db:
            roles.append(sorted([
                (info["run"] or "", tuple(info["baseline"]), tuple(info["selected"]))
                for (basis,) in db.execute("SELECT basis FROM usage_ledger WHERE kind='scope'")
                if (info := json.loads(basis)["evidence"])
            ]))
    from tests.contract.test_usage import unit_key

    original, added = unit_key((2,)), unit_key((4,))
    assert roles[0] == roles[1] == [("", (), (original,)), ("r", (original,), (added,))]


def test_review_07_dsh_attempt_id_and_line_number_stay_distinct_on_reimport(state):
    failed = dsh_attempt(finish="error", native_id=7, kind="assistant/attempt")
    retry = dsh_attempt(dict(DSH_USAGE, outputTokens=10, totalTokens=5622))
    body = source(dsh_turn(dsh_step("step/start"), failed, retry, dsh_step("step/end")))
    log, _, issues = scan_native("dsh-v4", body)
    turn, = log.turns
    assert not issues and len(turn.units) == 2
    first, second = turn.units
    assert first.key != second.key == (1, 1, 7)
    assert [unit.parts["total_tokens"] for unit in turn.units] == [5621, 5622]
    assert any("error" in problem.reason for problem in turn.problems)
    for name, outcome in (("original.jsonl", "inserted"), ("copy.jsonl", "duplicate")):
        log, through, _ = scan_native("dsh-v4", memoryview(body).tobytes())
        batch = Batch("dsh-v4", (log.session,), name, body, log.turns[0].units, through)
        importer = Importer(state)
        importer.capture(batch.kind, batch.scope, lambda: (None, batch, []))
        assert importer.receipt()[0][outcome] == 2
    assert len(rows(state, "SELECT * FROM usage_ledger")) == 2


def test_review_08_partial_components_and_terminal_reasons_are_preserved():
    kimi_counts = dict(KIMI_USAGE, inputCacheRead=None)
    del kimi_counts["inputCacheCreation"]
    turn, = kimi(kimi_usage(kimi_counts), kimi_step(kimi_counts),
                 {"type": "turn.ended", "turnId": 1, "reason": "cancelled"}).turns
    unit, = turn.units
    assert unit.raw_counts == kimi_counts
    assert unit.parts["uncached_input_tokens"] == 19321 and unit.parts["output_tokens"] == 68
    assert unit.parts.get("input_tokens") is None and unit.parts.get("total_tokens") is None
    assert any("cancelled" in problem.reason for problem in turn.problems)

    usages = [{key: value for key, value in DSH_USAGE.items() if key != "cacheWriteTokens"},
              dict(DSH_USAGE, cacheWriteTokens=None), dict(DSH_USAGE, cacheWriteTokens=0)]
    for usage in usages:
        log, _, _ = scan_native("dsh-v4", source(dsh_turn(dsh_step("step/start"), dsh_attempt(usage),
                                                        dsh_step("step/end"), reason="aborted")))
        turn, = log.turns
        unit, = turn.units
        assert unit.raw_counts == usage
        assert unit.parts["cache_write_tokens"] == usage.get("cacheWriteTokens")
        assert unit.parts["input_tokens"] == 5612 and unit.parts["output_tokens"] == 9
        assert unit.parts["total_tokens"] == 5621 and not turn.complete
        assert any("aborted" in problem.reason for problem in turn.problems)

    usage = dict(DSH_USAGE, cacheWriteTokens=None, totalTokens=5620)
    log, _, _ = scan_native("dsh-v4", source(dsh_turn(dsh_step("step/start"), dsh_attempt(usage), dsh_step("step/end"))))
    [unit] = log.turns[0].units
    assert unit.parts["total_tokens"] == 5620 and unit.parts["cache_write_tokens"] is None


def _manifest_phase(root, name, *events, caller=True):
    directory = root / name
    write(directory / "events.jsonl", lines({"type": "thread.started", "thread_id": "thread"},
                                          *events, {"type": "turn.completed"}))
    phase = {"source_project": "project", "run_id": "run", "phase": name,
             "kind": "daily", "path": name, "events": "events.jsonl"}
    if caller:
        write(directory / "caller.jsonl", lines(header(), frontier(90, 10)))
        phase["caller"] = [{"path": "caller.jsonl", "provider": "codex"}]
    return phase


def _manifest_args(lab, *phases, name="manifest.json"):
    lab.env["PYTHONPATH"] = str(Path(chancery.__file__).resolve().parent.parent)
    write(lab.cwd / name, json.dumps({"schema": "agent-chancery-usage-input-v1", "runs": phases}).encode())
    return "--evidence-root", lab.cwd, "--manifest", name


def _manifest_native(root, phase, provider, raw, *, sidecar=True, previous=False):
    directory = root / phase["path"]
    session = "session_00000000-0000-4000-8000-000000000001" if provider == "kimi" else json.loads(raw.splitlines()[0])["id"]
    task_path = "copies/task/"
    leaf = "wire.jsonl" if provider == "kimi" else "session.v4.jsonl"
    originals = [(task_path + leaf, raw)]
    if provider == "kimi" and sidecar:
        originals.append((task_path + "state.json", (FIXTURES / "kimi-state.json").read_bytes()))
    copies = []
    for path, data in originals:
        write(directory / path, data)
        copies.append({"path": path, "sha256": digest(data), "bytes": len(data)})
    prompt_hash = digest(b"Fixture usage round one.")
    binding = ({"mcp": BINDING, "native_turn_id": "fixture-turn-1"} if provider == "kimi"
               else {**BINDING, "native_turn": 1})
    data = {"sessions": [{"task_id": "task", "native_session_id": session, "copies": copies,
                          "prompt_bindings": [{**binding, "prompt_sha256": prompt_hash}],
                          "prior_prefix_verified": previous}]}
    write(directory / "native.json", json.dumps(data).encode())
    phase["native_reports"] = [{"provider": provider, "path": "native.json"}]


def _manifest_call(provider):
    return call("public-result", {"provider": provider, "task_id": "task"},
                {**BINDING, "provider": provider})


@pytest.mark.parametrize("selection", ["missing_file", "unselected", "empty_sessions"])
def test_review_04_manifest_missing_native_selection_remains_pending(lab, selection):
    phase = _manifest_phase(lab.cwd, "phase", _manifest_call("dsh"))
    if selection != "unselected":
        phase["native_reports"] = [{"provider": "dsh", "path": "native.json"}]
    if selection == "empty_sessions":
        write(lab.cwd / "phase" / "native.json", b'{"sessions": []}')
    selected = _manifest_args(lab, phase)
    manifest = invoke(lab, "report", *selected)
    assert manifest["totals"]["delegates_by_provider"]["dsh"]["total_tokens"] is None
    receipt = invoke(lab, "import", "--state-dir", lab.root, *selected)
    assert receipt["counts"]["unknown"] > 0
    ledger = invoke(lab, "report", "--state-dir", lab.root)
    assert ledger["totals"]["reported_settled_tokens"] == 100
    assert ledger["totals"]["total_tokens"] is None
    assert any(row["provider"] == "dsh" and row["scope"]["task_id"] == "task" and row["unknown_limits"]
               for row in ledger["pending"])


def test_review_06_late_terminal_proves_same_turn_without_adding_tokens(lab):
    raw = (FIXTURES / "kimi-new.wire.jsonl").read_bytes()
    early = _manifest_phase(lab.cwd, "early", _manifest_call("kimi"))
    late = _manifest_phase(lab.cwd, "late", _manifest_call("kimi"))
    _manifest_native(lab.cwd, early, "kimi", b"".join(raw.splitlines(keepends=True)[:5]))
    _manifest_native(lab.cwd, late, "kimi", raw, previous=True)
    selected = _manifest_args(lab, early, late)
    invoke(lab, "import", "--state-dir", lab.root, *selected)
    ledger = invoke(lab, "report", "--state-dir", lab.root, "--provider", "kimi")
    record, = ledger["records"]
    assert record["state"] == "settled"
    assert ledger["totals"]["total_tokens"] == 26045
    assert ledger["pending"] == []
    initial, finished = [phase["delegated_usage"][0] for phase in invoke(lab, "report", *selected)["runs"]]
    assert initial["reported_settled_tokens"] == 26045 and initial["total_tokens"] is None
    assert finished["reported_settled_tokens"] == finished["total_tokens"] == 0
    assert finished["original_frontier"]["new_usage_lines"] == []


@pytest.mark.parametrize("provider", ["dsh", "claude-code"])
def test_review_10_manifest_prices_partial_dsh_and_claude_replies(lab, provider):
    phase = _manifest_phase(lab.cwd, "phase", _manifest_call("dsh"), caller=False)
    write(lab.cwd / "phase" / "caller.jsonl", lines({**reply("one"), "sessionId": "thread"}))
    phase["caller"] = [{"provider": "claude-code", "path": "caller.jsonl"}]
    native = [json.loads(line) for line in (FIXTURES / "dsh-new.session.v4.jsonl").read_bytes().splitlines()]
    attempt, = [row["data"] for row in native if row["type"] == "assistant/message"]
    for usage in (attempt["usage"], attempt["stream"][0]["chunk"]["usage"]):
        del usage["cacheReadTokens"], usage["cacheWriteTokens"], usage["totalTokens"]
    _manifest_native(lab.cwd, phase, "dsh", lines(*native))
    run, = invoke(lab, "report", *_manifest_args(lab, phase))["runs"]
    if provider == "dsh":
        dsh, = run["delegated_usage"]
        assert dsh["reported_output_tokens"] == 9
        assert dsh["pricing"]["unpriced_records"] == 1
        settlement, = dsh["pricing"]["records"]
        assert settlement["cost_usd"] is None and settlement["unknown_limits"] and settlement["source_ref"]
    else:
        claude, = run["caller_usage"]
        price, = claude["pricing"]["records"]
        assert price["message_id"] == "one" and price["source_ref"]
        assert price["cost_usd"] == claude["pricing"]["cost_usd"]


def test_review_13_manifest_checks_caller_session_before_prefix(lab):
    early = _manifest_phase(lab.cwd, "early")
    rewritten = _manifest_phase(lab.cwd, "rewritten")
    wrong = _manifest_phase(lab.cwd, "wrong")
    write(lab.cwd / "rewritten" / "caller.jsonl", lines(header(), frontier(89, 11)))
    foreign = {**header(), "payload": {"id": "foreign"}}
    write(lab.cwd / "wrong" / "caller.jsonl", lines(foreign, frontier(99, 1)))
    runs = invoke(lab, "report", *_manifest_args(lab, early, rewritten, wrong))["runs"]
    prefix, identity = [phase["caller_usage"][0]["unknown_limits"][0] for phase in runs[1:]]
    assert "prefix" in prefix
    assert "thread" in identity and "prefix" not in identity


def test_review_14_manifest_missing_identity_keeps_unknown_request_counts(lab):
    phase = _manifest_phase(lab.cwd, "phase", _manifest_call("kimi"))
    _manifest_native(lab.cwd, phase, "kimi", (FIXTURES / "kimi-new.wire.jsonl").read_bytes(), sidecar=False)
    run, = invoke(lab, "report", *_manifest_args(lab, phase))["runs"]
    native, = run["delegated_usage"]
    assert native["unknown_limits"] == ["Kimi native session state copy is missing"]
    assert native["request_counts"] == dict.fromkeys((
        "native_persisted_attempt_settlements", "native_model_request_records", "complete_model_streams",
        "reported_usage_records", "http_sends", "http_accepts",
    ))


def report_code(lab):
    lab.env["PYTHONPATH"] = str(Path(chancery.__file__).resolve().parents[1])


def test_review_09_named_codex_report_uses_original_workspace(lab):
    report_code(lab)
    original = header()
    original["payload"]["cwd"] = str(lab.workspace)
    source = write(lab.cwd / "rollout.jsonl", lines(original, frontier(90, 10)))
    invoke(lab, "import", "--state-dir", lab.root, "--codex-rollout", source)
    report = invoke(lab, "report", "--state-dir", lab.root, "--project", lab.workspace)
    assert report["totals"]["total_tokens"] == 100
    assert report["records"][0]["project"] == str(lab.workspace)


def test_review_09_named_claude_projects_share_one_global_settlement(lab):
    report_code(lab)
    projects = [str(lab.workspace / name) for name in ("first", "second")]
    sources = [write(lab.cwd / f"fragment-{i}.jsonl", lines(reply("shared") | {"cwd": workspace}))
               for i, workspace in enumerate(projects)]
    invoke(lab, "import", "--state-dir", lab.root, "--claude-session", sources[0], "--claude-session", sources[1])
    for project in projects:
        report = invoke(lab, "report", "--state-dir", lab.root, "--project", project)
        assert report["totals"]["total_tokens"] == 32
    report = invoke(lab, "report", "--state-dir", lab.root)
    assert report["totals"]["total_tokens"] == 32 and len(report["records"]) == 1
    assert {p: group["total_tokens"] for p, group in report["groups"]["project"].items()} == dict.fromkeys(projects, 32)


def test_review_09_named_import_failure_only_affects_overlapping_dates(lab):
    report_code(lab)
    january = ("2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z")
    result = invoke(lab, "import", "--state-dir", lab.root, "--claude-session", "missing.jsonl",
                    "--since", january[0], "--until", january[1])
    assert result["counts"]["failed"] == 1
    source = write(lab.cwd / "covered.jsonl", lines(reply("later", output=12)))
    invoke(lab, "import", "--state-dir", lab.root, "--claude-session", source)
    result = invoke(lab, "report", "--state-dir", lab.root, "--since", AT, "--until", LATER)
    assert result["totals"]["total_tokens"] == 42 and result["pending"] == []
    result = invoke(lab, "report", "--state-dir", lab.root, "--since", january[1], "--until", AT)
    assert result["totals"]["total_tokens"] is None and len(result["pending"]) == 1


def test_review_11_pricing_requires_power_of_ten_and_preserves_decimal_cost(tmp_path):
    path = tmp_path / "prices.json"
    value = "1000000000000000000000000000001.693"
    rate = {"provider": "kimi", "model": "example", "billing_method": "api_equivalent",
            "route": "standard", "tier": "standard", "currency": "USD", "per_tokens": 3,
            "components": {"output_tokens": value}, "source": "example"}
    table = {"schema": "agent-chancery-price-table/v1", "version": "test-v1", "retrieved_on": "2026-11-14",
             "sources": {"example": "https://example.com/price"}, "rates": [rate]}
    for invalid in (3, 8, 0, True, 10.0, -10):
        rate["per_tokens"] = invalid
        path.write_text(json.dumps(table))
        with pytest.raises(ValueError, match="power of 10"):
            Pricing(path)
    for valid in (1, 10_000):
        rate["per_tokens"] = valid
        path.write_text(json.dumps(table))
        price = Pricing(path).price("kimi", "example", AT, {"output_tokens": valid}, rate)
        assert Decimal(price["cost_usd"]) == Decimal(value)
        assert Decimal(aggregate([price, price])["credits"]) == Decimal("50000000000000000000000000000084.650")
    tiny = Decimal("1e-1000100")
    assert _scaled(tiny, 10, 10) == tiny


def test_ledger_date_slice_queries_one_ledger_snapshot(lab):
    report_code(lab)
    early = [frontier(i, 0) | {"timestamp": "2026-01-01T00:00:00Z"} for i in range(1, 41)]
    later = [frontier(i, 0) for i in range(41, 61)]
    source = write(lab.cwd / "rollout.jsonl", lines(header(), *early, *later))
    invoke(lab, "import", "--state-dir", lab.root, "--codex-rollout", source)
    scope = {"since": "2026-11-13T01:00:00.000000Z", "until": None, "provider": None, "task_id": None, "project": None}
    queries = []
    with open_state(lab.root) as state:
        @contextmanager
        def snapshot():
            with state.read() as db:
                db.set_trace_callback(queries.append)
                yield db

        proxy = type("TracedState", (), {"read": staticmethod(snapshot), "store": state.store})
        result = ledger_report(proxy, Pricing(), scope)
        assert len(result["records"]) == 20 and result["totals"]["total_tokens"] == 20
        selections = [query for query in queries if "FROM usage_ledger" in query]
        assert len(selections) == 2
        statement = next(query for query in selections if "native_us BETWEEN" in query)
        with state.read() as db:
            plan = [row[-1] for row in db.execute("EXPLAIN QUERY PLAN " + statement)]
        assert any("SEARCH usage_ledger USING INDEX usage_recent_time" in step and "native_us>" in step for step in plan)


def test_review_06_late_terminal_cannot_rebind_the_original_turn(lab):
    raw = (FIXTURES / "kimi-new.wire.jsonl").read_bytes()
    early = _manifest_phase(lab.cwd, "earlier", _manifest_call("kimi"))
    _manifest_native(lab.cwd, early, "kimi", b"".join(raw.splitlines(keepends=True)[:5]))
    different = {**BINDING, "provider": "kimi", "operation_id": "foreign-operation", "turn_id": "foreign-turn"}
    late = _manifest_phase(lab.cwd, "later", call("different", {"task_id": "task", "provider": "kimi"}, different))
    _manifest_native(lab.cwd, late, "kimi", raw, previous=True)
    report = lab.cwd / "later" / "native.json"
    source = json.loads(report.read_bytes())
    source["sessions"][0]["prompt_bindings"][0]["mcp"] = different
    write(report, json.dumps(source).encode())
    selected = _manifest_args(lab, early, late)
    invoke(lab, "import", "--state-dir", lab.root, *selected)
    ledger = invoke(lab, "report", "--state-dir", lab.root, "--provider", "kimi")
    record, = ledger["records"]
    assert record["state"] == "partial" and record["total_tokens"] is None
    late_run = invoke(lab, "report", *selected)["runs"][1]
    late_scope, = late_run["delegated_usage"]
    assert "conflicting operation bindings" in late_scope["unknown_limits"][0]


def test_review_04_unselected_followup_on_retained_task_remains_pending(lab):
    earlier = _manifest_phase(lab.cwd, "earlier", _manifest_call("kimi"))
    _manifest_native(lab.cwd, earlier, "kimi", (FIXTURES / "kimi-new.wire.jsonl").read_bytes())
    followup = {**BINDING, "provider": "kimi", "operation_id": "next-operation", "turn_id": "next-turn"}
    later = _manifest_phase(lab.cwd, "later", call("followup", {"task_id": "task", "provider": "kimi"}, followup))
    selected = _manifest_args(lab, earlier, later)
    receipt = invoke(lab, "import", "--state-dir", lab.root, *selected)
    assert receipt["counts"]["unknown"] == 1
    ledger = invoke(lab, "report", "--state-dir", lab.root, "--provider", "kimi")
    assert ledger["totals"]["reported_settled_tokens"] == 26045
    assert ledger["totals"]["total_tokens"] is None
    missing, = ledger["pending"]
    assert missing.get("turn_id") is None
    assert missing["scope"]["operation_id"] == "next-operation"
    assert missing["scope"]["turn_id"] == "next-turn"
    report = invoke(lab, "report", *selected)
    unresolved, = report["runs"][1]["delegated_usage"]
    assert unresolved["operation_id"] == "next-operation" and unresolved["turn_id"] is None


def test_manifest_counts_both_selection_entries_from_original_calls(lab):
    mcp = lab.serve(client_name="codex-mcp-client")
    calls = []
    for name, arguments in (("info", {"section": "agents"}), ("list_delegates", {"requested_name": "Kimi Code"})):
        identifier = f"original-{name}"
        reply = mcp.request("tools/call", {"name": name, "arguments": arguments}, rpc_id=identifier)
        assert reply["id"] == identifier and reply["result"]["isError"] is False
        calls.append({"type": "item.completed", "item": {
            "id": identifier, "type": "mcp_tool_call", "server": "agent_chancery",
            "tool": name, "arguments": arguments, "result": reply["result"],
        }})
    other_server = {"type": "item.completed", "item": {**calls[-1]["item"], "id": "other-tool", "server": "other"}}
    phase = _manifest_phase(lab.cwd, "pick", *calls, other_server)
    report = invoke(lab, "report", *_manifest_args(lab, phase))
    [run] = report["runs"]
    assert run["call_summary"]["observed_calls"] == report["totals"]["observed_calls"] == 2
    assert report["projects"]["project"]["observed_calls"] == 2
    original = (lab.cwd / "pick/events.jsonl").read_bytes()
    assert [record["tool"] for record in run["calls"]] == ["info", "list_delegates"]
    for record, event in zip(run["calls"], calls, strict=True):
        start = record["byte_offset"]
        assert json.loads(original[start:start + record["byte_length"]]) == event
        assert record["provider"] is None and record["task_id"] is None
    assert run["delegated_usage"] == []
    assert mcp.close() == 0

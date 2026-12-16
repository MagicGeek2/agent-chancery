"""Large usage batches and atomic publication on disposable Mode B stores."""

from contextlib import contextmanager
import json

import pytest

from chancery.state.generation import open_state
from chancery.state.modeb_store import ModeBState
from chancery.usage.callers import codex
from chancery.usage.ledger import Importer, Scope
from chancery.usage import modeb
from chancery.usage.source import canonical
from tests.contract.test_usage import codex_frontier, codex_header
from tests.unit.test_b_collector import Source, report, rows, scan, state  # noqa: F401


def _jsonl(records):
    return b"".join(canonical(row).encode() + b"\n" for row in records)


def _kimi_turns(state, tmp_path, count):
    source = Source(state, tmp_path)
    metadata, environment, prompt, begin, usage, step, stopped, completed = (
        json.loads(line) for line in source.initial.splitlines()
    )
    records = [metadata, environment]
    for index in range(4):
        prompt_id, turn_id = f"fixture-prompt-{index}", f"fixture-turn-{index}"
        instruction = f"Fixture instruction {index}."
        source.operation(instruction)
        records.append(dict(prompt, input=[{"type": "text", "text": instruction}], promptId=prompt_id, turnId=turn_id))
        steps = []
        for seq in range(index, count, 4):
            counts = {**usage["usage"], "output": seq + 1}
            records.extend([begin, dict(usage, usage=counts), dict(step, event={**step["event"], "usage": counts})])
            steps.append({"step": seq + 1, "model": "synthetic"})
        records.extend([dict(stopped, turnId=turn_id, modelSteps=steps), dict(completed, promptId=prompt_id)])
    source.path.write_bytes(_jsonl(records))
    return source


@pytest.mark.parametrize("count", [162, 2048])
def test_kimi_natural_collection_and_report_freshness(state, tmp_path, count):
    source = _kimi_turns(state, tmp_path, count)
    scan(state)
    ledger = report(state, source.task)
    assert len(ledger["records"]) == count
    assert ledger["totals"]["accounting_status"] == "complete"
    assert ledger["totals"]["total_tokens"] == 25977 * count + count * (count + 1) // 2
    assert not ledger["pending"]
    assert all(record["source_refs"][0]["ranges"] for record in ledger["records"])
    assert rows(state, "SELECT count(*) AS count FROM usage_ledger WHERE kind='scan' AND state='settled'") == [
        {"count": 4},
    ]


def test_named_caller_scope_and_units_publish_atomically(tmp_path, monkeypatch):
    root = tmp_path / "chancery"
    source = _jsonl([codex_header(), *[codex_frontier(i, 0) for i in range(1, 130)]])
    batch = codex(source, "caller.jsonl")
    binding = {"provider": "codex", "caller_session_id": batch.scope[0], **batch.original()}
    window = Scope(project=None, run=None, phase=None, binding=binding,
                   roles={unit.key: "selected" for unit in batch.units})

    def ingest(state):
        return Importer(state).capture(batch.kind, batch.scope, lambda: (None, batch, [window]))

    def fail_scope(*args, **kwargs):
        raise RuntimeError("interrupted before scope publication")

    with open_state(root) as state, monkeypatch.context() as patch:
        patch.setattr("chancery.state.modeb_usage.ModeBUsage.put_scope", fail_scope)
        with pytest.raises(RuntimeError, match="interrupted before scope publication"):
            ingest(state)
        assert not rows(state, "SELECT id FROM usage_ledger")
    with open_state(root) as state:
        ingest(state)
        [scope] = rows(state, "SELECT basis FROM usage_ledger WHERE kind='scope'")
        assert len(json.loads(scope["basis"])["evidence"]["selected"]) == 129
        assert report(state)["totals"]["total_tokens"] == 129


@pytest.mark.parametrize("interrupt", [False, True], ids=["other-writer", "restart"])
def test_each_bound_round_is_an_atomic_barrier_and_releases_the_writer(tmp_path, monkeypatch, interrupt):
    root = tmp_path / "chancery"
    with open_state(root) as state, open_state(root) as other:
        source = _kimi_turns(state, tmp_path, 16)
        write = ModeBState.write
        committed = []
        bind = modeb._bound_ranges
        verified = []

        def verify_before_write(*args):
            with write(other, timeout=0) as tx:
                tx.put_meta("collector", "config", {"v": 1, "enabled": True, "interval_us": 250_000})
            verified.append(args[0].turn_id)
            return bind(*args)

        @contextmanager
        def observe(writer, **kwargs):
            with write(writer, **kwargs) as tx:
                yield tx
            if writer is not state:
                return
            with write(other, timeout=0) as tx:
                count = tx._db.execute("SELECT count(*) FROM usage_ledger WHERE kind='scan' AND state='settled'").fetchone()[0]
                tx.put_meta("collector", "config", {"v": 1, "enabled": True, "interval_us": count})
            ledger = report(other, source.task)
            assert len(ledger["records"]) == count * 4
            assert all(unit["state"] == "settled" and unit["source_refs"][0]["ranges"] for unit in ledger["records"])
            committed.append(ledger["records"])
            if interrupt:
                raise RuntimeError("fixture interrupted after the first original round committed")

        with monkeypatch.context() as patch:
            patch.setattr(ModeBState, "write", observe)
            patch.setattr(modeb, "_bound_ranges", verify_before_write)
            if interrupt:
                with pytest.raises(RuntimeError, match="interrupted after the first original round"):
                    scan(state)
            else:
                scan(state)
        assert [len(records) for records in committed] == ([4] if interrupt else [4, 8, 12, 16])
        assert len(verified) == len(committed) and len(set(verified)) == len(verified)
    with open_state(root) as restarted:
        scan(restarted)
        final = report(restarted, source.task)
        assert final["totals"]["accounting_status"] == "complete" and len(final["records"]) == 16
        assert final["records"][:4] == committed[0]


def test_all_corroboration_for_one_unit_publishes_together(state, monkeypatch):
    original = codex_frontier(90, 10)
    cumulative = original["payload"]["info"]["total_token_usage"]
    duplicates = [{"type": "token_usage_record", "payload": {"session_id": "caller", "total_token_usage": cumulative}}
                  for _ in range(71)]
    body = _jsonl([codex_header("caller"), original, *duplicates])
    batch = codex(body, "caller.jsonl")
    [unit] = batch.units
    assert len(unit.lines) == len(duplicates) + 1
    write = ModeBState.write
    visible = []

    @contextmanager
    def observe(writer, **kwargs):
        with write(writer, **kwargs) as tx:
            yield tx
        visible.append(report(writer)["records"])

    with monkeypatch.context() as patch:
        patch.setattr(ModeBState, "write", observe)
        Importer(state).capture(batch.kind, batch.scope, lambda: batch, caller_selection={})
    [records] = visible
    [record] = records
    assert record["total_tokens"] == 100
    assert sum(len(source["ranges"]) for source in record["source_refs"]) == len(unit.lines)


def test_usage_scan_yields_after_a_bounded_slice(state, tmp_path):
    source = Source(state, tmp_path)
    for number in range(33):
        source.operation(f"Offline turn {number}")
    with open_state(state.root) as other:
        delay = scan(state)
        assert delay is not None
        with other.write(timeout=0) as tx:
            tx.put_meta("collector", "config", {"v": 1, "enabled": True, "interval_us": 250_000})
        assert rows(other, "SELECT revision,count(*) AS count FROM usage_ledger GROUP BY revision ORDER BY revision") == [
            {"revision": 0, "count": 1}, {"revision": 1, "count": 32},
        ]
    scan(state)
    assert rows(state, "SELECT revision,count(*) AS count FROM usage_ledger GROUP BY revision") == [
        {"revision": 1, "count": 33},
    ]

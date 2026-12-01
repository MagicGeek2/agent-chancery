import json

import pytest

from chancery.common import fingerprint
from chancery.state import StateError
from chancery.state import write_batches as batches
from chancery.tasks import codex_evidence as evidence


def test_binding_budget_counts_utf8_bytes_and_stops_adding_after_fifty_ms(monkeypatch):
    clock = iter((1.0, 1.049, 1.05))
    monkeypatch.setattr(batches, "monotonic", lambda: next(clock))
    budget = batches.WriteBudget()
    size = batches.encoded_size("界" * 100, b"x", None, 12)
    assert size == 301
    assert budget.add(1, size)
    assert budget.add(1, size)
    assert not budget.add(1, size)
    assert (budget.rows, budget.size) == (2, 602)


def test_binding_budget_never_writes_an_oversized_first_item():
    payload = b"x" * batches.MAX_BYTES
    oversized = ("op", "turn", "native_record_bound", payload, "hash", 1, None)
    budget = batches.WriteBudget()
    assert evidence._link_batch_size([oversized]) == 0
    with pytest.raises(StateError, match="exceeds the write slice budget"):
        evidence.binding_batch(None, {}, [oversized], 0, budget)
    assert (budget.rows, budget.size) == (0, 0)
    assert evidence._link_batch_size([("op", "turn", "native_record_bound", b"", "hash", 1, None)] * 65) == 64


def test_large_derived_link_keeps_original_witnesses_and_hash():
    declarations = [
        {"item_type": "agentMessage" if i % 2 == 0 else "fileChange",
         "native_record_ref": {"event_id": i, "bytes": 500, "sha256": "1" * 64}}
        for i in range(2048)
    ]
    fact = {"thread_id": "thread", "native_turn_id": "turn", "declarations": declarations}
    assert json.loads(evidence._encode_link({**fact, "declarations": declarations[:2]})) == {
        **fact, "declarations": declarations[:2],
    }
    compact = evidence._encode_link(fact)
    assert len(compact) + evidence._LINK_BIND_BYTES <= batches.MAX_BYTES
    assert json.loads(compact) == {
        "declarations": declarations[:2],
        "declarations_sha256": fingerprint(declarations),
        "declaration_count": len(declarations),
    }

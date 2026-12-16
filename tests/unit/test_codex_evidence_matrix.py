"""Stage 6 offline probe through the driver, controller and durable readers.

Run every combination with CHANCERY_EVIDENCE_MATRIX=1 python -m pytest
tests/unit/test_codex_evidence_matrix.py.
"""

import json
import os
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from dataclasses import dataclass
from functools import cache
from itertools import product
from pathlib import Path

import pytest

from chancery.native import encode
from chancery.native.codex.callbacks import decode_callback
from chancery.native.codex.connection import Packet
from chancery.native.codex.wire_shape import protected_payload_unrecognized
from chancery.permissions.modeb import CallbackCapture, read_permission
from chancery.state.generation import open_state
from chancery.state.modeb_projection import TurnProjection
from chancery.state.modeb_store import AdmissionKey, ModeBError, NativeBinding, ReserveRequest
from chancery.tasks.codex import CodexBinding
from chancery.tasks.modeb import ModeBTaskService
from chancery.tasks.modeb_controller import ModeBController, _CodexModeB
from tests.unit.test_modeb_provider import _reserve_and_bind


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/native/codex-v024/frames.jsonl"
TASK = "offline-task"
THREAD = "00000000-0000-4000-8000-000000000001"
A, B = "original-native-turn", "next-native-turn"
FILE = {"id": "f", "type": "fileChange", "status": "completed",
        "changes": [{"path": "example.txt", "kind": {"type": "update", "move_path": None}, "diff": "+example"}]}
AGENT = {"id": "a", "type": "agentMessage", "phase": "commentary", "text": "offline commentary"}
ITEMS = [FILE, AGENT]
SWAPPED = [FILE | {"id": "a"}, AGENT | {"id": "f"}]
TEXT = {A: "offline first answer", B: "offline second answer"}
METHODS = {"a": "item/agentMessage/delta", "f": "item/fileChange/patchUpdated"}
KINDS = {"a": "agentMessage", "f": "fileChange"}
SLOTS = ("thread_read", "before_page", "between_pages", "after_catalog", "after_answer")
CUTS = ("before_answer", "after_answer")
READ_ONLY = {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}


@dataclass(frozen=True)
class Sources:
    label: str
    start: tuple = ()
    terminal: tuple = ()
    answer_page: str | None = None
    first: tuple = ()
    second: tuple = ()
    catalog_conflict: bool = False
    reverse_conflict: bool = False


SOURCES = (
    Sources("none"),
    Sources("start", start=tuple(ITEMS)),
    Sources("terminal", terminal=tuple(ITEMS)),
    Sources("writer_early_page", answer_page="early"),
    Sources("writer_final_page", answer_page="final"),
    Sources("valid_catalog", first=tuple(ITEMS)),
    Sources("invalid_catalog", first=tuple(ITEMS), second=tuple(SWAPPED), catalog_conflict=True),
    Sources("invalid_catalog_reverse", first=tuple(SWAPPED), second=tuple(ITEMS),
            catalog_conflict=True, reverse_conflict=True),
    Sources("independent_conflict", start=tuple(ITEMS), first=tuple(SWAPPED)),
    Sources("independent_agreement", start=tuple(ITEMS), first=tuple(ITEMS)),
    Sources("proved_and_rejected", start=tuple(ITEMS), first=tuple(SWAPPED), second=tuple(ITEMS),
            catalog_conflict=True),
)


def update(kind, item_id, turn=A):
    params = {"threadId": THREAD, "turnId": turn, "itemId": item_id}
    params |= {"delta": "++"} if kind == "a" else {"changes": FILE["changes"]}
    return {"method": METHODS[kind], "params": params}


UPDATES = {
    "a": [update("a", "a"), update("a", "a"), update("a", "f")],
    "f": [update("f", "f"), update("f", "f"), update("f", "a")],
    "controls": [update("a", "missing"), update("f", "missing")],
    "unbound": [update("f", "f", "unbound-native-turn")],
}


def final_item(turn):
    return {"id": f"answer-{turn}", "type": "agentMessage", "phase": "final_answer", "text": TEXT[turn]}


def native_turn(ident, items=(), status="completed"):
    return {"id": ident, "rootTurnId": ident, "items": list(items),
            "itemsView": "summary" if items else "notLoaded", "status": status, "error": None,
            "startedAt": 100, "completedAt": None if status == "inProgress" else 102,
            "durationMs": None if status == "inProgress" else 2000}


def terminal(turn, *, thread=THREAD):
    return {"method": "turn/completed", "params": {"threadId": thread, "turn": turn}}


def oracle(sources, frame):
    """Resolve admissible fixture facts as a set. No driver calls, positions or cuts."""
    params = frame["params"]
    if params["threadId"] != THREAD or params["turnId"] != A:
        return {"verdict": "none", "candidates": []}
    claims = list(sources.start) + list(sources.terminal)
    if sources.answer_page is not None:
        claims.extend(ITEMS)
    if not sources.catalog_conflict:
        claims.extend(sources.first)
        claims.extend(sources.second)
    candidates = sorted({item["type"] for item in claims if item["id"] == params["itemId"]})
    required = next(KINDS[kind] for kind, method in METHODS.items() if method == frame["method"])
    if len(candidates) > 1:
        verdict = "multiple"
    elif candidates == [required]:
        verdict = "unique"
    else:
        verdict = "none"
    return {"verdict": verdict, "candidates": candidates}


@cache
def native_fixture(name):
    with FIXTURES.open(encoding="utf-8") as source:
        return next(row["frame"] for line in source if (row := json.loads(line))["name"] == name)


def approval_inputs(kind):
    name = "command-request" if kind == "command" else "file-request"
    callback = deepcopy(native_fixture(name))
    callback["id"] = "approval-rpc"
    params = callback["params"]
    params.update(threadId=THREAD, turnId=A, itemId=FILE["id"])
    if kind == "command":
        params.update(cwd=".", command="offline approval candidate", commandActions=[],
                      reason="offline synthetic reason")
    else:
        params.update(reason="offline synthetic reason", grantRoot=None)
    return callback


@contextmanager
def bound_driver(store, directory, thread=THREAD, turn=A, suffix=A, *, bind=True):
    """Use real admission, leases, controller, wire receiver and SQLite commits."""
    service = ModeBTaskService(store, {})
    key = AdmissionKey("codex", "dispatch", suffix, sha256(suffix.encode()).hexdigest(), 2)
    op = store.admission_store.reserve(ReserveRequest(key, str(directory), "test", "prompt")).ref
    with store.leases.try_claim(op.task_id, service.instance_id) as claim, store.leases.try_acquire(
            "task", op.task_id, claim=claim) as lease:
        with store.write(task=op) as tx:
            owner = tx.claim_owner(op.task_id, 0, lease=lease)
        ctrl = ModeBController(service, op, str(directory), lease, claim, owner)
        home = str(directory / "codex")
        driver = ctrl.native = _CodexModeB(ctrl, home=home)
        native = NativeBinding(home, thread, ctrl.connection, ctrl.epoch, 1, turn,
                               client_user_message_id="original-user")
        ctrl._start_config = {"effective": {}}
        projected = ctrl._bind(op, native, ctrl._start_config)
        ref = projected.ref
        binding = CodexBinding(op.task_id, op.operation_id, ref.turn_id)
        driver._initialized = driver._writer = True
        driver._task = binding
        driver.thread_id = thread
        if bind:
            driver._bind_turn(binding, "original-user", turn, "turn/start", {}, from_start=True)
        try:
            yield ctrl, driver, binding
        finally:
            ctrl._acp_answer.close()
            service.close()


def receive(driver, seq, frame):
    raw = encode(frame)
    driver._handle_receive(Packet(message=frame, raw=raw, size=len(raw), receive_seq=seq))


def deliver_answer(driver, source, seq, turn=A):
    # Simulate only the transport responses. The driver's normal page validation,
    # answer attribution and controller publication remain active.
    groups = ([ITEMS, [final_item(A)]] if source.answer_page == "early" else
              [[*ITEMS, final_item(A)]] if source.answer_page else [[final_item(A)]])
    read = driver._answer_reads[turn]
    def request(current, method, params):
        assert current is read and method == "thread/items/list" and params["cursor"] == "last"
    driver._request_item_rpc = request
    for i, group in enumerate(groups):
        response = {"result": {"data": [{"turnId": turn, "item": item} for item in group],
                               "nextCursor": "last" if i+1 < len(groups) else None}}
        read.response = response, {"seq": seq+i, "method": "thread/items/list",
                                   "sha256": sha256(encode(response)).hexdigest()}
        driver._advance_answer()
    return seq+len(groups)


def receipts(store, ref):
    from chancery.tasks.codex_projection import CodexModeBProjection
    page = CodexModeBProjection(store).result(ref.task_id, "diagnostics", turn_id=ref.turn_id)
    assert page["eof"]
    return json.loads(page["text"])["item_evidence"]


def test_internal_codex_observation_preserves_other_progress(tmp_path):
    with open_state(tmp_path / "state") as store, bound_driver(store, tmp_path) as (ctrl, driver, binding):
        projection = ctrl._turns[binding.operation_id]
        projection.progress["stage"] = {"codex_observation": {}, "native_answer": {"pending": True}}
        projection.barrier()
        head = ctrl.service.status(None, binding.task_id)
        assert head["progress"]["stage"] == {"native_answer": {"pending": True}}


def run_case(directory, source, cut, a_slot, f_slot, unbound_slot=None):
    root = directory / "state"
    with open_state(root) as store, bound_driver(store, directory) as (ctrl, driver, binding):
        ref = ctrl.current
        receive(driver, 1, {"method": "turn/started", "params": {
            "threadId": THREAD, "turn": native_turn(A, source.start, "inProgress")}})
        receive(driver, 2, terminal(native_turn(A, source.terminal)))
        seq = 3
        if cut == "after_answer":
            seq = deliver_answer(driver, source, seq)
        with open_state(root) as reopened:
            before = ctrl.service.status(None, ref.task_id)
            assert before["turn_id"] == ref.turn_id and before["final"] == (cut == "after_answer")
            # Rehydrate the receive projection under the same live writer lease.
            projection = ctrl._turns[ref.operation_id] = TurnProjection(reopened, ref, ctrl.original)
            arrivals = []
            def arrive(position):
                nonlocal seq
                for slot, key in ((a_slot, "a"), (f_slot, "f"), ("before_page", "controls"),
                                  (unbound_slot, "unbound")):
                    if position == slot:
                        for frame in UPDATES[key]:
                            arrivals.append((seq, frame))
                            receive(driver, seq, frame)
                            seq += 1
            def page(method, params, *args, **kwargs):
                nonlocal seq
                assert method == "thread/turns/list" and params["threadId"] == THREAD
                last = bool(params.get("cursor"))
                arrive("between_pages" if last else "before_page")
                seq += 1
                return {"data": [native_turn(A, source.second if last else source.first)],
                        "nextCursor": None if last else "last"}, {"seq": seq-1}
            driver._call = page
            arrive("thread_read")
            assert driver.recover_turn(binding, "original-user", A, saved_terminal=True,
                                       answer_pending=cut == "before_answer") == A
            assert bool(driver.recovery_error) == source.catalog_conflict
            arrive("after_catalog")
            if cut == "before_answer":
                seq = deliver_answer(driver, source, seq)
            arrive("after_answer")
            projection.barrier()
            assert len(arrivals) == 8 + int(unbound_slot is not None)
            expected = [{"sequence": n, "item_sha256": sha256(f["params"]["itemId"].encode()).hexdigest(),
                         **oracle(source, f)} for n, f in arrivals if f["params"]["turnId"] == A]
            assert receipts(store, ref) == expected
            assert store.read_answer_page(ref).text == TEXT[A]
            assert ctrl.service.status(None, ref.task_id)["terminal_basis"] == before["terminal_basis"]
            assert store.admission_store.capacity().active == 0


def capture_for(ref, native, kind, seq):
    frame = approval_inputs(kind)
    frame["params"].update(threadId=native.session_id, turnId=native.native_turn_id)
    changes = FILE["changes"] if kind == "file" else None
    callback = decode_callback(frame["method"], frame["params"], changes)
    return CallbackCapture(ref, native, seq, encode(frame), frame, "workspace",
                           codex=callback, file_changes=changes)


def run_approval(directory, kind, placement, arrivals):
    from dataclasses import replace

    root = directory / "state"
    with open_state(root) as store:
        ref, native, lease, claim = _reserve_and_bind(store, "codex", suffix=A, native_turn_id=A)
        with claim, lease:
            capture = capture_for(ref, native, kind, 1 if placement == "early" else 3)
            with store.write(task=ref) as tx:
                review = capture.record(tx)
            if arrivals == 2:
                with store.write(task=ref) as tx:
                    assert capture.record(tx) == review
            if placement == "historical":
                with open_state(root) as reopened, reopened.read() as db:
                    text, saved, _, _ = read_permission(db, reopened.store, ref, capture.request_id)
                    assert saved == review and json.loads(text)["file_changes"] == FILE["changes"]
            rejected = []
            if placement != "regular":
                for variant, bad in (
                    ("missing_capture_ref", replace(review, source_sha="")),
                    ("null_capture_ref", replace(review, source_sha="0"*64)),
                    ("copy_with_sequence", replace(review, generation=review.generation+1)),
                    ("wrong_capture_ref", replace(review, review_sha="a"*64)),
                ):
                    with pytest.raises((ValueError, ModeBError)):
                        with store.write(task=ref) as tx:
                            tx.begin_reply(bad, encode({"id": capture.frame["id"], "result": {"decision": "decline"}}), lease=lease)
                    rejected.append({"variant": variant, "observed_accept": False, "expected_accept": False})
            with store.write(task=ref) as tx:
                reply = tx.begin_reply(review, encode({"id": capture.frame["id"], "result": {"decision": "decline"}}), lease=lease)
                assert reply.ref == ref
            return [{"variant": "valid", "observed_accept": True, "expected_accept": True}, *rejected]


def generated_cases():
    for index, (source, cut, a_slot, f_slot) in enumerate(product(SOURCES, CUTS, SLOTS, SLOTS), 1):
        yield f"I{index:03}", source, cut, a_slot, f_slot, None
    for index, (cut, slot) in enumerate(product(CUTS, SLOTS), 1):
        yield f"U{index:02}", SOURCES[1], cut, "after_answer", "after_answer", slot


def matrix_parameters():
    full = os.environ.get("CHANCERY_EVIDENCE_MATRIX") == "1"
    reproduced = {"I176", "I200", "I201", "I225", "I226", "I251", "I275", "I304", "I354", "I401", "I504"}
    for case, source, cut, a_slot, f_slot, unbound_slot in generated_cases():
        # In the default suite cover every source and reopen point, rotate both
        # update windows, and keep the cases named in the R6 root-cause report.
        slot = (SOURCES.index(source) + CUTS.index(cut)) % len(SLOTS)
        selected = (a_slot, f_slot) == (SLOTS[slot], SLOTS[-1 - slot])
        if full or case in reproduced or unbound_slot is not None or selected:
            yield pytest.param(source, cut, a_slot, f_slot, unbound_slot, id=case)


@pytest.mark.parametrize("source,cut,a_slot,f_slot,unbound_slot", list(matrix_parameters()))
def test_item_evidence_matrix(tmp_path, source, cut, a_slot, f_slot, unbound_slot):
    run_case(tmp_path, source, cut, a_slot, f_slot, unbound_slot)


@pytest.mark.parametrize("kind,placement,arrivals", [
    pytest.param(kind, placement, arrivals, id=f"C{index:02}")
    for index, ((kind, placement), arrivals) in enumerate(product(
        (("command", "regular"), ("command", "early"), ("file", "regular"), ("file", "historical")),
        (1, 2),
    ), 1)
])
def test_approval_evidence_matrix(tmp_path, kind, placement, arrivals):
    variants = run_approval(tmp_path, kind, placement, arrivals)
    expected_variants = ["valid"]
    if placement in {"early", "historical"}:
        expected_variants.extend(["missing_capture_ref", "null_capture_ref", "copy_with_sequence", "wrong_capture_ref"])
    assert [variant["variant"] for variant in variants] == expected_variants
    for variant in variants:
        assert variant["observed_accept"] == variant["expected_accept"], variant


def terminal_order_inputs(proof_first):
    proof = deepcopy(native_fixture("turn-completed"))
    thread = proof["params"]["threadId"]
    turn = proof["params"]["turn"]
    agent = native_fixture("commentary-completed")["params"]["item"] | {"id": "item-a"}
    file = native_fixture("file-item-started")["params"]["item"] | {"id": "item-f"}
    turn.update(itemsView="summary", items=[agent, file])
    assert not protected_payload_unrecognized(proof["method"], proof["params"])

    base = {"threadId": thread, "turnId": turn["id"]}
    delta = {"method": "item/agentMessage/delta", "params": base | {"itemId": agent["id"], "delta": "-"}}
    patch_update = {
        "method": "item/fileChange/patchUpdated",
        "params": base | {"itemId": file["id"], "changes": file["changes"]},
    }
    unknown = {"method": patch_update["method"], "params": patch_update["params"] | {"itemId": "unseen"}}
    updates = [delta, delta, patch_update, patch_update, unknown]
    schedule = [proof, *updates] if proof_first else [*updates, proof]

    types = {item["id"]: item["type"] for item in turn["items"]}
    expected = []
    for frame in updates:
        required = "agentMessage" if frame["method"] == delta["method"] else "fileChange"
        expected.append(types.get(frame["params"]["itemId"]) == required)
    return proof, schedule, expected


@pytest.mark.parametrize("proof_first", [pytest.param(False, id="T01"), pytest.param(True, id="T02")])
def test_late_terminal_order(tmp_path, proof_first):
    proof, schedule, expected = terminal_order_inputs(proof_first)
    thread, turn = proof["params"]["threadId"], proof["params"]["turn"]["id"]
    with open_state(tmp_path / "state") as store, bound_driver(store, tmp_path, thread, turn) as (ctrl, driver, _):
        ref = ctrl.current
        for seq, frame in enumerate(schedule, 1):
            receive(driver, seq, frame)
        deliver_answer(driver, SOURCES[0], len(schedule)+1, turn)
        head = ctrl.service.status(None, ref.task_id)
        assert head["terminal_basis"]["sequence"] == (1 if proof_first else len(schedule))
        assert store.read_answer_page(ref).text == TEXT[A]
        observed = receipts(store, ref)
        assert [row["sequence"] for row in observed] == [n for n,f in enumerate(schedule, 1) if f != proof]
        assert [row["verdict"] == "unique" for row in observed] == expected


def test_live_status_reads_do_not_mutate_shared_codex_observation_stage(tmp_path):
    proof, schedule, expected = terminal_order_inputs(False)
    updates = [frame for frame in schedule if frame != proof]
    thread, turn = proof["params"]["threadId"], proof["params"]["turn"]["id"]
    with open_state(tmp_path / "state") as store, bound_driver(store, tmp_path, thread, turn) as (ctrl, driver, _):
        ref = ctrl.current
        projection = ctrl._turns[ref.operation_id]
        for seq, frame in enumerate(updates, 1):
            receive(driver, seq, frame)
        projection.progress.setdefault("stage", {}).setdefault("codex_observation", {})["overflow"] = {"dropped": 1}
        projection.publish_live()
        ctrl.service._controllers[ref.task_id] = ctrl
        try:
            first = ctrl.service.status(None, ref.task_id)
            second = ctrl.service.status(None, ref.task_id)
        finally:
            ctrl.service._controllers.pop(ref.task_id, None)
        assert first["progress"]["source"] == "live" and second["progress"]["source"] == "live"
        assert "stage" not in first["progress"] and "stage" not in second["progress"]
        assert first["progress"]["native_frame_overflow"] == {"dropped": 1}
        assert second["progress"]["native_frame_overflow"] == {"dropped": 1}
        receive(driver, len(updates) + 1, proof)
        deliver_answer(driver, SOURCES[0], len(updates) + 2, turn)
        observed = receipts(store, ref)
        assert [row["sequence"] for row in observed] == list(range(1, len(updates) + 1))
        assert [row["verdict"] == "unique" for row in observed] == expected

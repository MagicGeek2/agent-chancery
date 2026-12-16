"""Build historical task fixtures through the current admission and turn APIs."""

from hashlib import sha256
from uuid import uuid4
from json import dumps

from chancery.state.modeb_store import (
    AdmissionKey, NativeBinding, ReserveRequest, TerminalEvidence, WriteEvidence, prepare_answer,
)


def recorded_task(store, name, provider="kimi", *, workspace="workspace", caller=None, selection=None,
                  startup=None, terminal=None, answer=None, config=None, diagnostic=None, bind=True):
    key = AdmissionKey(provider, "dispatch", name, sha256(name.encode()).hexdigest(), 2)
    reservation = store.admission_store.reserve(ReserveRequest(
        key, str(workspace), "project", "prompt", caller=caller, selection=selection or {}, startup=startup or {},
    ))
    op = reservation.ref
    if not bind:
        return op
    with store.leases.try_acquire("task", op.task_id, owner_id="fixture") as lease:
        with store.write(task=op) as tx:
            owner = tx.claim_owner(op.task_id, 0, lease=lease)
            native = NativeBinding("home", str(uuid4()), str(uuid4()), owner.epoch, 1, name)
            action = tx.begin_action(op, "prompt", "prompt", key.fingerprint, lease=lease, intent={})
            armed = tx.arm(action, lease=lease)
            assert armed.may_send
            tx.record_write(armed.action, WriteEvidence("sent", bytes_written=20, basis="native_transport"), lease=lease)
            ref = tx.bind_turn(op, native, config or {}, lease=lease)
            if diagnostic:
                tx._db.execute("UPDATE operation SET facts=json_set(facts,'$.diagnostic',json(?)) "
                               "WHERE operation_id=?", (dumps(diagnostic), op.operation_id))
            if terminal:
                evidence = TerminalEvidence(terminal, native, {"source": "native", "reason": terminal},
                                            reservation.accepted_us + 12_000_000)
                tx.record_terminal(ref, evidence, outcome="succeeded" if terminal == "completed" else "failed",
                                   answer=prepare_answer(answer) if answer is not None else None)
            elif answer:
                tx.publish_answer(ref, answer, final=False)
    return ref

"""Measure eight-page answer recovery over one virtual hour through MCP stdio."""

from collections import Counter
from contextlib import closing, redirect_stdout
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from time import monotonic, time

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

from conftest import Lab
from chancery.state.generation import checkpoint
from peers import codex_frames as frames
from tests.contract.mcp_cases import accepted, db_read, eventually, pages
from tests.state_write_meter import WRITE_HOLD_LIMIT_NS
from tests.unit.codex_service_cases import (
    child_probe,
    serve_codex,
    terminal_frame,
    wait_for_codex_retirement,
)

HOUR = 3600
TEXT = "A final item was made available after one virtual hour."
PLAN_CONNECTIONS = 160


def clock_at(path, value):
    next_value = path.with_suffix(".new")
    next_value.write_text(str(value))
    next_value.replace(path)


def receipts(lab):
    return db_read(
        lab, "SELECT count(*) FROM codex_evidence WHERE kind='native_record' AND body_id IS NOT NULL"
    )[0][0]


def schedule(lab):
    return db_read(
        lab,
        "SELECT next_at,expires_at,ended_at,probe_epoch FROM codex_answer_observation",
    )[0]


def idle(lab):
    return db_read(lab, "SELECT owner_id IS NULL FROM codex_task") == [(1,)]


def size(lab):
    database = lab.root / "store" / "state.sqlite3"
    checkpoint(database.parent)
    with closing(
        sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        page_count = db.execute("PRAGMA page_count").fetchone()[0]
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        audit_count = db.execute("SELECT count(*) FROM call_audit").fetchone()[0]
        db_bytes = page_count * page_size
        assert database.stat().st_size == db_bytes
        assert (
            not (wal := database.with_name(database.name + "-wal")).exists()
            or wal.stat().st_size == 0
        )
        audit_bytes = db.execute("""
            SELECT coalesce(sum(s.pgsize),0) FROM dbstat s WHERE s.name='call_audit'
                OR s.name IN (SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='call_audit')
        """).fetchone()[0]
    side = sum(
        path.stat().st_size
        for path in lab.root.rglob("*")
        if path.is_file()
        and path.name
        not in {database.name, database.name + "-wal", database.name + "-shm"}
    )
    return {
        "root_bytes": db_bytes + side,
        "audit_bytes": audit_bytes,
        "audit_calls": audit_count,
    }


def plan(lab, gate, clock, *, control):
    history = [
        [
            frames.agent_message_steps(
                text=str(i) * 12288, item_id=f"page-{i}", phase="commentary"
            )[-1]["send"]["params"]["item"]
        ]
        for i in range(7)
    ] + [[]]
    history = frames.history_steps(
        lab.workspace, turns=[[frames.terminal_turn()]], items={frames.TURN_ID: history}
    )
    lab.peers.plan(
        "codex",
        [
            *frames.initialize_steps(),
            *frames.thread_steps(lab.workspace),
            *frames.turn_steps(),
            *history,
            terminal_frame(frames.terminal_turn()),
        ],
    )
    if not control:
        for connection in range(2, PLAN_CONNECTIONS):
            lab.peers.plan(
                "codex", [*frames.initialize_steps(), *history], connection=connection
            )
    peer = lab.directory / "late-peer"
    peer.write_text("""#!/usr/bin/env -S python3 -S -B
import json, os, sys
from pathlib import Path
sys.path.insert(0, os.environ["STORAGE_PEERS"])
from peer import Peer, main

class LatePeer(Peer):
    def send(self, step, *, response_id=None):
        reply = step.get("send", {})
        result = reply.get("result", {})
        if (result.get("data") == [] and "nextCursor" in result
                and Path(os.environ["STORAGE_LATE_GATE"]).exists()):
            item = json.loads(os.environ["STORAGE_LATE_ITEM"])
            step = {**step, "send": {**reply, "result": {**result, "data": [item]}}}
        return super().send(step, response_id=response_id)

raise SystemExit(main("codex", peer_factory=LatePeer))
""")
    peer.chmod(0o700)
    final = frames.agent_message_steps(text=TEXT, item_id="hour-final")[-1]["send"][
        "params"
    ]["item"]
    lab.env.update(
        STORAGE_PEERS=str(ROOT / "tests" / "peers"),
        STORAGE_LATE_GATE=str(gate),
        STORAGE_LATE_ITEM=json.dumps(
            {
                "turnId": frames.TURN_ID,
                "item": final,
                "startedAtMs": None,
                "completedAtMs": None,
            }
        ),
    )
    env = child_probe(
        lab,
        f"""
        from math import inf
        from pathlib import Path
        from chancery.state import codex_observation

        codex_observation.time = lambda: float(Path({str(clock)!r}).read_text())
        if {control!r}:
            # The writer may perform the same initial proof in the control.
            codex_observation.delay_until_due = lambda db, turn, now, **kwargs: (
                0.0 if codex_observation.observation(db, turn) is None else inf
            )
    """,
        name="virtual-observation-clock",
    )
    return peer, env


def drive(directory, start, *, replay=None):
    directory = directory.resolve()
    lab = Lab(directory)
    lab.measure_writes = True
    clock = directory / "clock"
    gate = directory / "late"
    clock_at(clock, start)
    peer, env = plan(lab, gate, clock, control=replay is not None)

    def serve():
        return serve_codex(lab, binary=peer, env=env)

    actions = []

    def read(reader, task, now, method="status", **params):
        actions.append((now, method, params))
        return reader.call(method, task_id=task, **params)

    try:
        writer = serve()
        operation = accepted(writer.dispatch("codex"), "codex")
        task = operation["task_id"]
        eventually(lambda: receipts(lab), lambda n: n == 8)
        wait_for_codex_retirement(lab, task)
        assert writer.close() == 0
        base = size(lab)
        readers = [serve(), serve()]
        if replay is not None:
            for index, (now, method, params) in enumerate(replay):
                clock_at(clock, now)
                read(
                    readers[index % 2],
                    task,
                    now,
                    method,
                    **(
                        {
                            "turn_id": db_read(
                                lab, "SELECT turn_id FROM codex_task_turn"
                            )[0][0]
                        }
                        if "turn_id" in params
                        else params
                    ),
                )
            proof = {}
        else:
            checks = 0
            restarted = 0
            while True:
                due, expires, ended, _ = schedule(lab)
                if ended is None and due >= expires:
                    break
                if due >= start + HOUR:
                    break
                count = receipts(lab)
                clock_at(clock, due)
                if checks == 35 or checks == 80:
                    index = checks % 2
                    assert readers[index].close() == 0
                    readers[index] = serve()
                    restarted += 1
                read(readers[checks % 2], task, due)
                read(readers[(checks + 1) % 2], task, due)
                eventually(
                    lambda: (receipts(lab), schedule(lab)[3]),
                    lambda result: result == (count + 8, None),
                    timeout=8,
                )
                checks += 1
            # A restart past the deadline must publish the ended observation
            # without launching a reader. Continue through the same hour.
            clock_at(clock, expires)
            assert readers[0].close() == 0
            readers[0] = serve()
            restarted += 1
            count = receipts(lab)
            eventually(lambda: schedule(lab)[2], lambda stopped: stopped is not None)
            eventually(lambda: idle(lab), bool, timeout=8)
            assert receipts(lab) == count
            due = max(schedule(lab)[0], expires)
            clock_at(clock, due)
            stopped = read(readers[0], task, due)
            assert not stopped["final"]
            basis = stopped["answer_attribution"]["observation_end_basis"]
            assert basis["local_end"]["reason"] == "native_final_answer_missing"

            # A public probe after expiry cannot open a second observation
            # in its 30-second window, even after switching the reader.
            eventually(
                lambda: (receipts(lab), schedule(lab)[3]),
                lambda result: result == (count + 8, None),
                timeout=8,
            )
            for offset, method, params in ((0.01, "wait", {"seconds": 0}), (1, "result", {"limit": 64}),
                                           (29.9, "status", {})):
                clock_at(clock, due + offset)
                projection = read(readers[1], task, due + offset, method, **params)
                assert not projection["final"]
                assert projection["answer_attribution"]["observation_end_basis"] == basis
                assert receipts(lab) == count + 8

            # Keep the public probes at 30 seconds for the rest of the hour.
            while (due := schedule(lab)[0]) < start + HOUR:
                eventually(lambda: idle(lab), bool, timeout=8)
                count = receipts(lab)
                clock_at(clock, due)
                read(readers[checks % 2], task, due)
                eventually(
                    lambda: (receipts(lab), schedule(lab)[3]),
                    lambda result: result == (count + 8, None),
                    timeout=8,
                )
                checks += 1
            gate.touch()
            available = monotonic()
            eventually(lambda: idle(lab), bool, timeout=8)
            observed_at = max(schedule(lab)[0], start + HOUR)
            clock_at(clock, observed_at)
            ready = read(readers[0], task, observed_at)
            if not ready["final"]:
                eventually(
                    lambda: db_read(
                        lab,
                        "SELECT json_extract(outcome_json,'$.final') FROM codex_task_turn",
                    ),
                    lambda rows: rows == [(1,)],
                    timeout=8,
                )
                ready = read(readers[1], task, observed_at)
            assert ready["final"] and ready["operation_id"] == operation["operation_id"]
            assert 0 <= observed_at - (start + HOUR) <= 30
            visible_wall_seconds = monotonic() - available
            actions.append((observed_at, "result", {"turn_id": ready["turn_id"]}))
            page, text = pages(
                readers[1], "result", task_id=task, turn_id=ready["turn_id"]
            )
            assert text == TEXT and page["operation_id"] == operation["operation_id"]
            methods = Counter(
                message.get("method")
                for index in range(1, PLAN_CONNECTIONS)
                for message in lab.peers.received("codex", connection=index)
            )
            assert methods["turn/start"] == 1 and methods["turn/steer"] == 0
            proof = {
                "checks": methods["thread/items/list"] // 8,
                "history_rpc": methods["thread/items/list"],
                "total_rpc": sum(methods.values()),
                "business_writes": methods["turn/start"],
                "restart_count": restarted,
                "final_visible_lag_seconds": observed_at - (start + HOUR),
                "final_visible_wall_seconds": round(visible_wall_seconds, 3),
                "late_final_verified": 1,
            }
        for reader in readers:
            assert reader.close() == 0
        end = size(lab)
        hold = [
            int(line.split(maxsplit=1)[0])
            for path in directory.glob("write-meter-*/hold.txt")
            for line in path.read_text().splitlines()
        ]
        assert hold and max(hold) <= WRITE_HOLD_LIMIT_NS
        result = {key: end[key] - base[key] for key in end}
        return result | proof | {
            "max_write_hold_ns": max(hold),
            "transactions": len(hold),
        }, actions
    finally:
        with redirect_stdout(sys.stderr):
            lab.close()


def main():
    with TemporaryDirectory(prefix="ch-storage-hour.") as scratch:
        root = Path(scratch)
        for case in ("measured", "control"):
            (root / case).mkdir(mode=0o700)
        start = float(int(time()))
        measured, actions = drive(root / "measured", start)
        control, _ = drive(root / "control", start, replay=actions)
        assert abs(measured["audit_calls"] - control["audit_calls"]) <= 1
        extra = measured["root_bytes"] - control["root_bytes"]
        limit = 1024**2
        print(
            json.dumps(
                {
                    "one_hour": measured,
                    "control": control,
                    "extra_bytes": extra,
                    "limit_bytes": limit,
                },
                indent=2,
            )
        )
        return int(extra > limit)


if __name__ == "__main__":
    raise SystemExit(main())

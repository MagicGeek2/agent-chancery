"""Measure eight-page Codex answer recovery across a virtual hour of service restarts."""

import argparse
from collections import Counter
from contextlib import closing, redirect_stdout
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from time import monotonic

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

from chancery.state.generation import modeb_checkpoint
from conftest import Lab, _write_meter_env
from peers import codex_frames as frames
from tests.contract.mcp_cases import accepted, db_read, eventually, pages, ref
from tests.state_write_meter import WRITE_HOLD_LIMIT_NS
from tests.unit.codex_service_cases import child_probe, serve_codex, terminal_frame, wait_for_codex_retirement

HOUR = 3600
PAGE_COUNT = 8
TEXT = "A final item was made available after the scheduled observation window."


def size(lab):
    database = lab.root / "store" / "state.sqlite3"
    modeb_checkpoint(database)
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        pages_allocated = db.execute("PRAGMA page_count").fetchone()[0]
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        audit_count = db.execute("SELECT count(*) FROM call_audit").fetchone()[0]
        audit_bytes = db.execute("""
            SELECT coalesce(sum(s.pgsize),0) FROM dbstat s WHERE s.name='call_audit'
                OR s.name IN (SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='call_audit')
        """).fetchone()[0]
    db_bytes = pages_allocated * page_size
    assert database.stat().st_size == db_bytes
    wal = database.with_name(database.name + "-wal")
    assert not wal.exists() or wal.stat().st_size == 0
    side = sum(path.stat().st_size for path in lab.root.rglob("*") if path.is_file()
               and path.name not in {database.name, database.name + "-wal", database.name + "-shm"})
    return {"root_bytes": db_bytes + side, "audit_bytes": audit_bytes, "audit_calls": audit_count}


def plan(lab, gate, *, observations, page_chars):
    history = [
        [frames.agent_message_steps(text=str(i) * page_chars, item_id=f"page-{i}", phase="commentary")
         [-1]["send"]["params"]["item"]]
        for i in range(PAGE_COUNT - 1)
    ] + [[]]
    history = frames.history_steps(
        lab.workspace, turns=[[frames.terminal_turn()]], items={frames.TURN_ID: history}
    )
    lab.peers.plan("codex", [
        *frames.initialize_steps(), *frames.thread_steps(lab.workspace),
        *frames.turn_steps(), *history, terminal_frame(frames.terminal_turn()),
    ])
    for connection in range(2, 2 + observations):
        lab.peers.plan("codex", [*frames.initialize_steps(), *history], connection=connection)
    peer = lab.directory / "late-peer"
    peer.write_text("""#!/usr/bin/env -S python3 -S -B
import json
import os
import sys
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
""", encoding="utf-8")
    peer.chmod(0o700)
    final = frames.agent_message_steps(text=TEXT, item_id="hour-final")[-1]["send"]["params"]["item"]
    lab.env.update(
        STORAGE_PEERS=str(ROOT / "tests" / "peers"),
        STORAGE_LATE_GATE=str(gate),
        STORAGE_LATE_ITEM=json.dumps({"turnId": frames.TURN_ID, "item": final,
                                      "startedAtMs": None, "completedAtMs": None}),
    )
    return peer


def drive(directory, *, ticks, page_chars, control):
    lab = Lab(directory.resolve())
    gate = lab.directory / "late"
    peer = plan(lab, gate, observations=0 if control else len(ticks), page_chars=page_chars)
    base_env = _write_meter_env(lab.directory, lab.env, lab.checks)
    reader_env = base_env
    if control:
        # Run the same public reads and process restarts with history observation disabled.
        probe = child_probe(lab, """
            from chancery.tasks.modeb import ModeBTaskService

            ModeBTaskService._observe_history = lambda self, item, **kwargs: None
        """, name="no-background-observation")
        reader_env = _write_meter_env(lab.directory, lab.env | probe, lab.checks)

    try:
        writer = serve_codex(lab, binary=peer, env=base_env)
        operation = accepted(writer.dispatch("codex"), "codex")
        task_id, op_id = operation["task_id"], operation["operation_id"]
        [(turn_id,)] = eventually(lambda: db_read(lab, """
            SELECT b.turn_id FROM turn b JOIN operation o ON o.id=b.op
            WHERE o.operation_id=? AND b.terminal_kind='completed'
              AND json_extract(b.progress,'$.stage.native_answer.reason')='native_final_answer_missing'
        """, (op_id,)), bool)
        assert writer.close() == 0
        wait_for_codex_retirement(lab, task_id)
        base = size(lab)
        original = {"task_id": task_id, "operation_id": op_id, "turn_id": turn_id}
        reads = 0
        visible_seconds = None
        for connection, tick in enumerate(ticks, start=2):
            last = tick == ticks[-1]
            if last:
                gate.touch()
                available = monotonic()
            reader = serve_codex(lab, binary=peer, env=reader_env)
            first_read = reader.call("status", task_id=task_id)
            assert ref(first_read) == original and first_read["prompt_terminal"]
            if not control:
                lab.peers.wait_for("codex", lambda event: event["event"] == "exit", connection=connection, timeout=8)
            second_read = reader.call("wait", task_id=task_id, seconds=0)
            assert ref(second_read) == original and second_read["prompt_terminal"]
            if last:
                page, text = pages(reader, "result", task_id=task_id, turn_id=turn_id, limit=4096)
                assert ref(page) == original
                if not control:
                    assert second_read["final"] and page["final"] and text == TEXT
                    visible_seconds = monotonic() - available
                else:
                    assert not page["final"] and text != TEXT
                reads += 1
            else:
                assert not second_read["final"]
            reads += 2
            assert reader.close() == 0
        end = size(lab)

        methods = Counter()
        for connection in range(1, 2 + len(ticks)):
            traffic = lab.peers.events("codex", connection=connection)
            assert not [event for event in traffic if event["event"] in ("unexpected", "error")], connection
            methods.update(message.get("method") for message in lab.peers.received("codex", connection=connection))
        assert methods["turn/start"] == 1 and methods["turn/steer"] == 0
        assert methods["thread/items/list"] == PAGE_COUNT * (1 if control else 1 + len(ticks)), methods
        holds = [int(line.split(maxsplit=1)[0]) for path in lab.directory.glob("write-meter-*/hold.txt")
                 for line in path.read_text().splitlines()]
        assert holds and max(holds) <= WRITE_HOLD_LIMIT_NS
        return {key: end[key] - base[key] for key in end} | {
            "history_rpc": methods["thread/items/list"],
            "total_rpc": sum(methods.values()),
            "business_writes": methods["turn/start"],
            "restart_count": len(ticks),
            "public_reads": reads,
            "late_final_verified": not control,
            "final_visible_wall_seconds": None if visible_seconds is None else round(visible_seconds, 3),
            "max_write_hold_ns": max(holds),
            "transactions": len(holds),
        }
    finally:
        with redirect_stdout(sys.stderr):
            lab.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=HOUR, help="Duration on the virtual workload timeline")
    parser.add_argument("--interval", type=int, default=30, help="Virtual seconds between service restarts")
    parser.add_argument("--page-chars", type=int, default=12288, help="Characters per non-final history page")
    args = parser.parse_args()
    if not 1 <= args.seconds <= HOUR or not 1 <= args.interval <= HOUR or not 1 <= args.page_chars <= 210000:
        parser.error("duration, interval or page size lies outside the supported workload")
    ticks = [*range(0, args.seconds, args.interval), args.seconds]
    if len(ticks) > 160:
        parser.error("the workload supports at most 160 observation connections")

    with TemporaryDirectory(prefix="ch-storage-hour.") as scratch:
        root = Path(scratch)
        for case in ("measured", "control"):
            (root / case).mkdir(mode=0o700)
        measured = drive(root / "measured", ticks=ticks, page_chars=args.page_chars, control=False)
        control = drive(root / "control", ticks=ticks, page_chars=args.page_chars, control=True)
        assert measured["public_reads"] == control["public_reads"]
        extra, limit = measured["root_bytes"] - control["root_bytes"], 1024**2
        print(json.dumps({
            "state_format": "mode-b/1",
            "virtual_seconds": args.seconds,
            "restart_interval_seconds": args.interval,
            "measured": measured,
            "control": control,
            "extra_bytes": extra,
            "limit_bytes": limit,
        }, indent=2))
        return int(extra > limit)


if __name__ == "__main__":
    raise SystemExit(main())

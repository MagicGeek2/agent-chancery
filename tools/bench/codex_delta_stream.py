"""Compare one synthetic Codex turn through the isolated stdio fixture."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys


METER = """
import atexit
from collections import Counter
import json
from os import environ
from pathlib import Path
import sys

if "serve" in sys.argv:
    from chancery.state import State
    from chancery.tasks import codex_controller

    counts = Counter()
    synchronous = set()
    connect = State._connect
    event = codex_controller.codex_event
    frames = {}

    def open_connection(self, **options):
        db = connect(self, **options)
        if not options.get("read_only"):
            synchronous.add(db.execute("PRAGMA synchronous").fetchone()[0])

            key = id(db)
            # Capture only the integer identity, not the connection.
            db.set_trace_callback(lambda sql, key=key: trace_key(sql, key))

        return db

    def trace_key(sql, key):
        if sql == "BEGIN IMMEDIATE":
            frames[key] = 0
        elif sql == "COMMIT":
            counts["write_commits"] += 1
            count = frames.pop(key, 0)
            if count:
                counts["delta_commits"] += 1
                counts["deltas"] += count
                counts["max_batch"] = max(counts["max_batch"], count)
        elif sql == "ROLLBACK":
            frames.pop(key, None)
            counts["rollbacks"] += 1

    def count_frame(db, task, evidence, **options):
        ref = event(db, task, evidence, **options)
        if ref is not None and evidence.get("raw", {}).get("method") == "item/agentMessage/delta":
            frames[id(db)] += 1
        return ref

    def save():
        Path(environ["CHANCERY_DELTA_MEASURE"]).write_text(
            json.dumps(dict(counts, synchronous=sorted(synchronous))), encoding="utf-8")

    State._connect = open_connection
    codex_controller.codex_event = count_frame
    atexit.register(save)
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    project = Path(__file__).resolve().parents[2]
    parser.add_argument("--source", type=Path, default=project, help="Product snapshot containing src/")
    parser.add_argument("--work", type=Path, required=True, help="New temporary directory")
    parser.add_argument("--deltas", type=int, default=7200)
    args = parser.parse_args()
    if args.deltas < 1:
        parser.error("--deltas must be positive")
    source, work = args.source.resolve(), args.work.resolve()
    work.mkdir(mode=0o700)
    sys.path[:0] = [str(source / "src"), str(project / "tests")]
    from conftest import Lab
    from contract.mcp_cases import accepted, eventually, pages
    from peers.codex_frames import (
        THREAD_ID, TURN_ID, agent_message_steps, frame, history_steps, turn_steps,
    )
    from unit.codex_service_cases import child_probe, final_item, opening, report_usage, serve_codex

    lab = Lab(work)
    lab.env["PYTHONPATH"] = str(source / "src")
    meter = work / "commits.json"
    env = child_probe(lab, METER)
    env["PYTHONPATH"] += f":{source / 'src'}"
    env["CHANCERY_DELTA_MEASURE"] = str(meter)
    pieces = ("测试", " law", "ful ", "flow", "\n", "data", "tion", " 雪 ")
    stream = [pieces[index % len(pieces)] for index in range(args.deltas)]
    answer = "".join(stream)
    start, _, _, end = agent_message_steps(text=answer)
    item_id = end["send"]["params"]["item"]["id"]
    usage = frame("usage-first-final")
    burst = []
    for index, delta in enumerate(stream, 1):
        burst.append({"send": {"method": "item/agentMessage/delta", "emittedAtMs": 1795422538000 + index,
                               "params": {"threadId": THREAD_ID, "turnId": TURN_ID,
                                          "itemId": item_id, "delta": delta}}})
        if index % 240 == 0:
            burst.append({"send": usage})
        if index % 80 == 0:
            burst.append({"send": {"method": "account/rateLimits/updated", "params": {"rateLimits": {}}}})
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), start, {"gate": "stream"}, *burst, end,
        *history_steps(lab.workspace, items={TURN_ID: [[final_item(answer)]]}),
        {"send": usage}, {"send": frame("thread-idle")}, {"send": frame("turn-completed")},
    ])
    database = lab.root / "store" / "state.sqlite3"

    def measure():
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            pages_count = db.execute("PRAGMA page_count").fetchone()[0]
            rows, logical = db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM codex_evidence").fetchone()
            stored = db.execute("""
                SELECT sum(pgsize) FROM dbstat WHERE name LIKE 'codex_evidence_%' OR name LIKE 'codex_history_%'
            """).fetchone()[0]
            return {"active_db_bytes": page_size * pages_count, "evidence_rows": rows,
                    "evidence_logical_payload_bytes": logical, "evidence_tables_and_index_bytes": stored}

    def store_flag(query):
        # Keep the number of audited MCP calls identical even if fsync spans
        # differ. Poll the projection before exercising the public result.
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            row = db.execute(query).fetchone()
            return row is not None and row[0] == 1

    try:
        mcp = serve_codex(lab, env=env)
        before = measure()
        receipt = accepted(mcp.dispatch("codex"), "codex")
        lab.peers.wait_gate("codex", "stream")
        eventually(lambda: store_flag("SELECT EXISTS(SELECT 1 FROM codex_evidence WHERE kind='turn_settings_read')"), bool)
        lab.peers.release("codex", "stream")
        eventually(lambda: store_flag("SELECT json_extract(outcome_json,'$.final') FROM codex_task_turn"), bool, timeout=60)
        head = mcp.call("status", task_id=receipt["task_id"])
        assert head["prompt_terminal"] and head["final"]
        _, body = pages(mcp, "result", limit=8192, task_id=head["task_id"], turn_id=head["turn_id"])
        assert body == answer
        assert mcp.close() == 0
        after = measure()
        counts = json.loads(meter.read_text(encoding="utf-8"))
        assert counts["deltas"] == args.deltas and counts["synchronous"] == [2] and not counts.get("rollbacks")
        [usage_record] = report_usage(lab, head["task_id"])["records"]
        print(json.dumps({"answer_utf8_bytes": len(body.encode()), "write_transactions": counts,
                          "before": before, "after": after, "growth": {k: after[k] - n for k, n in before.items()},
                          "usage_summary": {key: usage_record[key] for key in ("state", "total_tokens")}}))
    finally:
        lab.close()


if __name__ == "__main__":
    main()

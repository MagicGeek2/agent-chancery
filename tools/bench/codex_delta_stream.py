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
    from chancery.state.modeb_store import ModeBState
    from chancery.tasks.modeb_controller import ModeBController

    counts = Counter()
    synchronous = set()
    connect = ModeBState._connect
    record = ModeBController.codex_record
    prepare = ModeBController.prepare_delta_commit

    def open_connection(self, **options):
        db = connect(self, **options)
        if not options.get("read_only"):
            synchronous.add(db.execute("PRAGMA synchronous").fetchone()[0])

            db.set_trace_callback(trace)
        return db

    def trace(sql):
        if sql == "COMMIT":
            counts["write_commits"] += 1
        elif sql == "ROLLBACK":
            counts["rollbacks"] += 1

    def count_single(self, evidence):
        ref = record(self, evidence)
        if evidence.get("method") == "item/agentMessage/delta" and evidence.get("direction") == "in":
            counts["deltas"] += 1
            counts["single_deltas"] += 1
        return ref

    def count_batch(self, frames):
        publish = prepare(self, frames)
        def receive():
            refs = publish()
            counts["receive_batches"] += 1
            counts["deltas"] += len(refs)
            counts["max_batch"] = max(counts["max_batch"], len(refs))
            return refs
        return receive

    def save():
        Path(environ["CHANCERY_DELTA_MEASURE"]).write_text(
            json.dumps(dict(counts, synchronous=sorted(synchronous))), encoding="utf-8")

    ModeBState._connect = open_connection
    ModeBController.codex_record = count_single
    ModeBController.prepare_delta_commit = count_batch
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
        THREAD_ID, TURN_ID, agent_message_steps, completed_steps, frame, history_steps, turn_steps,
    )
    from unit.codex_service_cases import child_probe, opening, report_usage, serve_codex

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
        *opening(lab), *turn_steps(), *history_steps(lab.workspace, items={TURN_ID: [[end["send"]["params"]["item"]]]}),
        start, {"gate": "stream"}, *burst, end, {"send": usage}, *completed_steps(text=answer)[-2:],
        {"gate": "keep-open"},
    ])
    database = lab.root / "store" / "state.sqlite3"

    def measure():
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            pages_count = db.execute("PRAGMA page_count").fetchone()[0]
            rows, logical, stored = db.execute("""
                SELECT count(*),coalesce(sum(bytes),0),coalesce(sum(length(body)),0) FROM answer_blob
            """).fetchone()
            return {"active_db_bytes": page_size * pages_count, "answer_rows": rows,
                    "answer_logical_bytes": logical, "answer_stored_bytes": stored}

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
        eventually(lambda: store_flag("SELECT EXISTS(SELECT 1 FROM turn)"), bool)
        lab.peers.release("codex", "stream")
        eventually(lambda: store_flag("SELECT EXISTS(SELECT 1 FROM turn JOIN answer_blob USING(op) WHERE terminal_kind IS NOT NULL)"), bool, timeout=60)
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

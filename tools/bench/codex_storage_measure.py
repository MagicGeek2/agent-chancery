"""Measure one of the Codex storage-growth workloads through offline MCP."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing, redirect_stdout
from hashlib import sha256
import json
from pathlib import Path
import random
import sqlite3
import sys
from time import monotonic, sleep
import zlib

parser = argparse.ArgumentParser()
parser.add_argument(
    "--source", type=Path, required=True, help="Product snapshot with src/"
)
parser.add_argument(
    "--fixture", type=Path, required=True, help="Candidate snapshot with tests/"
)
parser.add_argument(
    "--work", type=Path, required=True, help="New private temporary directory"
)
parser.add_argument("--version", choices=("new",), default="new")
parser.add_argument("--quiet", type=float, default=60)
parser.add_argument("--repeats", type=int, default=12)
parser.add_argument("--page-chars", type=int, default=12288)
parser.add_argument("--scenario", choices=("two", "late"), default="two")
args = parser.parse_args()
src, fixture, work = (path.resolve() for path in (args.source, args.fixture, args.work))
assert (
    0 <= args.repeats <= 64
    and 0 < args.page_chars <= 210000
    and 0 <= args.quiet <= 3600
)
work.mkdir(mode=0o700, exist_ok=False)
sys.path[:0] = [
    str(fixture),
    str(fixture / "tests"),
    str(fixture / "tests/contract"),
    str(src / "src"),
]
from conftest import Lab, _write_meter_env
from peers import codex_frames as f
from tests.contract.mcp_cases import accepted, eventually, pages
from tests.contract.v024_cases import connect
from tests.contract.v024_codex_cases import (
    SECOND_TURN,
    begin_codex,
    codex_answer,
    codex_head,
)
from tests.state_write_meter import WRITE_HOLD_LIMIT_NS
import chancery
from chancery.state.generation import modeb_checkpoint
from tests.unit.codex_service_cases import wait_for_codex_retirement

assert Path(chancery.__file__).resolve().is_relative_to(src)
lab = Lab(work)
lab.env["PYTHONPATH"] = str(src / "src")
lab.command = work / "chancery"
lab.command.write_text(
    f"#!{sys.executable} -B\nfrom chancery.cli import main\nraise SystemExit(main())\n"
)
lab.command.chmod(0o700)
meter_env = _write_meter_env(work, lab.env, lab.checks)
dbfile = lab.root / "store/state.sqlite3"
out = {
    "fixture": "codex-v024",
    "state_format": "mode-b/1",
    "version": args.version,
    "repeat_requests": args.repeats,
    "quiet_target_seconds": args.quiet,
    "history_text_chars": args.page_chars,
    "command_output_bytes": 24576,
    "phases": {},
}
if args.scenario == "late":
    for key in ("repeat_requests", "command_output_bytes"):
        del out[key]
start = monotonic()


def series(query):
    with closing(sqlite3.connect(dbfile.as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(query).fetchall()


def writer_holds():
    values = [
        int(line.split(maxsplit=1)[0])
        for path in work.glob("write-meter-*/hold.txt")
        for line in path.read_text().splitlines()
    ]
    assert values, "root writer was not measured"
    out["writer_holds"] = {"transactions": len(values), "max_ns": max(values)}
    assert max(values) <= WRITE_HOLD_LIMIT_NS, out["writer_holds"]


def snapshot(name):
    with closing(sqlite3.connect(dbfile.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        allocated, free, audit = db.execute("""
            SELECT (SELECT page_count FROM pragma_page_count)*(SELECT page_size FROM pragma_page_size),
                   (SELECT freelist_count FROM pragma_freelist_count)*(SELECT page_size FROM pragma_page_size),
                   (SELECT count(*) FROM call_audit)
        """).fetchone()
        actions = db.execute("""
            SELECT kind,count(*),coalesce(sum(length(intent)+coalesce(length(receipt),0)),0)
            FROM action GROUP BY kind
        """).fetchall()
        answers, answer_bytes = db.execute("SELECT count(*),coalesce(sum(length(body)),0) FROM answer_blob").fetchone()
        turns, turn_bytes = db.execute("""
            SELECT count(*),coalesce(sum(length(progress)+length(transcript)+length(config)+length(binding)),0) FROM turn
        """).fetchone()

    def size(path):
        return path.stat().st_size if path.exists() else 0

    db_names = {dbfile, dbfile.with_name(dbfile.name + "-wal"), dbfile.with_name(dbfile.name + "-shm")}
    side = sum(size(path) for path in lab.root.rglob("*") if path.is_file() and path not in db_names)
    out["phases"][name] = {
        "seconds": round(monotonic() - start, 3),
        "db_pages_bytes": allocated,
        "free_pages_bytes": free,
        "db_file": size(dbfile),
        "wal_file": size(dbfile.with_name(dbfile.name + "-wal")),
        "other_root_files_bytes": side,
        "durable_turns": turns,
        "durable_turn_metadata_bytes": turn_bytes,
        "durable_answer_blobs": answers,
        "durable_answer_blob_bytes": answer_bytes,
        "durable_actions_by_kind": {kind: [count, size] for kind, count, size in actions},
        "call_audit_rows": audit,
    }
    assert sum(path.stat().st_size for path in work.rglob("*") if path.is_file()) < 350_000_000


def settle_at_gate():
    previous = None
    stable = monotonic()
    limit = stable + 5
    while monotonic() < limit:
        frontier = series("SELECT op,last_seq FROM turn ORDER BY op")
        if previous != frontier:
            previous, stable = frontier, monotonic()
        if monotonic() - stable >= 1.0:
            return
        sleep(0.1)
    raise AssertionError("fixture did not reach a stable turn frontier")


def report_pulls(connections):
    grouping = defaultdict(lambda: [0, 0])
    bodies = Counter()
    sizes = {}
    pulls = []
    wire_counts = {}
    history_methods = {"thread/items/list", "thread/turns/list", "thread/items/read"}

    def wire_bytes(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode()

    for connection in connections:
        events = lab.peers.events("codex", connection=connection)
        if not events:
            continue
        assert not [event for event in events if event["event"] in ("unexpected", "error")], connection
        wire_counts[str(connection)] = dict(Counter(event["message"].get("method", "rpc_reply")
                                                   for event in events if event["event"] == "recv"))
        requests = {}
        for event in events:
            if event["event"] not in ("recv", "send"):
                continue
            frame = event["message"]
            ident = frame.get("id")
            if type(ident) not in (str, int):
                continue
            key = type(ident), ident
            if event["event"] == "recv" and frame.get("method") in history_methods:
                requests[key] = frame["method"]
            elif event["event"] != "send" or "method" in frame or key not in requests:
                continue
            method = requests[key]
            label = f"{connection}/{method}/{event['event']}"
            size = len(wire_bytes(frame))
            grouping[label][0] += 1
            grouping[label][1] += size
            if method == "thread/items/list" and event["event"] == "send" and "result" in frame:
                body = wire_bytes(frame["result"])
                digest = sha256(body).hexdigest()
                bodies[digest] += 1
                sizes[digest] = len(body), len(zlib.compress(body, 6))
                pulls.append([connection, ident, size, len(body), digest[:16]])
    out["wire_counts"] = wire_counts
    out["history_occurrences"] = dict(sorted(grouping.items()))
    out["item_pages"] = {
        "inbound_rows": len(pulls),
        "different_result_bodies": len(bodies),
        "all_result_bytes": sum(sizes[digest][0] * count for digest, count in bodies.items()),
        "unique_result_bytes": sum(size for size, _ in sizes.values()),
        "unique_zlib6_result_bytes": sum(compressed for _, compressed in sizes.values()),
        "rows_connection_rpc_frame_bytes_body_bytes_digest_prefix": pulls,
    }
    try:
        out["sqlite_alloc_by_object"] = dict(series("SELECT name,sum(pgsize) FROM dbstat GROUP BY name"))
    except sqlite3.OperationalError:
        pass
    return bodies


def run():
    rng = random.Random(197)
    commentary = "".join(
        rng.choice("abcde fghijk lmnop qrst uvwx yz") for _ in range(args.page_chars)
    )
    early, late = "Initial synthetic answer.", "First turn complete after insertion."
    instruction = "Include the second marker."
    af = f.agent_message_steps(text=early, item_id="early")
    bf = f.agent_message_steps(text=late, item_id="late")
    cmd = f.command_steps(lab.workspace, command="offline-output", item_id="tool")
    cmd[-1]["send"]["params"]["item"]["aggregatedOutput"] = "T" * 24576
    marker = f.captured_parameter("steer-client-id")
    user = f.user_message_step(marker, text=instruction, item_id="added")
    items = [
        [cmd[-1]["send"]["params"]["item"], af[-1]["send"]["params"]["item"]],
        [user["send"]["params"]["item"], bf[-1]["send"]["params"]["item"]],
    ]
    first = [
        *f.initialize_steps(),
        *f.thread_steps(lab.workspace),
        *f.turn_steps(),
        *cmd,
        *af,
        {"gate": "quiet"},
        *f.steer_steps(instruction),
        user,
        *bf,
        *f.history_steps(
            lab.workspace, turns=[[f.terminal_turn()]], items={f.TURN_ID: items}
        ),
        {"send": f.frame("usage-first-final")},
        {"send": f.frame("thread-idle")},
        {"send": f.frame("turn-completed")},
    ]
    turn = SECOND_TURN
    commentary_steps = f.agent_message_steps(
        text=commentary, item_id="comment", phase="commentary", turn_id=turn
    )
    found_file = f.frame(
        "file-item-started",
        workspace=lab.workspace,
        thread_id=f.THREAD_ID,
        turn_id=turn,
    )["params"]["item"]
    history = [[commentary_steps[-1]["send"]["params"]["item"]], [found_file]]
    answer2 = "Second turn completed."
    final = f.agent_message_steps(text=answer2, item_id="round-two-final", turn_id=turn)
    second = [
        *f.turn_steps(turn_id=turn, label="turn-two"),
        *commentary_steps,
        *f.history_steps(lab.workspace, items={turn: history}),
        {"gate": "before-scans"},
    ]
    for i in range(args.repeats):
        request = f.callback_step(
            "file-request", thread_id=f.THREAD_ID, turn_id=turn, rpc_id=8100 + i
        )
        request["send"]["params"]["itemId"] = f"unknown-scope-{i}"
        second += [request, {"recv": {"id": 8100 + i, "error": {"code": -32602}}}]
    second += [
        {"gate": "after-scans"},
        *final,
        *f.history_steps(
            lab.workspace,
            turns=[[f.terminal_turn(turn), f.terminal_turn()]],
            items={
                turn: [history[0], history[1] + [final[-1]["send"]["params"]["item"]]]
            },
        ),
        {"send": f.frame("usage-second", thread_id=f.THREAD_ID, turn_id=turn)},
        {"send": f.frame("thread-idle")},
        {"send": f.frame("turn-completed", turn_id=turn)},
    ]
    lab.peers.plan("codex", first)
    f.plan_codex_resume(lab, second)
    mcp = connect(lab, codex=True, env=meter_env)
    snapshot("base")
    operation, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "quiet")
    live = codex_head(mcp, operation, lambda body: body.get("native_start_evidence"))
    task = operation["task_id"]
    settle_at_gate()
    snapshot("quiet_start")
    for _ in range(12):
        sleep(args.quiet / 12)
        assert mcp.call("status", task_id=task)["turn_id"] == live["turn_id"]
    snapshot("quiet_end")
    lab.peers.release("codex", "quiet")
    steer = mcp.call(
        "steer", task_id=task, request_key="insert", instruction=instruction
    )
    assert steer["state"] in ("accepted", "in_turn"), steer
    first_done = codex_answer(mcp, operation, late)
    assert (
        mcp.call("steer", task_id=task, request_key="insert", instruction=instruction)[
            "state"
        ]
        == "in_turn"
    )
    assert mcp.close() == 0
    wait_for_codex_retirement(lab, task)
    snapshot("end_first")
    mcp = connect(lab, codex=True, env=meter_env)
    continued = accepted(
        mcp.call(
            "followup", task_id=task, request_key="continue", instruction="Next marker."
        ),
        "codex",
    )
    conn = 2
    lab.peers.wait_gate("codex", "before-scans", connection=conn)
    settle_at_gate()
    snapshot("before_scans")
    lab.peers.release("codex", "before-scans", connection=conn)
    lab.peers.wait_gate("codex", "after-scans", connection=conn)
    settle_at_gate()
    snapshot("after_scans")
    lab.peers.release("codex", "after-scans", connection=conn)
    done = codex_answer(mcp, continued, answer2, turn_id=turn)
    assert done["turn_id"] != first_done["turn_id"]
    page, body = pages(mcp, "result", task_id=task, turn_id=first_done["turn_id"])
    assert body == late and page["operation_id"] == first_done["operation_id"]
    snapshot("end_second")
    assert mcp.close() == 0
    wait_for_codex_retirement(lab, task, epoch=2)
    modeb_checkpoint(dbfile)
    snapshot("closed")
    report_pulls(range(1, conn + 1))
    assert sum(v.get("turn/start", 0) for v in out["wire_counts"].values()) == 2
    assert sum(v.get("turn/steer", 0) for v in out["wire_counts"].values()) == 1
    # The peer reaches after-scans only after the matching native rejection
    # for every callback. A future version may need fewer history RPCs.
    replies = [
        e["message"]
        for e in lab.peers.events("codex", connection=conn)
        if e["event"] == "recv" and "error" in e["message"]
    ]
    assert {msg["id"] for msg in replies if msg["error"].get("code") == -32602} >= set(
        range(8100, 8100 + args.repeats)
    )
    out["verified"] = [
        "two_original_turns",
        "steer_in_turn",
        "old_turn_answer_read_after_followup",
        "one_steer_write",
        "two_start_writes",
        "peer_no_unexpected",
    ]
    writer_holds()
    print(json.dumps(out, indent=2))


def late_run():
    # The native peer exposes the late item after a local gate. Each real
    # controller must discover it by asking the original, read-only history.
    text = "Late verified final."
    ident = f.TURN_ID
    held_item = f.agent_message_steps(
        text="a" * args.page_chars, item_id="held-comment", phase="commentary"
    )[-1]["send"]["params"]["item"]
    final_item = f.agent_message_steps(text=text, item_id="late-final")[-1]["send"][
        "params"
    ]["item"]
    history = f.history_steps(
        lab.workspace, turns=[[f.terminal_turn()]], items={ident: [[held_item], []]}
    )
    late_peer = work / "late-peer"
    late_peer.write_text("""#!/usr/bin/env -S python3 -S -B
import json, os, sys
from pathlib import Path
sys.path.insert(0,os.environ["STORAGE_FIXTURE_PEERS"])
from peer import Peer, main

class LatePeer(Peer):
    def send(self, step, *, response_id=None):
        reply=step.get("send",{})
        result=reply.get("result",{})
        if (result.get("data") == [] and "nextCursor" in result
                and Path(os.environ["STORAGE_LATE_GATE"]).exists()):
            item=json.loads(os.environ["STORAGE_LATE_ITEM"])
            step={**step,"send":{**reply,"result":{**result,"data":[item]}}}
        return super().send(step,response_id=response_id)

raise SystemExit(main("codex",peer_factory=LatePeer))
""")
    late_peer.chmod(0o700)
    gate = work / "late-item-available"
    lab.env.update(
        STORAGE_FIXTURE_PEERS=str(fixture / "tests/peers"),
        STORAGE_LATE_GATE=str(gate),
        STORAGE_LATE_ITEM=json.dumps(
            {
                "turnId": ident,
                "item": final_item,
                "startedAtMs": None,
                "completedAtMs": None,
            }
        ),
    )
    lab.peers.plan(
        "codex",
        [
            *f.initialize_steps(),
            *f.thread_steps(lab.workspace),
            *f.turn_steps(),
            *history,
            {
                "send": {
                    "method": "turn/completed",
                    "params": {"threadId": f.THREAD_ID, "turn": f.terminal_turn()},
                }
            },
        ],
    )
    for c in range(2, 65):
        lab.peers.plan("codex", [*f.initialize_steps(), *history], connection=c)
    mcp = connect(
        lab,
        "--codex-binary",
        late_peer,
        "--codex-home",
        lab.env["CODEX_HOME"],
        env=meter_env,
    )
    snapshot("base")
    op, _ = begin_codex(mcp, lab)
    # Read only SQLite in this wait so status is deliberately silent.
    eventually(
        lambda: series("SELECT json_extract(progress,'$.stage.native_answer.reason') FROM turn"),
        lambda rows: rows == [("native_final_answer_missing",)],
    )
    snapshot("initial_missing")
    sleep(args.quiet / 2)
    snapshot("no_public_reads")
    for _ in range(12):
        sleep(args.quiet / 24)
        first = mcp.call("status", task_id=op["task_id"])
        assert first.get("prompt_terminal") and not first.get("final"), first
    snapshot("before_late")
    assert mcp.close() == 0
    wait_for_codex_retirement(lab, op["task_id"])
    gate.touch()
    before = monotonic()
    mcp = connect(lab, "--codex-binary", late_peer, "--codex-home", lab.env["CODEX_HOME"], env=meter_env)
    first_read = mcp.call("result", task_id=op["task_id"], section="answer")
    assert first_read["operation_id"] == op["operation_id"]
    ready = codex_head(mcp, op, lambda body: body.get("final"), timeout=15)
    page, body = pages(mcp, "result", task_id=op["task_id"], turn_id=ready["turn_id"])
    assert body == text and ready["operation_id"] == op["operation_id"]
    snapshot("late_read")
    out["late_seconds_to_observe_after_reconnect"] = round(monotonic() - before, 3)
    assert mcp.close() == 0
    modeb_checkpoint(dbfile)
    snapshot("closed")
    out["scenario"] = "terminal_missing_then_available"
    bodies = report_pulls(range(1, 65))
    assert sum(x.get("turn/start", 0) for x in out["wire_counts"].values()) == 1
    out["result_body_occurrence_counts"] = sorted(bodies.values(), reverse=True)
    out["source_changed_once"] = len(bodies) == 3
    assert out["source_changed_once"]
    out["verified"] = ["late_original_answer_read", "one_business_write"]
    writer_holds()
    print(json.dumps(out, indent=2))


try:
    (late_run if args.scenario == "late" else run)()
finally:
    with redirect_stdout(sys.stderr):
        lab.close()

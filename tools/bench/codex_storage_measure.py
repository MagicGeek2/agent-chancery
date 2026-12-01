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
from conftest import Lab
from peers import codex_frames as f
from tests.contract.mcp_cases import accepted, eventually, pages
from tests.contract.v024_cases import connect
from tests.contract.v024_codex_cases import (
    SECOND_TURN,
    active_turn,
    begin_codex,
    codex_answer,
)
from tests.state_write_meter import WRITE_HOLD_LIMIT_NS
import chancery
from chancery.state.codex_payload import decode_payload
from chancery.state.generation import checkpoint

assert Path(chancery.__file__).resolve().is_relative_to(src)
lab = Lab(work)
lab.env["PYTHONPATH"] = str(src / "src")
lab.command = work / "chancery"
lab.command.write_text(
    f"#!{sys.executable} -B\nfrom chancery.cli import main\nraise SystemExit(main())\n"
)
lab.command.chmod(0o700)
meter_env = lab._write_meter_env({})
dbfile = lab.root / "store/state.sqlite3"
out = {
    "fixture": "codex-v024",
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


HISTORY_REPLIES = """
    kind='native_record' AND (body_id IS NOT NULL OR CASE WHEN json_valid(payload) THEN
        json_extract(payload,'$.direction')='in' AND json_extract(payload,'$.method')='thread/items/list'
    END)
"""


def decoded_evidence(where="1"):
    with closing(sqlite3.connect(dbfile.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        for row in db.execute(
            f"SELECT * FROM codex_evidence WHERE {where} ORDER BY event_id"
        ):
            raw = decode_payload(db, row)
            assert raw is not None, (
                f"evidence integrity failure at event {row['event_id']}"
            )
            yield row, json.loads(raw)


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
        using = db.execute(
            "select (select page_count from pragma_page_count)*(select page_size from pragma_page_size), "
            "(select freelist_count from pragma_freelist_count)*(select page_size from pragma_page_size),"
            "(select count(*) from codex_evidence), (select coalesce(sum(bytes),0) from codex_evidence),"
            "(select coalesce(max(event_id),0) from codex_evidence)"
        ).fetchone()
        item = db.execute(
            f"SELECT count(*),coalesce(sum(bytes),0) FROM codex_evidence WHERE {HISTORY_REPLIES}"
        ).fetchone()
        audit = db.execute("SELECT count(*) FROM call_audit").fetchone()[0]

    def size(path):
        return path.stat().st_size if path.exists() else 0

    db_names = {dbfile, Path(str(dbfile) + "-wal"), Path(str(dbfile) + "-shm")}
    side = sum(
        size(p) for p in lab.root.rglob("*") if p.is_file() and p not in db_names
    )
    out["phases"][name] = dict(
        zip(
            (
                "db_pages_bytes",
                "free_pages_bytes",
                "evidence_rows",
                "evidence_bytes",
                "last_event",
            ),
            using,
        )
    ) | {
        "seconds": round(monotonic() - start, 3),
        "db_file": size(dbfile),
        "wal_file": size(Path(str(dbfile) + "-wal")),
        "other_root_files_bytes": side,
        "native_file_bytes": sum(
            p.stat().st_size
            for p in (dbfile.parent / "native").rglob("*")
            if p.is_file()
        ),
        "item_reply_count": item[0],
        "item_reply_bytes": item[1],
        "call_audit_rows": audit,
    }
    assert sum(p.stat().st_size for p in work.rglob("*") if p.is_file()) < 350_000_000
    return out["phases"][name]


def settle_at_gate():
    # Let previously delivered notifications project before taking a phase cut.
    previous = None
    stable = monotonic()
    limit = stable + 5
    while monotonic() < limit:
        frontier = series("select max(event_id) from codex_evidence")[0][0]
        if previous != frontier:
            previous, stable = frontier, monotonic()
        if monotonic() - stable >= 1.0:
            return
        sleep(0.1)
    raise AssertionError("fixture did not reach a stable evidence frontier")


def report_pulls():
    counts = Counter()
    grouping = defaultdict(lambda: [0, 0])

    def mark(tag, n):
        grouping[tag][0] += 1
        grouping[tag][1] += n

    unique = {}
    all_body = 0
    pulls = []
    start2 = out["phases"]["end_first"]["last_event"]
    for row, obj in decoded_evidence():
        eid, kind, n = (row[key] for key in ("event_id", "kind", "bytes"))
        method = obj.get("method")
        if method not in (
            "thread/items/list",
            "thread/turns/list",
            "thread/items/read",
        ):
            continue
        r = "one" if eid <= start2 else "two"
        label = obj.get("direction", kind)
        frame = obj.get("frame", {})
        if (
            kind == "native_record"
            and label == "in"
            and "result" in frame
            and method == "thread/items/list"
        ):
            body = json.dumps(
                frame["result"],
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode()
            digest = sha256(body).digest()
            unique[digest] = (len(body), len(zlib.compress(body, 6)))
            all_body += len(body)
            pulls.append([r, eid, n, len(body), sha256(body).hexdigest()[:16]])
        mark("/".join([r, method, label]), n)
        counts[(r, method)] += n
    out["history_occurrences"] = dict(sorted(grouping.items()))
    out["item_pages"] = {
        "inbound_rows": len(pulls),
        "different_result_bodies": len(unique),
        "all_result_bytes": all_body,
        "unique_result_bytes": sum(x[0] for x in unique.values()),
        "unique_zlib6_result_bytes": sum(x[1] for x in unique.values()),
        "rows_round_event_payload_bytes_body_bytes_digest_prefix": pulls,
    }
    out["evidence_by_kind"] = dict(
        (k, [c, b])
        for k, c, b in series(
            "select kind,count(*),sum(bytes) from codex_evidence group by kind order by sum(bytes) desc"
        )
    )
    out["by_phase_kind"] = {}
    for name, prev in (
        ("first", "base"),
        ("second", "end_first"),
        ("forced_scans", "before_scans"),
    ):
        end = {
            "first": "end_first",
            "second": "end_second",
            "forced_scans": "after_scans",
        }[name]
        lo, hi = (out["phases"][x]["last_event"] for x in (prev, end))
        out["by_phase_kind"][name] = {
            k: [c, b]
            for k, c, b in series(
                f"select kind,count(*),sum(bytes) from codex_evidence where event_id>{lo} and event_id<={hi} group by kind"
            )
        }
    out["state_member_counts"] = [
        list(r) for r in series("select count(*) from native_member")
    ]
    try:
        out["sqlite_alloc_by_object"] = dict(
            series("select name,sum(pgsize) from dbstat group by name")
        )
    except sqlite3.OperationalError:
        pass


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
    cold = args.version == "new"
    lab.peers.plan("codex", first if cold else first + second)
    if cold:
        f.plan_codex_resume(lab, second)
    mcp = connect(lab, codex=True, env=meter_env)
    snapshot("base")
    operation, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "quiet")
    live = active_turn(mcp, operation)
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
    if cold:
        eventually(
            lambda: series("select state from v026_retirement"),
            lambda rows: rows == [("closed",)],
        )
    snapshot("end_first")
    continued = accepted(
        mcp.call(
            "followup", task_id=task, request_key="continue", instruction="Next marker."
        ),
        "codex",
    )
    conn = 2 if cold else 1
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
    assert body == late
    if cold:
        eventually(
            lambda: series("select state from v026_retirement"),
            lambda rows: rows == [("closed",), ("closed",)],
        )
    snapshot("end_second")
    assert mcp.close() == 0
    checkpoint(dbfile.parent)
    snapshot("closed")
    report_pulls()
    out["wire_counts"] = {}
    for c in range(1, conn + 1):
        events = lab.peers.events("codex", connection=c)
        assert not [e["event"] for e in events if e["event"] in ("error", "unexpected")]
        out["wire_counts"][str(c)] = dict(
            Counter(
                e["message"].get("method", "rpc_reply")
                for e in events
                if e["event"] == "recv"
            )
        )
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
        lambda: series("select count(*) from codex_evidence where kind='answer'"),
        lambda r: r[0][0] > 0,
    )
    snapshot("initial_missing")
    sleep(args.quiet / 2)
    snapshot("no_public_reads")
    for _ in range(12):
        sleep(args.quiet / 24)
        first = mcp.call("status", task_id=op["task_id"])
        assert first.get("prompt_terminal") and not first.get("final"), first
    snapshot("before_late")
    gate.touch()
    before = monotonic()
    reads = 0
    while monotonic() - before < 48:
        ready = mcp.call("status", task_id=op["task_id"])
        reads += 1
        if ready.get("final"):
            break
        sleep(2)
    assert ready.get("final"), "late answer was not recovered within the fixture window"
    out["post_gate_status_reads"] = reads
    page, body = pages(mcp, "result", task_id=op["task_id"], turn_id=ready["turn_id"])
    assert body == text and ready["operation_id"] == op["operation_id"]
    snapshot("late_read")
    out["late_seconds_to_observe_with_status"] = round(monotonic() - before, 3)
    assert mcp.close() == 0
    checkpoint(dbfile.parent)
    snapshot("closed")
    out["scenario"] = "terminal_missing_then_available"
    out["wire_counts"] = {}
    for c in range(1, 65):
        events = lab.peers.events("codex", connection=c)
        if not events:
            continue
        assert not [
            e["event"] for e in events if e["event"] in ("unexpected", "error")
        ], c
        out["wire_counts"][str(c)] = dict(
            Counter(
                e["message"].get("method", "rpc_reply")
                for e in events
                if e["event"] == "recv"
            )
        )
    assert sum(x.get("turn/start", 0) for x in out["wire_counts"].values()) == 1
    bodies = Counter(
        sha256(
            json.dumps(
                obj["frame"]["result"], sort_keys=True, separators=(",", ":")
            ).encode()
        ).hexdigest()
        for _, obj in decoded_evidence(HISTORY_REPLIES)
    )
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

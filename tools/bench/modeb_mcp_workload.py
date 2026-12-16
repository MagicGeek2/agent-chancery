"""Run paired offline workloads through the production CLI and MCP stdio."""

from contextlib import closing
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import random
import sqlite3
import string
import subprocess
import sys
import tarfile
from time import monotonic, sleep
from uuid import UUID


REPO = Path(__file__).resolve().parents[2]
BASELINE = "7140905"  # Batch 1 baseline on main.
sys.path[:0] = [str(REPO / "tests"), str(REPO / "tests" / "unit")]

from conftest import Lab, Mcp, encode
from peers import codex_frames
from peers.control import BINARIES
from test_modeb_provider import _open_acp, _update


PROMPT = "Return a short public status report."
CASES = {
    "codex_long": ("codex", 1, 7200),
    "codex_amortized": ("codex", 8, 7200),
    "codex_short": ("codex", 1, 14),
    "codex_incompressible": ("codex", 1, 7200),
    "acp_100": ("kimi", 100, 14),
}


def baseline_sources(stage, *, revision=BASELINE, with_bench=False):
    source = stage / f"baseline-{revision}"
    source.mkdir()
    paths = ["src", "tools/bench/modeb_paired_bench.py"] if with_bench else ["src"]
    bundle = subprocess.check_output(["git", "archive", revision, *paths], cwd=REPO)
    with tarfile.open(fileobj=io.BytesIO(bundle)) as archive:
        archive.extractall(source, filter="data")
    return source / "src"


def _meter_env(lab, source, *, peer_pipes):
    """Count real BEGIN/COMMIT statements and keep every WAL frame until sampled."""
    boot = lab.directory / "instrumentation"
    boot.mkdir()
    trace = lab.directory / "sqlite.trace"
    rss = lab.directory / "rss"
    (boot / "sitecustomize.py").write_text("""
import atexit
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys

def install():
    trace = Path(os.environ["MODEB_BENCH_TRACE"])
    rss = Path(os.environ["MODEB_BENCH_RSS"])
    original = sqlite3.connect
    if os.environ["MODEB_BENCH_PEER_PIPES"] == "1" and sys.platform == "darwin":
        from chancery.native import process

        # Both generations run the same scripted peers on anonymous stdio pipes.
        # The ordinary benchmark leaves the native Darwin socket transport selected.
        process.DarwinStdioProcess = subprocess.Popen

    def measure(sql):
        mark = {"BEGIN IMMEDIATE": b"B", "COMMIT": b"C"}.get(sql.strip().upper())
        if mark is not None:
            with trace.open("ab", buffering=0) as out:
                out.write(mark)

    class Connection(sqlite3.Connection):
        def execute(self, sql, *args, **kwargs):
            if sql.lower().startswith("pragma wal_autocheckpoint="):
                sql = "PRAGMA wal_autocheckpoint=0"
            return super().execute(sql, *args, **kwargs)

    def connect(location, *args, **kwargs):
        if "state.sqlite3" not in str(location):
            return original(location, *args, **kwargs)
        db = original(location, *args, factory=Connection, **kwargs)
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.set_trace_callback(measure)
        return db

    sqlite3.connect = connect
    atexit.register(lambda: rss.write_text(str(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))

if "serve" in sys.argv and "MODEB_BENCH_TRACE" in os.environ:
    install()
""", encoding="utf-8")
    return trace, rss, {"PYTHONPATH": os.pathsep.join((str(boot), str(source))),
                        "MODEB_BENCH_TRACE": str(trace), "MODEB_BENCH_RSS": str(rss),
                        "MODEB_BENCH_PEER_PIPES": str(int(peer_pipes))}


def _start(lab, source, new, peer_pipes):
    trace, rss, env = _meter_env(lab, source, peer_pipes=peer_pipes)
    stderr = lab.directory / "mcp.stderr"
    args = ["serve", "--state-dir", str(lab.root)]
    for provider, path in BINARIES.items():
        args.extend((f"--{provider}-binary", str(path)))
    with stderr.open("wb") as errors:
        process = lab.start(sys.executable, "-m", "chancery.cli", *args, env=env, stderr=errors)
    mcp = Mcp(process, stderr, lab.workspace)
    mcp.start({"name": "claude-code", "version": "0.0.0"}, "2024-11-05")
    _call(mcp, "list_delegates")
    return mcp, trace, rss


def _call(mcp, tool, **args):
    value = mcp.call(tool, **args)
    if "code" in value:
        raise RuntimeError(f"{tool} failed: {value}. {mcp.error_output()}")
    return value


def _pieces(name, provider, n):
    if name == "codex_incompressible":
        rng = random.Random(1820)
        # CJK code points provide significant entropy per character.
        alphabet = "".join(chr(point) for point in range(0x4e00, 0x9fff)) + string.ascii_letters
        text = "".join(rng.choices(alphabet, k=41_627))
    elif provider == "kimi":
        text = ("Summary of the verified fixture run. " * 200)[:6144]
    elif name == "codex_short":
        text = "Short fixture reply. " * 12
    else:
        text = ("中文 answer segment 🧭. " * 2500)[:41_627]
    return text, [text[i * len(text) // n:(i + 1) * len(text) // n] for i in range(n)]


def _codex(lab, i, text, pieces):
    thread, turn = str(UUID(int=8192 + 2*i)), str(UUID(int=8193 + 2*i))
    rollout = Path(lab.env["CODEX_HOME"]) / "sessions" / "2026" / "01" / "01" / f"rollout-2026-01-01T00-00-00-{thread}.jsonl"
    rollout.parent.mkdir(parents=True, exist_ok=True)
    rollout.write_bytes(b"".join(map(encode, (
        {"type": "session_meta", "payload": {"id": thread}},
        {"type": "turn_context", "payload": {"turn_id": turn}},
        {"type": "event_msg", "payload": {"type": "agent_message", "phase": "final_answer", "message": text}},
    ))))
    opening = codex_frames.initialize_steps()
    opening[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    native = codex_frames.thread_steps(lab.workspace, thread_id=thread)
    native[1]["send"]["result"]["thread"]["path"] = str(rollout)
    steps = codex_frames.completed_steps(thread_id=thread, turn_id=turn, text=text)
    delta = steps[1]["send"]
    frames = [{"send": {**delta, "params": {**delta["params"], "delta": piece}}} for piece in pieces]
    item = steps[-1]["send"]["params"]["turn"]["items"][0]
    lab.peers.plan("codex", [
        *opening, *native, *codex_frames.turn_steps(thread_id=thread, turn_id=turn),
        *codex_frames.history_steps(lab.workspace, thread_id=thread, items={turn: [[item]]}),
        steps[0], *frames, *steps[-3:], {"gate": "done"},
    ], connection=i)
    return [rollout]


def _kimi(lab, i, _text, pieces):
    from chancery.agents.routes import kimi_home

    session = f"bench-kimi-{i:03d}"
    home = Path(kimi_home(str(lab.workspace), lab.env))
    folder = home / "sessions" / ("wd_bench_" + sha256(str(lab.workspace).encode()).hexdigest()[:12]) / session
    wire = folder / "agents" / "main" / "wire.jsonl"
    wire.parent.mkdir(parents=True)
    session_state = folder / "state.json"
    session_state.write_bytes(encode({"id": session}))
    fixture = REPO / "tests" / "fixtures" / "usage" / "kimi-new.wire.jsonl"
    rows = list(map(json.loads, fixture.read_bytes().splitlines()))
    rows[1]["cwd"] = str(lab.workspace)
    rows[2]["input"][0]["text"] = PROMPT
    counts = {"inputOther": 80, "output": 25, "inputCacheRead": 0, "inputCacheCreation": 0}
    rows[4]["usage"] = rows[5]["event"]["usage"] = counts
    wire.write_bytes(b"".join(map(encode, rows)))
    updates = [{"send": _update(session, "agent_message_chunk", content={"type": "text", "text": piece})}
               for piece in pieces]
    lab.peers.plan("kimi", [
        *_open_acp("kimi", session), *updates,
        {"send": {"result": {"stopReason": "end_turn"}}, "reply_to": "prompt"}, {"gate": "done"},
    ], connection=i)
    return [wire, session_state]


def _answer(mcp, provider, task, expected):
    deadline = monotonic() + 15
    while True:
        head = _call(mcp, "wait", task_id=task, seconds=2)
        if head.get("final") or provider == "kimi" and head.get("prompt_terminal") and head["state"] == "completed":
            break
        if head["state"] in ("failed", "unknown") or monotonic() >= deadline:
            raise RuntimeError(f"Original prompt did not complete: {head}")
        sleep(.02)
    turn = head["turn_id"]
    offset, sha, digest = 0, None, sha256()
    while True:
        page = _call(mcp, "result", task_id=task, turn_id=turn, section="answer", limit=16000, offset=offset,
                     **({"snapshot_sha256": sha} if sha else {}))
        sha = page["snapshot_sha256"]
        digest.update(page["text"].encode())
        offset = page["next_offset"]
        if page["eof"]:
            break
    if (offset, sha, digest.hexdigest()) != (len(expected), digest_text(expected), digest_text(expected)):
        raise RuntimeError("Native answer did not round trip to MCP EOF")
    return {"task_id": task, "turn_id": turn}, page["final"]


def digest_text(value):
    return sha256(value.encode()).hexdigest()


def _usage(mcp, ref):
    deadline = monotonic() + 12
    while True:
        body = _call(mcp, "result", **ref, section="usage")
        usage = json.loads(body["text"])
        rows = usage.get("turns", [usage])
        entries = [entry for row in rows for entry in row.get("records", [row])]
        if any(row.get("state", row.get("settlement")) == "settled" and
               (row.get("total_tokens") == 105 or row.get("parts", {}).get("total_tokens") == 105)
               for row in entries):
            return
        if monotonic() >= deadline:
            raise RuntimeError(f"No settled usage after the original Kimi answer: {usage}")
        sleep(.05)


def _parallel_pages(mcp, refs):
    started = monotonic()
    requests = [mcp.begin_call("result", section="answer", limit=512, **ref) for ref in refs]
    for ref, request in zip(refs, requests, strict=True):
        reply = mcp.receive_call(request)
        assert reply["turn_id"] == ref["turn_id"] and reply["offset"] == 0 and reply["final"]
    return {"reads": len(requests), "elapsed_seconds": round(monotonic() - started, 5)}


def _checkpoint(db):
    assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (0, 0, 0)


def _ordinary_reads(mcp, db, trace, ref, wal_metrics, wal_path):
    def audits():
        return db.execute("SELECT count(*) FROM call_audit").fetchone()[0]

    _checkpoint(db)
    start, count = trace.stat().st_size, audits()
    workload = [("list_delegates", {}), ("tasks", {"view": "summary"}),
                ("status", {"task_id": ref["task_id"]}), ("wait", {"task_id": ref["task_id"], "seconds": 0}),
                ("result", {**ref, "section": "answer"}), ("info", {"section": "calls"})]
    for i in range(1000):
        tool, arguments = workload[i % len(workload)]
        _call(mcp, tool, **arguments)
    # On legacy state the output writer can still have audit publications queued.
    assert mcp.close() == 0, mcp.error_output()
    return {"reads": 1000, "audit_rows": audits() - count,
            "write_transactions": trace.read_bytes()[start:].count(b"B"),
            **wal_metrics(wal_path)}


def measure_mcp(stage, name, source, *, new, peer_pipes, wal_metrics, root_metrics, db_storage, ordinary=False):
    provider, count, deltas = CASES[name]
    text, pieces = _pieces(name, provider, deltas)
    lab = Lab(stage)
    native_files, timetaken, refs = [], {}, []
    final_count = 0
    try:
        mcp, trace, rss = _start(lab, source, new, peer_pipes)
        database = lab.root / "store" / "state.sqlite3"
        wal_path = database.with_name("state.sqlite3-wal")
        with closing(sqlite3.connect(database)) as db:
            assert db.execute("PRAGMA page_size").fetchone()[0] == 4096
            assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
            _checkpoint(db)
            empty_bytes = database.stat().st_size
            before = trace.stat().st_size
            started = monotonic()
            for i in range(1, count + 1):
                plan = _codex if provider == "codex" else _kimi
                native_files.extend(plan(lab, i, text, pieces))
                receipt = _call(mcp, "dispatch", provider=provider, workspace=str(lab.workspace),
                                instruction=PROMPT, request_key=f"{name}-{i}")
                ref, final = _answer(mcp, provider, receipt["task_id"], text)
                final_count += final
                refs.append(ref)
                if provider == "kimi":
                    _usage(mcp, ref)
                lab.peers.release(provider, "done", connection=i)
            if ordinary:
                return _ordinary_reads(mcp, db, trace, refs[-1], wal_metrics, wal_path)
            if count == 8:
                timetaken["parallel_history_pages"] = _parallel_pages(mcp, refs)
            assert mcp.close() == 0, mcp.error_output()
            timetaken["elapsed_seconds"] = round(monotonic() - started, 5)
            wal = wal_metrics(wal_path)
            transactions = trace.read_bytes()[before:]
            _checkpoint(db)
            free = db.execute("PRAGMA freelist_count").fetchone()[0]
            detail = db_storage(db, new=new) if count == 100 else None
        total = database.stat().st_size
        peak = int(rss.read_text())
        return {**wal, **root_metrics(lab.root, native_files), **timetaken,
                "commits": transactions.count(b"C"), "write_transactions": transactions.count(b"B"),
                "empty_db_bytes": empty_bytes, "db_bytes": total, "db_growth_bytes": total - empty_bytes,
                "db_growth_per_task": (total - empty_bytes) / count, "freelist_pages": free,
                "tasks": count, "deltas_per_task": deltas, "answer_bytes_per_task": len(text.encode()),
                "final_answer_flags": final_count,
                "peak_mcp_rss_bytes": peak if sys.platform == "darwin" else peak * 1024,
                **({"db_storage": detail} if detail is not None else {})}
    finally:
        lab.close()

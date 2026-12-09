"""Measure matched legacy and Mode B workloads three times and retain the worst ratios."""

import argparse
import ast
from contextlib import closing, contextmanager
from hashlib import sha256
import gzip
import json
from pathlib import Path
from shutil import copytree, ignore_patterns
import sqlite3
import struct
import sys
from tempfile import TemporaryDirectory
from uuid import UUID

from chancery.state import DATABASE, State
from chancery.state.codex_records import insert_record
from chancery.state.journal import Journal
from chancery.state.modeb_store import (
    AdmissionKey, ModeBState, NativeBinding, ReserveRequest, TerminalEvidence, UsageUnit, WriteEvidence,
)
from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY, write_policy
from chancery.tasks.codex import _DELTA_BATCH_FRAMES
from chancery.tasks.codex_projection import _store_answer_chunks, codex_event, prepare_codex_event
from chancery.tasks.projection import Projection
from chancery.usage.ledger import _seal


AT = "2026-01-01T00:00:00.000000Z"
DELTAS = 7200
ACP_TASKS = 100
PIECES = ("测试", " law", "ful ", "flow", "\n", "data", "tion", " 雪 ")
PROMPT = "Return a short public status report."
WAL_BUDGET, DB_BUDGET, ACP_BUDGET = 777_032, 54_886, 707_149
REFERENCE = {
    "codex_wal_bytes": 38_851_632, "codex_one_task_db_bytes": 1_646_592, "acp_100_root_logical_bytes": 7_071_494,
}
REFERENCE_MODEB_ACP_BYTES = 184_320
STORAGE_CASES = {"codex_long": ("codex", 1, DELTAS), "codex_amortized": ("codex", 8, DELTAS),
                 "acp_100": ("kimi", ACP_TASKS, 14)}
LEGACY_CORE = """
state/schema state/codex_extension state/codex_payload state/codex_records state/generation
state/v026_schema state/v026_store state/v026_lifecycle state/v026_notifications state/v026_scheduling
state/journal state/task_claims tasks/codex_projection tasks/projection tasks/codex_evidence usage/ledger usage/schema
""".split()
MODEB_CORE = """
state/modeb_schema state/modeb_store state/modeb_locks state/modeb_projection state/modeb_usage
state/pending_host state/readonly usage/modeb
""".split()
# Count responsibilities that moved to an existing/shared file, including the
# generation checks, Provider projection callbacks and original ledger adapters.
MOVED_CORE = {
    "state/transcript": "_obj _excerpt _public_id _public_plan codex_public acp_public SummaryTranscript SourceRef "
                        "SourceUnavailable _native_directory _open_native _strict_range _json_lines _same_id "
                        "_native_wire _rollout_event _rollout_entries NativeSources",
    "state/generation": "state_generation open_state modeb_cut modeb_checkpoint validate_modeb_data",
    "state/maintenance": "_modeb_connection _modeb_files _modeb_inspect _modeb_snapshot _modeb_rebind",
    "state/modeb_audit": "_read_audits _proof_rows _verify_read_batch _verify_reads pending_waits",
    "state/v026_scheduling": "SchedulingCaller _operation_key _counts ExecutionCapacity._root_blockers "
                             "ExecutionCapacity._pool ExecutionCapacity.pool",
    "tasks/modeb_controller": "_config_evidence _bind _track_turn _codex_source codex_event _codex_usage codex_progress "
                              "_reset_answer _acp_receive _append_answer _acp_update _acp_terminal",
    "usage/ledger": "Importer.__init__ Importer.capture Importer._load Importer._notice Importer.missing_callers "
                    "Importer.missing Importer.receipt",
}


def digest(text):
    return sha256(text.encode() if isinstance(text, str) else text).hexdigest()


def input_pieces(amount, provider):
    if provider != "kimi":
        return [PIECES[i % len(PIECES)] for i in range(amount)]
    # Match the historical ACP answer length, with deterministic fragment boundaries.
    raw = ("Summary of the verified fixture run. " * 200)[:6144]
    return [raw[i * len(raw) // amount:(i + 1) * len(raw) // amount] for i in range(amount)]


def native_fixture(directory, provider, task, pieces):
    # Charge the same mock provider's independently retained input to both roots.
    name = f"task-{task}.jsonl.gz"
    payload = b"".join(json.dumps({"seq": seq, "delta": text}, ensure_ascii=False).encode() + b"\n"
                       for seq, text in enumerate(pieces, 1))
    native = gzip.compress(payload, mtime=0)
    (directory / name).write_bytes(native)
    return {"provider": provider, "root_alias": "benchmark_native", "relative_path": name,
            "byte_offset": 0, "byte_length": len(native), "range_sha256": digest(native)}


class Meter:
    def __init__(self):
        self.commits = 0

    def trace(self, sql):
        if sql == "COMMIT":
            self.commits += 1

    def watch(self, db):
        assert db.execute("PRAGMA page_size").fetchone()[0] == 4096
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA wal_autocheckpoint=0").fetchone()[0] == 0
        db.set_trace_callback(self.trace)


class MeasuredModeB(ModeBState):
    def __init__(self, root, meter):
        self.meter = meter
        super().__init__(root, create=True)

    def _connect(self, *, read_only=False, reusable=False):
        db = super()._connect(read_only=read_only, reusable=reusable)
        if reusable:
            self.meter.watch(db)
        return db


@contextmanager
def legacy_write(db):
    db.execute("BEGIN IMMEDIATE")
    with db:
        yield


def identity(i):
    text = str(i)
    return f"task-{text}", f"op-{text}", f"turn-{text}", f"conn-{text}"


def _legacy_acp_turn(db, task, op, turn, conn, native):
    db.execute("INSERT INTO native_session VALUES(?,?,'kimi','home',?,'native','{}')", (native, task, native))
    db.execute("INSERT INTO attachment VALUES(?,?,1,'home',?,?,'{}')", (conn, task, native, AT))
    db.execute("INSERT INTO turn VALUES(?,?,?,?,?,1,'1','{}',NULL,NULL,NULL,'{}',0,?)",
               (turn, task, op, native, conn, digest("")))


def legacy_task(state, db, provider, i, pieces):
    task, op, turn, conn = identity(i)
    native = str(UUID(int=i)) if provider == "codex" else f"session-{i}"
    fingerprint = digest(op)
    prefix, turns = ("codex_", "codex_task_turn") if provider == "codex" else ("", "turn")
    with closing(state.create_task_lock(task)) as lock:
        with legacy_write(db):
            fields = "legacy_seq," if prefix else ""
            val = "0," if prefix else ""
            db.execute(f"""INSERT INTO {prefix}task(task_id,provider,workspace,project_key,created_at,
              {fields}owner_epoch,owner_id,startup_json,head_json) VALUES(?,?,'.','project',?,{val}1,'bench','{{}}',?)""",
                       (task, provider, AT, json.dumps({"lock_identity": lock.identity})))
            db.execute(f"""INSERT INTO {prefix}operation(operation_id,task_id,provider,kind,request_key,
              fingerprint,prompt_text,prompt_sha256,accepted_at,outcome_json) VALUES(?,?,?,'dispatch',?,?,?,?,?,'{{}}')""",
                       (op, task, provider, op, fingerprint, PROMPT, digest(PROMPT), AT))
            db.execute(f"UPDATE {prefix}task SET current_operation_id=?,active_operation_id=? WHERE task_id=?", (op, op, task))
            db.execute(f"""INSERT INTO {prefix}action(action_id,task_id,operation_id,kind,scope_key,attempt_no,
              fingerprint,target_json,phase) VALUES(?,?,?,'prompt',?,0,?,'{{}}','intent')""",
                       ("action-" + op, task, op, "prompt:" + op, fingerprint))
            db.execute("""INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version)
                          VALUES(?,?,?,1)""", (provider, task, op))
            db.execute("INSERT INTO v026_capacity(provider,task_id,operation_id,started_at,state) VALUES(?,?,?,?,'held')",
                       (provider, task, op, AT))
            db.execute("INSERT INTO call_audit VALUES(?,?,?,NULL,'dispatch',?,?,?,?,?,NULL,'{}','{}')",
                       ("call-" + op, i, conn, provider, task, op, None, fingerprint))
        with legacy_write(db):
            db.execute(f"UPDATE {prefix}action SET phase='attempting',attempt_no=1 WHERE operation_id=?", (op,))
        with legacy_write(db):
            db.execute(f"UPDATE {prefix}action SET phase='confirmed' WHERE operation_id=?", (op,))
            if prefix:
                db.execute("INSERT INTO codex_connection VALUES(?,?,1,?)", (conn, task, AT))
                payload = json.dumps({"thread_id": native}).encode()
                event = insert_record(db, (task, op, None, conn, 1, None, None), "observer", "thread_bound",
                                      AT, payload, len(payload), digest(payload), digest(payload))
                db.execute("INSERT INTO codex_callee_thread VALUES(?,?,?)", (native, task, event))
                db.execute("""INSERT INTO codex_task_turn(turn_id,task_id,operation_id,thread_id,native_turn_id,
                    client_user_message_id,connection_id,session_prompt_seq,native_binding_json,outcome_json,
                    answer_characters,answer_sha256) VALUES(?,?,?,?,'native-turn',?,?,1,'{}','{}',0,?)""",
                           (turn, task, op, native, "client-" + op, conn, digest("")))
            else:
                _legacy_acp_turn(db, task, op, turn, conn, native)
        scope = {"task_id": task, "operation_id": op, "turn_id": turn, "connection_id": conn, "owner_epoch": 1}
        answer = "".join(pieces)
        if prefix:
            _legacy_codex_deltas(db, scope, native, pieces)
            with legacy_write(db):
                row = db.execute("SELECT * FROM codex_task_turn WHERE turn_id=?", (turn,)).fetchone()
                _store_answer_chunks(db, row, answer, digest(answer))
        else:
            _legacy_acp_deltas(state, db, scope, native, pieces)
        with legacy_write(db):
            stored = db.execute(f"SELECT answer_characters,answer_sha256 FROM {turns} WHERE turn_id=?",
                                (turn,)).fetchone()
            assert tuple(stored) == (len(answer), digest(answer))
            db.execute(f"""UPDATE {turns} SET terminal_kind='native_stop',terminal_seq=?,terminal_at=?,
                             outcome_json='{{"final":true}}' WHERE turn_id=?""", (len(pieces), AT, turn))
            db.execute(f"UPDATE {prefix}task SET active_operation_id=NULL WHERE task_id=?", (task,))
            db.execute("INSERT INTO v026_business_outcome VALUES(?,?,?,'succeeded',NULL,?,'{}')", (provider, task, op, AT))
        with legacy_write(db):
            db.execute("INSERT INTO v026_settlement VALUES(?,?,?,'settled',?,NULL,?)",
                       (provider, task, op, AT, json.dumps({"input": 80, "output": 25, "total": 105})))
            if not prefix:
                _legacy_usage(state, db, i, scope, native)


def _legacy_codex_deltas(db, scope, native, pieces):
    task = db.execute("SELECT * FROM codex_task WHERE task_id=?", (scope["task_id"],)).fetchone()
    for base in range(0, len(pieces), _DELTA_BATCH_FRAMES):
        with legacy_write(db):
            for index, delta in enumerate(pieces[base:base + _DELTA_BATCH_FRAMES], base + 1):
                method = "item/agentMessage/delta"
                frame = {"method": method, "params": {"threadId": native, "turnId": "native-turn",
                                                       "itemId": "public-message", "delta": delta}}
                raw = {**scope, "direction": "in", "method": method, "receive_seq": index, "frame": frame,
                       "thread_id": native, "native_turn_id": "native-turn"}
                event = {**scope, "kind": "native_record", "evidence_kind": "native_event", "provider": "codex",
                         "recorded_at": AT, "raw": raw}
                ref = codex_event(db, task, event, prepared=prepare_codex_event(event, sql_templates=True))
                if ref is None:
                    raise RuntimeError("Legacy Codex storage rejected a benchmark frame")


def _legacy_acp_deltas(state, db, scope, native, pieces):
    task = db.execute("SELECT * FROM task WHERE task_id=?", (scope["task_id"],)).fetchone()
    records = []
    for sequence, delta in enumerate(pieces, 1):
        frame = {"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": native,
                 "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": delta}}}}
        records.append({**scope, "seq": sequence, "time_utc": AT, "direction": "in", "origin": "acp",
                        "well_formed": True, "raw": json.dumps(frame, ensure_ascii=False).encode()})
    member = Journal(state, scope["task_id"]).append(records)
    with legacy_write(db):
        member.install(db)
        Projection().apply(db, member, records, task=task)


def _legacy_usage(state, db, i, scope, native):
    evidence = json.dumps({"sessionId": native, "inputTokens": 80, "outputTokens": 25}).encode()
    sha, relative = _seal(state.store, evidence, set())
    db.execute("INSERT INTO usage_stream VALUES(?,'kimi-wire','kimi',?,?,NULL,NULL,NULL)", (i, native, native))
    refs = {"native": [{"file_rel": relative, "sha256": sha, "byte_length": len(evidence)}]}
    db.execute("INSERT INTO usage_turn_binding VALUES(?,'kimi',?,'1','1',?,?,?,?)",
               (i, native, scope["task_id"], scope["operation_id"], scope["turn_id"], json.dumps(refs)))
    db.execute("""INSERT INTO usage_record VALUES(?,?,'["unit"]','kimi',?,?,?,'1','1','model',?,'native','{}','{}',
                  '{"input":80,"output":25,"total":105}','settled','[]')""",
               (i, i, scope["task_id"], scope["operation_id"], scope["turn_id"], AT))
    db.execute("INSERT INTO usage_evidence VALUES(?,?,?,?,NULL,NULL)",
               (i, sha, relative, json.dumps({"byte_offset": 0, "byte_length": len(evidence)})))


def modeb_task(state, provider, i, pieces, source):
    task, key, turn, conn = identity(i)
    native_id = str(UUID(int=i)) if provider == "codex" else f"session-{i}"
    fingerprint = digest(key)
    request = ReserveRequest(AdmissionKey(provider, "dispatch", key, fingerprint, 1),
                             ".", "project", PROMPT, task_id=task)
    op = state.admission_store.reserve(request).ref
    native = NativeBinding("home", native_id, conn, 1, 1, "native-turn" if provider == "codex" else 1, turn_id=turn)
    with state.leases.try_acquire("task", op.task_id, owner_id="bench") as lease:
        with state.write(notify=False) as tx:
            tx.claim_owner(op.task_id, 0, lease=lease)
            action = tx.begin_action(op, "prompt", "prompt", fingerprint, lease=lease, intent={})
            armed = tx.arm(action, lease=lease)
        assert armed.may_send
        with state.write(notify=False) as tx:
            tx.record_write(armed.action, WriteEvidence("confirmed", len(PROMPT.encode()), "fixture",
                                                        native_confirmed=True), lease=lease)
            ref = tx.bind_turn(op, native, {}, lease=lease)
        answer = "".join(pieces)
        with state.write(notify=False) as tx:
            tx.record_turn_summary(ref, native, through_seq=len(pieces), transcript={
                "format": "summary-v1", "turn_id": turn, "through_seq": len(pieces), "source_refs": [source],
                "entries": [{"kind": "message", "first_seq": 1, "last_seq": len(pieces), "chars": len(answer)}],
            }, progress={})
            tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "fixture"}),
                               outcome="succeeded", answer=answer)
        with state.write(notify=False) as tx:
            tx.apply_usage(UsageUnit(native_id, "unit", "unit", "fixture", "settled", 1,
                                    {"input": 80, "output": 25, "total": 105}, ref=ref))
    offset, checksum = 0, sha256()
    while True:
        page = state.read_answer_page(ref, offset)
        checksum.update(page.text.encode())
        offset = page.next_offset
        if page.eof:
            break
    assert (checksum.hexdigest(), offset) == (digest(answer), len(answer))


def wal_metrics(path):
    if not path.exists() or not path.stat().st_size:
        return {"wal_bytes": 0, "wal_frames": 0, "wal_commit_frames": 0}
    size = path.stat().st_size
    assert (size - 32) % (4096 + 24) == 0
    frames = (size - 32) // (4096 + 24)
    committed = 0
    with path.open("rb") as stream:
        stream.seek(32)
        for _ in range(frames):
            _, commit_size = struct.unpack(">II", stream.read(8))
            committed += bool(commit_size)
            stream.seek(4096 + 16, 1)
    return {"wal_bytes": size, "wal_frames": frames, "wal_commit_frames": committed}


def root_metrics(root, native):
    files = [p for p in root.rglob("*") if p.is_file()]
    external = [p.stat() for p in native]
    logical = sum(p.stat().st_size for p in files)
    allocated = sum(p.stat().st_blocks * 512 for p in files)
    outside_logical = sum(info.st_size for info in external)
    outside_allocated = sum(info.st_blocks * 512 for info in external)
    return {"root_logical_bytes": logical, "root_allocated_bytes": allocated,
            "inclusive_logical_bytes": logical + outside_logical,
            "inclusive_allocated_bytes": allocated + outside_allocated,
            "external_log_bytes": outside_logical, "external_log_allocated_bytes": outside_allocated,
            "lock_files": sum(p.is_file() for p in (root / "locks").iterdir()),
            "usage_bin_files": len(list((root / "store" / "usage" / "evidence").glob("*.bin")))}


def db_storage(db, *, new):
    """Account for live payload and the unused bytes inside allocated pages."""
    try:
        rows = db.execute("""
            SELECT name,count(*),sum(pgsize),sum(payload),sum(unused)
            FROM dbstat GROUP BY name ORDER BY sum(pgsize) DESC,name
        """).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table: dbstat" not in str(exc):
            raise
        by_object = []
        for name, in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name"):
            table = '"' + name.replace('"', '""') + '"'
            (count,) = db.execute(f"SELECT count(*) FROM {table}").fetchone()
            by_object.append({"name": name, "rows": count})
        method = "row_counts"
    else:
        fields = ("name", "pages", "allocation_bytes", "payload_bytes", "unused_bytes")
        by_object = [dict(zip(fields, row, strict=True)) for row in rows]
        method = "dbstat"
    json_bytes = {}
    if new:
        for table, columns in {
            "task": "startup head", "operation": "selection receipt facts",
            "turn": "binding config terminal_basis attribution progress transcript",
            "action": "intent receipt", "delivery": "facts", "usage_ledger": "parts basis",
        }.items():
            cols = columns.split()
            totals = ",".join(f"coalesce(sum(length(CAST({column} AS BLOB))),0)" for column in cols)
            json_bytes[table] = dict(zip(cols, db.execute(f"SELECT {totals} FROM {table}").fetchone(), strict=True))
    return {"method": method, "objects": by_object, "json_bytes": json_bytes}


def measure(root, provider, count, deltas, new):
    meter = Meter()
    pieces = input_pieces(deltas, provider)
    native = root.with_name(root.name + "-native")
    native.mkdir(mode=0o700)
    sources = [native_fixture(native, provider, i, pieces) for i in range(1, count + 1)]
    with closing(MeasuredModeB(root, meter) if new else State(root)) as state:
        if new:
            write_policy(root, INITIAL_POLICY_WITH_AGY)
        database = root / "store" / DATABASE
        empty_bytes = database.stat().st_size
        with closing(state._connect()) as anchor:
            assert anchor.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
            if not new:
                meter.watch(anchor)
            for i in range(1, count + 1):
                if new:
                    modeb_task(state, provider, i, pieces, sources[i - 1])
                else:
                    legacy_task(state, anchor, provider, i, pieces)
            wal = wal_metrics(database.with_name(f"{DATABASE}-wal"))
            assert wal["wal_commit_frames"] == meter.commits
            assert anchor.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
            freelist = anchor.execute("PRAGMA freelist_count").fetchone()[0]
            detail = db_storage(anchor, new=new) if count == ACP_TASKS else None
    total = database.stat().st_size
    return {**wal, **root_metrics(root, native.iterdir()), "commits": meter.commits, "empty_db_bytes": empty_bytes, "db_bytes": total,
            "db_growth_bytes": total - empty_bytes, "db_growth_per_task": (total - empty_bytes) / count,
            "freelist_pages": freelist, "tasks": count, "deltas_per_task": deltas,
            "answer_bytes_per_task": len("".join(pieces).encode()),
            **({"db_storage": detail} if detail is not None else {})}


def gate(case, key, maximum, minimum):
    baseline, modeb = (case[generation][key] for generation in ("legacy", "mode_b"))
    ratio = baseline / modeb if modeb else None
    return {"legacy": baseline, "mode_b": modeb, "limit": maximum, "ratio": ratio, "min_ratio": minimum,
            "passed": modeb <= maximum and (ratio >= minimum if ratio is not None else baseline > 0),
            "zero_growth": modeb == 0}


def _gate_set(cases):
    metrics = {"codex_wal_bytes": ("codex_long", "wal_bytes", WAL_BUDGET, 50),
               "codex_one_task_db_bytes": ("codex_long", "db_growth_bytes", DB_BUDGET, 30),
               "acp_100_root_logical_bytes": ("acp_100", "root_logical_bytes", ACP_BUDGET, 10)}
    result = {}
    for key, (case, metric, cap, ratio) in metrics.items():
        row = gate(cases[case], metric, cap, ratio)
        reference = REFERENCE[key]
        result[key] = row | {"experiment2_legacy": reference,
                             "experiment2_ratio": reference / row["mode_b"] if row["mode_b"] else None,
                             "paired_baseline_over_experiment2": row["legacy"] / reference}
    return result


def _physical(cases):
    locks = max(case["mode_b"]["lock_files"] for case in cases.values())
    bins = max(case["mode_b"]["usage_bin_files"] for case in cases.values())
    return {"locks": locks, "usage_bins": bins, "passed": locks <= 2 and bins == 0}


def _core_lines(baseline, source):
    def all_lines(root, module):
        count = len((root / "chancery" / f"{module}.py").read_bytes().splitlines())
        return set(range(1, count + 1))

    baseline_count = sum(len(all_lines(baseline, name)) for name in LEGACY_CORE)
    assert baseline_count == 7237
    retained = {name: all_lines(source, name) for name in LEGACY_CORE}
    core = {name: all_lines(source, name) for name in MODEB_CORE}
    for module, symbols in MOVED_CORE.items():
        tree = ast.parse((source / "chancery" / f"{module}.py").read_bytes())
        definitions = {node.name: node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.ClassDef))}
        for name, node in tuple(definitions.items()):
            if isinstance(node, ast.ClassDef):
                definitions.update({f"{name}.{method.name}": method for method in node.body
                                    if isinstance(method, ast.FunctionDef)})
        if module == "tasks/modeb_controller":
            symbols = " ".join(f"ModeBController.{name}" for name in symbols.split())
        core[module] = set()
        for name in symbols.split():
            node = definitions[name]
            start = min((dec.lineno for dec in node.decorator_list), default=node.lineno)
            core[module].update(range(start, node.end_lineno + 1))
    total = sum(len(core.get(name, set()) | retained.get(name, set())) for name in core.keys() | retained.keys())
    count = sum(map(len, core.values()))
    reduction = 1 - count / baseline_count
    return {"baseline": baseline_count, "mode_b": count, "including_legacy": total, "reduction": reduction,
            "passed": reduction >= .3, "mode_b_files": {name: len(lines) for name, lines in core.items()}}


def _worst(runs):
    result = {}
    for key in REFERENCE:
        pair = min(runs, key=lambda item: (
            item["gates"][key]["ratio"] if item["gates"][key]["ratio"] is not None else float("inf"),
            -item["gates"][key]["mode_b"],
        ))
        result[key] = pair["gates"][key] | {
            "pair": pair["pair"], "max_mode_b_bytes": max(run["gates"][key]["mode_b"] for run in runs),
            "passed": all(run["gates"][key]["passed"] for run in runs),
        }
    return result


def _report(result):
    print("\nMetric                          Paired old       Mode B     Ratio    Exp. 2 old", file=sys.stderr)
    for key, row in result["gates"].items():
        ratio = f"{row['ratio']:.2f}x" if row["ratio"] is not None else "zero"
        print(f"{key:30} {row['legacy']:>11,} {row['mode_b']:>12,} {ratio:>9} "
              f"{row['experiment2_legacy']:>13,}   {'pass' if row['passed'] else 'miss'}", file=sys.stderr)
    core = result["core_lines"]
    print(f"Core physical lines {core['baseline']:,} → {core['mode_b']:,}, "
          f"{core['including_legacy']:,} including legacy; reduction {core['reduction']:.1%}", file=sys.stderr)
    physical = result["physical"]
    print(f"Mode B maximum lock files {physical['locks']}, usage .bin files {physical['usage_bins']}", file=sys.stderr)
    print(f"Experiment 2 Mode B ACP-100 reference {result['experiment2_mode_b_acp_bytes']:,} B", file=sys.stderr)
    if reads := result["ordinary_reads"]:
        new = reads["mode_b"]
        print(f"{new['reads']:,} ordinary reads: {new['audit_rows']} audit rows, {new['wal_frames']} WAL frames, "
              f"{new['write_transactions']} write transactions", file=sys.stderr)


def main():
    if __package__:
        from .modeb_mcp_workload import BASELINE, CASES, REPO, baseline_sources, measure_mcp
    else:
        from modeb_mcp_workload import BASELINE, CASES, REPO, baseline_sources, measure_mcp

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json-only", action="store_true")
    parser.add_argument("--workload", choices=("mcp", "storage"), default="mcp",
                        help="run production MCP or reproduce the storage-only fixture")
    parser.add_argument("--peer-pipes", action="store_true", help="use anonymous pipes for both scripted native peers")
    parser.add_argument("--scratch", type=Path, help="parent directory for disposable roots")
    args = parser.parse_args()
    if args.peer_pipes and args.workload != "mcp":
        parser.error("--peer-pipes requires the MCP workload")
    runs = []
    with TemporaryDirectory(prefix="ch-modeb-bench.", dir=args.scratch) as scratch:
        scratch = Path(scratch).resolve()
        baseline = baseline_sources(scratch)
        source = scratch / "candidate" / "src"
        copytree(REPO / "src", source, ignore=ignore_patterns("__pycache__"))
        core = _core_lines(baseline, source)
        for i in range(1, 4):
            stage = scratch / f"pair-{i}"
            stage.mkdir()
            cases, ordinary = {}, {}
            for new, generation in ((False, "legacy"), (True, "mode_b")):
                if args.workload == "storage":
                    for name, (provider, count, deltas) in STORAGE_CASES.items():
                        cases.setdefault(name, {})[generation] = measure(stage / f"{name}-{generation}",
                                                                         provider, count, deltas, new)
                    continue
                parameters = {"new": new, "peer_pipes": args.peer_pipes, "wal_metrics": wal_metrics,
                              "root_metrics": root_metrics, "db_storage": db_storage}
                for name in CASES:
                    if not args.json_only:
                        print(f"Pair {i}/3 {generation} {name}", file=sys.stderr, flush=True)
                    cases.setdefault(name, {})[generation] = measure_mcp(stage / f"{name}-{generation}",
                                                                             name, source if new else baseline, **parameters)
                ordinary[generation] = measure_mcp(stage / f"reads-{generation}", "codex_short",
                                                    source if new else baseline, ordinary=True, **parameters)
            runs.append({"pair": i, "cases": cases, "gates": _gate_set(cases), "ordinary_reads": ordinary})
            if not args.json_only:
                print(f"Pair {i}/3 complete", file=sys.stderr, flush=True)
    all_cases = {f"{run['pair']}/{name}": case for run in runs for name, case in run["cases"].items()}
    ordinary = {}
    if args.workload == "mcp":
        for generation in ("legacy", "mode_b"):
            measurements = [run["ordinary_reads"][generation] for run in runs]
            ordinary[generation] = {key: max(row[key] for row in measurements) for key in measurements[0]}
        ordinary["passed"] = all(ordinary["mode_b"][key] == 0
                                 for key in ("audit_rows", "wal_frames", "write_transactions"))
    result = {"workload": args.workload, "native_transport": "peer_pipes" if args.peer_pipes else "default",
              "baseline_ref": BASELINE, "sqlite": sqlite3.sqlite_version, "page_size": 4096, "sync": "FULL",
              "wal_autocheckpoint": 0, "legacy_codex_receive_batch_frames": _DELTA_BATCH_FRAMES,
              "experiment2_reference_legacy": REFERENCE, "experiment2_mode_b_acp_bytes": REFERENCE_MODEB_ACP_BYTES,
              "core_lines": core, "pairs": runs, "gates": _worst(runs),
              "physical": _physical(all_cases), "ordinary_reads": ordinary}
    result["passed"] = bool(ordinary.get("passed") and core["passed"] and result["physical"]["passed"]
                            and all(row["passed"] for row in result["gates"].values()))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if not args.json_only:
        _report(result)
    return int(args.workload == "mcp" and not result["passed"])


if __name__ == "__main__":
    sys.exit(main())

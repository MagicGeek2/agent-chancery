"""Switch v0.2.3 and the candidate on a restored copy of the frozen state."""

from contextlib import closing, contextmanager
from gzip import decompress
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tarfile

import pytest

from mcp_cases import (
    accepted, codex_evidence_rows, db_read, details, eventually, native_session, pages, ref, refused, settled,
)
from peers.codex_frames import (
    THREAD_ID, TURN_ID, callback_step, frame, history_steps, initialize_steps,
    resolved_step, resume_steps, terminal_turn, turn_steps,
)
from test_v024_codex_callbacks import verify_wire_reply
from test_v024_codex_usage import (
    assert_two_round_ledger, cli_body, complete_two_round_usage, import_caller, report_codex, two_round_plan,
)
from tests.fixtures.state_programs import require_pre_public_release, schema3_writer, use_command, v025_command
from v024_cases import FIXTURES, business_frames, complete_acp, connect, plan_acp, wait_original
from v024_codex_cases import SECOND_TURN, WRONG_TURN, begin_codex, codex_answer, codex_head, final_turn, native_calls, opening
from v024_faults import NativeTrace
from v024_migration_evidence import codex_original


pytestmark = pytest.mark.v024("integration")


ARCHIVE = FIXTURES / "v023-state.tar.gz"
BASELINE = json.loads((FIXTURES / "v023-state-expected.json").read_text(encoding="utf-8"))
ROOT = Path(__file__).resolve().parents[2]
RECORDED_USAGE = FIXTURES.parent / "usage"
USAGE_PROMPT = "Fixture usage round one."
ACCOUNTS = {"kimi": 26_045, "dsh": 5_621}


@pytest.fixture
def private_baseline_archive(lab):
    archive = lab.directory / ARCHIVE.name
    shutil.copyfile(ARCHIVE, archive)
    archive.chmod(0o600)
    assert sha256(archive.read_bytes()).hexdigest() == BASELINE["archive_sha256"]
    return archive


@pytest.fixture
def legacy_release(lab):
    commit = BASELINE["release_commit"]
    env = lab.env | {"GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"}
    require_pre_public_release(commit, cwd=ROOT, env=env)
    source = lab.directory / "v023"
    source.mkdir()
    run = subprocess.run(
        ["git", "archive", commit, "src"],
        cwd=ROOT, env=env,
        capture_output=True, timeout=15, check=True,
    )
    with tarfile.open(fileobj=BytesIO(run.stdout), mode="r:") as archive:
        for member in archive:
            path = Path(member.name)
            if member.isfile():
                assert path.parts[:2] == ("src", "chancery") and ".." not in path.parts
                target = source / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.extractfile(member).read())

    executable = source / "v023-chancery"
    executable.write_text(
        "#!/bin/sh\nexport PYTHONPATH=" + shlex.quote(str(source / "src")) + "\nexec "
        + shlex.quote(sys.executable) + ' -S -B -m chancery.cli "$@"\n',
        encoding="utf-8",
    )
    executable.chmod(0o700)

    @contextmanager
    def use_legacy():
        candidate = lab.command
        lab.command = executable
        try:
            yield
        finally:
            lab.command = candidate

    return use_legacy


def read_all(mcp, tool, result_key, limit=8, **args):
    rows = []
    cursor = None
    while True:
        page = mcp.call(tool, limit=limit, **args, **({"cursor": cursor} if cursor else {}))
        rows.extend(page[result_key])
        cursor = page["next_cursor"]
        if cursor is None:
            return rows


def save(lab, directory):
    backup = cli_body(lab, "state", "backup", "--state-dir", lab.root, "--backup-dir", directory)["backup"]
    cli_body(lab, "state", "verify", "--backup", backup)
    return backup


def restore(lab, archive, root, backups):
    cli_body(lab, "state", "verify", "--backup", archive)
    result = cli_body(lab, "state", "restore", "--state-dir", root, "--backup-dir", backups, "--backup", archive)
    assert result["status"] == "restored", result


def read_baseline_archive(mcp):
    for sample in BASELINE["samples"].values():
        last = sample["turns"][-1]
        task_id = last["task_id"]
        live = mcp.call("status", task_id=task_id)
        assert ref(live) == ref(last)
        assert {key: live.get(key) for key in sample["cold_status"]} == sample["cold_status"]
        original = details(mcp, task_id, "turns")
        assert [ref(row) for row in original["turns"]] == [ref(row) for row in sample["turns"]]
        assert {row["native_session_id"] for row in original["turns"]} == {sample["native_session_id"]}
        for turn in sample["turns"]:
            page, answer = pages(mcp, "result", task_id=task_id, turn_id=turn["turn_id"], limit=4)
            assert ref(page) == ref(turn) and answer == turn["answer"]
            wait_original(mcp, turn,
                          "unknown" if turn is last and not live["prompt_terminal"] else "completed")
        if permission := sample["read_permission"]:
            request = permission["interaction"]
            observation = details(mcp, task_id, "observation")
            [retained] = [row for row in observation["interactions"] if row["request_id"] == request["request_id"]]
            assert {key: retained.get(key) for key in request} == request
            page, _ = pages(mcp, "result", task_id=task_id, request_id=request["request_id"], limit=256)
            assert page["snapshot_sha256"] == permission["sha256"]


def publish_native_usage(lab, provider, session):
    """Use the same paired inputs and home layout as T's v0.2.3 fixture."""
    if provider == "kimi":
        config = (RECORDED_USAGE / "kimi-state.json").read_text(encoding="utf-8")
        original = json.loads(config)["id"]
        workspace_hash = sha256(str(lab.workspace).encode()).hexdigest()[:12]
        folder = Path(lab.env["KIMI_CODE_HOME"]) / "sessions" / ("wd_fixture_" + workspace_hash) / session
        stream = folder / "agents" / "main" / "wire.jsonl"
        stream.parent.mkdir(parents=True)
        (folder / "state.json").write_text(config.replace(original, session), encoding="utf-8")
        payload = (RECORDED_USAGE / "kimi-new.wire.jsonl").read_bytes()
    else:
        payload = (RECORDED_USAGE / "dsh-new.session.v4.jsonl").read_bytes()
        original = json.loads(payload.splitlines()[0])["id"]
        project = "-" + str(lab.workspace).replace("/", "-") + "--"
        stream = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / "session.v4.jsonl"
        stream.parent.mkdir(parents=True)
    stream.write_bytes(payload.replace(original.encode(), session.encode())
                       .replace(b"<WORKSPACE>", str(lab.workspace).encode()))


def legacy_round(lab, mcp, provider, *, stage, connection):
    session = native_session(provider, stage)
    publish_native_usage(lab, provider, session)
    answer = f"{stage} {provider} retained answer"
    plan_acp(lab, provider, USAGE_PROMPT, answer=answer, connection=connection, session=session)
    _, head = complete_acp(mcp, lab, provider, key=f"{stage}-{provider}",
                           instruction=USAGE_PROMPT, connection=connection)
    report = eventually(lambda: cli_body(lab, "usage", "report", "--state-dir", lab.root, "--task-id", head["task_id"]),
                        lambda row: row["totals"]["total_tokens"] == ACCOUNTS[provider], timeout=8)
    [record] = [row for row in report["records"] if row["state"] == "settled"]
    assert ref(record) == ref(head)
    return head, session, answer


def assert_saved_round(mcp, head, answer):
    page, text = pages(mcp, "result", task_id=head["task_id"], turn_id=head["turn_id"], limit=6)
    assert ref(page) == ref(head)
    assert text == answer and wait_original(mcp, head)["prompt_terminal"]


def audit_snapshot(mcp):
    keys = ("invocation_id", "provider", "task_id", "operation_id", "turn_id", "tool",
            "connection_id", "jsonrpc_id", "published_seq", "input_sha256")
    return {row["invocation_id"]: {key: row[key] for key in keys}
            for row in read_all(mcp, "info", "records", section="calls", limit=64)}


def same_entries(before, after):
    assert before == {key: after[key] for key in before}


def action_snapshot(action):
    return {key: action[key] for key in ("action_id", "operation_id", "turn_id", "request_id", "kind", "target", "evidence")}


def legacy_originals(lab, mcp, tasks):
    turns, actions, frames, usage = {}, {}, {}, {}
    for task in tasks:
        task_turns = details(mcp, task, "turns")["turns"]
        for turn in task_turns:
            fields = ("native_session_id", "connection_id", "session_prompt_seq", "prompt_rpc_id",
                      "native_binding", "terminal_kind", "terminal_at", "terminal_seq", "stop_reason")
            turns[turn["turn_id"]] = ref(turn) | {key: turn.get(key) for key in fields}
        for action in details(mcp, task, "actions")["actions"]:
            actions[action["action_id"]] = action_snapshot(action)
        for first, path, offset, size, digest, count in db_read(lab, """
            SELECT first_seq,file_rel,byte_offset,byte_length,sha256,record_count
            FROM native_member WHERE task_id=? ORDER BY first_seq
        """, (task,)):
            with (lab.root / "store" / path).open("rb") as stream:
                stream.seek(offset)
                payload = stream.read(size)
            assert len(payload) == size and sha256(payload).hexdigest() == digest
            originals = [json.loads(line) for line in decompress(payload).splitlines()]
            assert len(originals) == count
            assert [record["seq"] for record in originals] == list(range(first, first + count))
            frames.update({(task, record["seq"]): record for record in originals})
        for turn in task_turns:
            if turn["terminal_seq"] is not None:
                record = frames[task, turn["terminal_seq"]]
                assert record["operation_id"] == turn["operation_id"] and record["turn_id"] == turn["turn_id"]
    for provider in ("kimi", "dsh"):
        report = cli_body(lab, "usage", "report", "--state-dir", lab.root, "--provider", provider)
        for row in report["records"]:
            if row["state"] != "settled" or row["task_id"] not in tasks:
                continue
            references = row["source_refs"] + row["native_turn_refs"]
            assert row["source_refs"] and row["native_turn_refs"]
            for reference in references:
                size, digest = reference["byte_length"], reference["sha256"]
                path = reference["file_rel"]
                blob = (lab.root / "store" / path).read_bytes()
                assert len(blob) == size and sha256(blob).hexdigest() == digest
                assert any(source["path"] == path and source["verified"] is True
                           for source in report["sources"])
            key = (provider, tuple(row["native_scope"]), tuple(row["native_unit_key"]))
            assert key not in usage
            usage[key] = ref(row) | {"total_tokens": row["total_tokens"], "sources": references}
    return turns, actions, frames, usage


def check_legacy_originals(lab, mcp, tasks, before):
    for expected, actual in zip(before, legacy_originals(lab, mcp, tasks), strict=True):
        same_entries(expected, actual)


def codex_permission_fixture(lab):
    callback = callback_step("permissions-request", workspace=lab.workspace, turn_id=SECOND_TURN)
    refusal = frame("permissions-decline")["result"]
    return [callback, {"recv": {"id": callback["send"]["id"], "result": refusal}},
            resolved_step(callback["send"]["id"])], callback["send"]


def finish_second_round_with_permission(lab, mcp, first, permission):
    result = accepted(mcp.call("followup", task_id=first["task_id"], request_key="migration-codex-followup",
                               instruction="second accounting input"), "codex")
    method = permission["method"]
    pending = codex_head(mcp, result, lambda head: any(row["method"] == method
                                                     for row in head.get("pending_requests", ())), wait=True)
    [request] = [row for row in pending["pending_requests"] if row["method"] == method]
    original = codex_original(lab, request["native_record_ref"], bound_to={
        **ref(pending), "direction": "in", "method": method, "thread_id": THREAD_ID, "native_turn_id": SECOND_TURN,
    })
    assert original["frame"] == permission
    args = {"task_id": first["task_id"], "request_id": request["request_id"]}
    page, text = pages(mcp, "result", **args)
    scope = json.loads(text)
    assert ref(page) == ref(pending) and scope["native_record_ref"] == request["native_record_ref"]
    assert scope["request"] == request["request"] and scope["params"] == permission["params"]
    review_sha256 = scope["review_sha256"]
    assert review_sha256 == request["review_sha256"] and isinstance(review_sha256, str) and len(review_sha256) == 64
    response = mcp.call("respond", **args, action="decline", review_sha256=review_sha256)
    assert "code" not in response, response
    completed = codex_answer(mcp, result, "second accounting answer", turn_id=SECOND_TURN)
    verify_wire_reply(lab, permission["id"], frame("permissions-decline")["result"])
    return completed, request


def codex_originals(lab, mcp, first, second, request=None):
    task = first["task_id"]
    turns = details(mcp, task, "turns")["turns"]
    assert [ref(turn) for turn in turns] == [ref(first), ref(second)]
    assert [turn["thread_id"] for turn in turns] == [THREAD_ID, THREAD_ID]
    assert [turn["native_turn_id"] for turn in turns] == [TURN_ID, SECOND_TURN]
    assert turns[0]["client_user_message_id"] != turns[1]["client_user_message_id"]
    originals = []
    for turn in turns:
        binding = dict(ref(turn), thread_id=THREAD_ID)
        for reference, method in (
            (turn["native_binding"]["native_record_ref"], "turn/start"),
            (turn["native_start_evidence"]["native_record_ref"], "turn/started"),
            (turn["terminal_ref"], "turn/completed"),
        ):
            record = codex_original(lab, reference, bound_to=binding | {"direction": "in", "method": method})
            native = record["frame"].get("params", record["frame"].get("result"))["turn"]
            assert native["id"] == turn["native_turn_id"], record
            originals.append(record)
        originals.append(codex_original(lab, turn["answer_ref"], bound_to=binding | {
            "direction": "in", "native_turn_id": turn["native_turn_id"],
        }))

    actions = details(mcp, task, "actions")["actions"]
    assert [action["operation_id"] for action in actions if action["kind"] == "prompt"] == [
        first["operation_id"], second["operation_id"],
    ]
    replies = [action for action in actions if action["kind"] == "reply"]
    if request:
        [reply] = replies
        assert reply["request_id"] == request["request_id"]
        assert (reply["operation_id"], reply["turn_id"]) == (second["operation_id"], second["turn_id"])
    else:
        assert not replies
    for action in actions:
        assert action["write_status"] == "written", action
        evidence = action["evidence"]
        bound = ref(action) | {"task_id": task, "action_id": action["action_id"]}
        receipt = codex_original(lab, evidence["write_receipt_ref"], bound_to=bound | {"direction": "local"})
        assert receipt["frame"]["write_status"] == "written", receipt
        assert receipt["frame"]["write_ref"] == evidence["write_ref"]
        originals.append(receipt)
        intent = codex_original(lab, evidence["write_ref"], bound_to=bound | {"direction": "out"})
        if action["kind"] == "prompt":
            [turn] = [turn for turn in turns if turn["operation_id"] == action["operation_id"]]
            assert intent["frame"]["params"]["clientUserMessageId"] == turn["client_user_message_id"]
        originals.append(intent)

    permissions = {}
    if request:
        page, text = pages(mcp, "result", task_id=task, request_id=request["request_id"], limit=127)
        assert ref(page) == ref(second)
        assert json.loads(text)["native_record_ref"] == request["native_record_ref"]
        originals.append(codex_original(lab, request["native_record_ref"], bound_to=ref(second)))
        permissions[request["request_id"]] = (page["snapshot_sha256"], text)
    return turns, [action_snapshot(action) for action in actions], originals, permissions


def generation(lab):
    [identity] = db_read(lab, "SELECT root_id,install_epoch FROM state_meta")
    return identity


def codex_evidence_manifest(lab):
    evidence = {}
    for row in codex_evidence_rows(lab, "1"):
        raw = row["payload"]
        assert len(raw) == row["bytes"] and sha256(raw).hexdigest() == row["sha256"]
        evidence[row["event_id"]] = row["bytes"], row["sha256"]
    assert evidence
    return evidence


def codex_lock_identity(lab, task_id):
    [(value,)] = db_read(lab, "SELECT json_extract(head_json,'$.lock_identity') FROM codex_task WHERE task_id=?",
                        (task_id,))
    identity = json.loads(value)
    lock = codex_lock(lab, task_id)
    status = lock.stat()
    assert (status.st_dev, status.st_ino) == (identity["device"], identity["inode"])
    assert lock.read_text(encoding="ascii") == identity["token"]
    return identity


def codex_lock(lab, task_id):
    return lab.root / "locks" / f"task-{task_id}.lock"


def write_database(lab, statement, args=()):
    database = lab.root / "store" / "state.sqlite3"
    with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as db, db:
        db.execute(statement, args)


def codex_business_bytes(trace):
    pipes = {}
    for event in trace.events("native-bytes"):
        if event["provider"] == "codex":
            pipes.setdefault(event["child_pid"], bytearray()).extend(bytes.fromhex(event["hex"]))
    reads = {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
    return [line for pipe in pipes.values() for line in pipe.splitlines(keepends=True)
            if not line.endswith(b"\n") or json.loads(line).get("method") not in reads]


def ledger_refs(lab, providers):
    rows = []
    for provider in providers:
        report = cli_body(lab, "usage", "report", "--state-dir", lab.root, "--provider", provider)
        rows += report["records"]
    return {(row["task_id"], row["operation_id"], row["turn_id"], row["total_tokens"])
            for row in rows if row["state"] == "settled"}


@pytest.mark.usefixtures("schema3_writer")
def test_original_candidate_original_candidate_and_cold_restore(
    lab, legacy_release, private_baseline_archive, record_property,
):
    backups = lab.directory / "archives"
    backups.mkdir(mode=0o700)
    trace = NativeTrace(lab)
    state_root = lab.root
    baseline_tasks = {sample["turns"][0]["task_id"] for sample in BASELINE["samples"].values()}
    initial_sessions = {}
    lab.env["KIMI_CODE_HOME"] = str(lab.home / ".kimi-code")
    Path(lab.env["KIMI_CODE_HOME"]).mkdir(mode=0o700)
    with legacy_release():
        restore(lab, private_baseline_archive, lab.root, backups)
        mcp = connect(lab)
        assert mcp.greeting["serverInfo"]["version"] == "0.2.3"
        assert not db_read(lab, "SELECT name FROM sqlite_schema WHERE name='codex_extension'")
        frozen_audit = db_read(lab, """
            SELECT invocation_id,published_seq,input_sha256 FROM call_audit ORDER BY published_seq
        """)
        assert len(frozen_audit) == BASELINE["published_call_seq"]
        audit = read_all(mcp, "info", "records", section="calls")
        assert sorted(row["published_seq"] for row in audit) == list(range(1, BASELINE["published_call_seq"] + 1))
        read_baseline_archive(mcp)
        expected = {(row["task_id"], row["operation_id"], row["turn_id"], row["total_tokens"])
                    for row in BASELINE["settled_usage"]}
        assert ledger_refs(lab, ("kimi", "dsh")) == expected
        for provider in ("kimi", "dsh"):
            initial_sessions[provider] = legacy_round(lab, mcp, provider, stage="before", connection=1)
        pre_tasks = baseline_tasks | {head["task_id"] for head, _, _ in initial_sessions.values()}
        pre_originals = legacy_originals(lab, mcp, pre_tasks)
        pre_audit = audit_snapshot(mcp)
        assert mcp.close() == 0
        save(lab, backups)
        before = ledger_refs(lab, ("kimi", "dsh"))

    callbacks, permission = codex_permission_fixture(lab)
    lab.peers.plan("codex", two_round_plan(lab, before_second_final=callbacks))
    new = connect(lab, codex=True, tag="claude", env=trace.env)
    read_baseline_archive(new)
    for head, _, answer in initial_sessions.values():
        assert_saved_round(new, head, answer)
    check_legacy_originals(lab, new, pre_tasks, pre_originals)
    same_entries(pre_audit, audit_snapshot(new))
    assert ledger_refs(lab, ("kimi", "dsh")) == before
    admitted, args = begin_codex(new, lab, key="migration-codex", instruction="first accounting input")
    codex_first = codex_answer(new, admitted, "first accounting answer")
    codex_second, request = finish_second_round_with_permission(lab, new, codex_first, permission)
    codex_task = codex_first["task_id"]
    original_codex = codex_originals(lab, new, codex_first, codex_second, request)
    codex_ledger = report_codex(lab, codex_task)
    assert_two_round_ledger(lab, codex_ledger, codex_first, codex_second)
    codex_audit = audit_snapshot(new)
    business = codex_business_bytes(trace)
    assert [json.loads(value).get("method") for value in business] == [
        "thread/start", "turn/start", "turn/start", None,
    ]
    source = new.call("info", section="source")
    record_property("source_set_sha256", source["source_set_sha256"])
    assert new.close() == 0
    codex_evidence = codex_evidence_manifest(lab)
    original_identity = codex_lock_identity(lab, codex_task)
    import_caller(lab)

    reopen = connect(lab, codex=True, tag="claude", env=trace.env)
    replay = reopen.call("dispatch", **args)
    assert replay["replayed"] and replay["operation_id"] == codex_first["operation_id"]
    assert_saved_round(reopen, codex_first, "first accounting answer")
    assert codex_originals(lab, reopen, codex_first, codex_second, request) == original_codex
    assert reopen.close() == 0

    uncompacted_root = lab.directory / "cold-uncompacted"
    later_sessions = {}
    with legacy_release():
        old = connect(lab)
        read_baseline_archive(old)
        for head, _, answer in initial_sessions.values():
            assert_saved_round(old, head, answer)
        check_legacy_originals(lab, old, pre_tasks, pre_originals)
        same_entries(codex_audit, audit_snapshot(old))
        assert {row["task_id"] for row in read_all(old, "tasks", "tasks")} == pre_tasks
        [caller_only] = report_codex(lab)["records"]
        assert caller_only["task_id"] is None and caller_only["total_tokens"] == 17
        for provider in ("kimi", "dsh"):
            later_sessions[provider] = legacy_round(lab, old, provider, stage="after", connection=2)
        old_head, old_session, _ = initial_sessions["kimi"]
        plan_acp(lab, "kimi", "legacy restart followup", answer="legacy resumed", connection=3,
                 session=old_session, resume=True)
        resumed = accepted(old.call("followup", task_id=old_head["task_id"],
                                    request_key="legacy-resumed-after", instruction="legacy restart followup"), "kimi")
        resumed_head = settled(old, old_head["task_id"])
        assert resumed_head["operation_id"] == resumed["operation_id"]
        after_tasks = pre_tasks | {head["task_id"] for head, _, _ in later_sessions.values()}
        after_originals = legacy_originals(lab, old, after_tasks)
        after_audit = audit_snapshot(old)
        assert old.close() == 0
        old_after = ledger_refs(lab, ("kimi", "dsh"))
        assert before < old_after
        restore(lab, save(lab, backups), uncompacted_root, backups)

    def assert_retained_codex_state():
        assert report_codex(lab, codex_task) == codex_ledger
        assert codex_evidence_manifest(lab) == codex_evidence
        assert db_read(lab, "PRAGMA user_version") == [(3,)]
        assert db_read(lab, "PRAGMA integrity_check") == [("ok",)]
        assert db_read(lab, "PRAGMA foreign_key_check") == []
        assert db_read(lab, """
            SELECT invocation_id,published_seq,input_sha256 FROM call_audit
            WHERE published_seq<=? ORDER BY published_seq
        """, (BASELINE["published_call_seq"],)) == frozen_audit

    next_mcp = connect(lab, codex=True, tag="claude", env=trace.env)
    read_baseline_archive(next_mcp)
    for head, _, answer in (*initial_sessions.values(), *later_sessions.values()):
        assert_saved_round(next_mcp, head, answer)
    assert_saved_round(next_mcp, resumed_head, "legacy resumed")
    assert_saved_round(next_mcp, codex_second, "second accounting answer")
    check_legacy_originals(lab, next_mcp, after_tasks, after_originals)
    same_entries(after_audit, audit_snapshot(next_mcp))
    assert ledger_refs(lab, ("kimi", "dsh")) == old_after
    assert codex_originals(lab, next_mcp, codex_first, codex_second, request) == original_codex
    assert_saved_round(next_mcp, codex_first, "first accounting answer")
    repeat = next_mcp.call("dispatch", **args)
    assert repeat["replayed"] and repeat["operation_id"] == codex_first["operation_id"]
    assert next_mcp.close() == 0
    assert_retained_codex_state()
    assert codex_lock_identity(lab, codex_task) == original_identity
    original_root_id, original_epoch = generation(lab)
    lock = codex_lock(lab, codex_task)
    original_token = lock.read_bytes()
    original_lock = lock.stat()

    cold_root = lab.directory / "cold"
    with legacy_release():
        cli_body(lab, "state", "compact", "--state-dir", state_root, "--backup-dir", backups)
        compat = save(lab, backups)
        restore(lab, compat, cold_root, backups)

    lab.root = uncompacted_root
    uncompacted = connect(lab, codex=True, env=trace.env)
    read_baseline_archive(uncompacted)
    for head, _, answer in (*initial_sessions.values(), *later_sessions.values()):
        assert_saved_round(uncompacted, head, answer)
    assert_saved_round(uncompacted, codex_first, "first accounting answer")
    assert_saved_round(uncompacted, codex_second, "second accounting answer")
    repeat = uncompacted.call("dispatch", **args)
    assert repeat["replayed"] and repeat["operation_id"] == codex_first["operation_id"]
    assert uncompacted.close() == 0
    assert_retained_codex_state()
    assert codex_lock_identity(lab, codex_task)["token"] != original_identity["token"]
    assert len(lab.peers.received("codex", method="turn/start")) == 2
    assert lab.peers.events("codex", connection=2) == []
    assert codex_business_bytes(trace) == business
    assert sha256(ARCHIVE.read_bytes()).hexdigest() == BASELINE["archive_sha256"]

    lab.root = cold_root
    cold_id, cold_epoch = generation(lab)
    assert cold_id == original_root_id and cold_epoch > original_epoch
    restored_lock = codex_lock(lab, codex_task)
    assert not restored_lock.exists()
    cold = connect(lab, codex=True, env=trace.env)
    assert restored_lock.read_bytes() != original_token
    restored_identity = restored_lock.stat()
    assert (restored_identity.st_dev, restored_identity.st_ino) != (original_lock.st_dev, original_lock.st_ino)
    assert db_read(lab, "SELECT root_id,install_epoch FROM codex_extension") == [(cold_id, cold_epoch)]
    assert db_read(lab, "PRAGMA integrity_check") == [("ok",)]
    assert db_read(lab, "PRAGMA foreign_key_check") == []
    read_baseline_archive(cold)
    for head, _, answer in later_sessions.values():
        assert_saved_round(cold, head, answer)
    assert_saved_round(cold, resumed_head, "legacy resumed")
    assert_saved_round(cold, codex_first, "first accounting answer")
    assert_saved_round(cold, codex_second, "second accounting answer")
    check_legacy_originals(lab, cold, after_tasks, after_originals)
    same_entries(after_audit, audit_snapshot(cold))
    assert ledger_refs(lab, ("kimi", "dsh")) == old_after
    assert codex_originals(lab, cold, codex_first, codex_second, request) == original_codex
    assert report_codex(lab, codex_task) == codex_ledger
    assert codex_business_bytes(trace) == business
    sent = business_frames(lab)
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, optional=True),
        *turn_steps(turn_id=WRONG_TURN), *final_turn(lab, turn_id=WRONG_TURN, text="cold-lock round"),
    ], connection=2)
    fresh = accepted(cold.call("followup", task_id=codex_task, request_key="cold-new-key",
                               instruction="new round after restoring all evidence"), "codex")
    codex_answer(cold, fresh, "cold-lock round", turn_id=WRONG_TURN)
    assert cold.close() == 0
    assert business_frames(lab)[:-1] == sent
    assert business_frames(lab)[-1][2]["method"] == "turn/start"
    cold_bytes = codex_business_bytes(trace)
    assert cold_bytes[:len(business)] == business
    assert [json.loads(line)["method"] for line in cold_bytes[len(business):]] in [
        ["turn/start"], ["thread/resume", "turn/start"],
    ]
    for root in (state_root, uncompacted_root, cold_root):
        assert not (root / "maintenance.json").exists()
        assert not list(root.glob(".maintenance-*"))


@pytest.mark.parametrize("cut", ["before-write", "partial-write", "written-before-turn-binding", "bound-without-terminal"])
@pytest.mark.usefixtures("schema3_writer")
def test_legacy_archive_roundtrip_does_not_replay_an_unsettled_codex_action(
    lab, legacy_release, private_baseline_archive, cut,
):
    backups = lab.directory / "archives"
    backups.mkdir(mode=0o700)
    with legacy_release():
        restore(lab, private_baseline_archive, lab.root, backups)

    written = cut in {"written-before-turn-binding", "bound-without-terminal"}
    partial = cut == "partial-write"
    bound = cut == "bound-without-terminal"
    partial_fault = {"provider": "codex", "match": {"method": "turn/start"}, "mode": "partial", "prefix_bytes": 19}
    trace = NativeTrace(lab, write=partial_fault if partial else None)
    if bound:
        plan = [*opening(lab), *turn_steps(), {"gate": "switch", "fault": "switch-after-round-binding"}]
    elif written:
        plan = [*opening(lab), *turn_steps(before_reply="switch")[:2], {"exit": 17}]
        plan[-2]["fault"] = "switch-after-complete-write"
    elif partial:
        plan = opening(lab)
    else:
        plan = [{"gate": "switch", "fault": "switch-before-write"}, {"exit": 17}]
    lab.peers.plan("codex", plan)
    owner = connect(lab, codex=True, tag="claude", env=trace.env)
    receipt, args = begin_codex(owner, lab, key="pending-during-switch")
    task = receipt["task_id"]
    if partial:
        ready = trace.wait("before-write")
        values = ready["frame"]["params"]
        assert values["threadId"] == THREAD_ID
        assert db_read(lab, """
            SELECT thread_id,client_user_message_id FROM codex_task_turn WHERE operation_id=?
        """, (receipt["operation_id"],)) == [(THREAD_ID, values["clientUserMessageId"])]
        trace.release("before-write")
        fault = trace.wait("write-fault")
        assert fault["frame"] == ready["frame"] and fault["written"] == 19
    else:
        lab.peers.wait_gate("codex", "switch")
    expected_write = {
        "before-write": "not_started", "partial-write": "unknown",
        "written-before-turn-binding": "written", "bound-without-terminal": "written",
    }[cut]
    before = codex_head(owner, receipt, lambda head: head.get("write_status") == expected_write
                        and (not bound or bool(head.get("native_start_evidence")))
                        and (not partial or head.get("native_prompt_send_unknown") is True))
    assert bool(before["native_start_evidence"]) is bound and before["prompt_terminal"] is False
    [action_before] = details(owner, task, "actions")["actions"]
    details_before = details(owner, task, "turns")["turns"]
    if written or partial:
        [turn_before] = details_before
        assert ref(turn_before) == ref(before)
        assert turn_before["thread_id"] == THREAD_ID
        assert turn_before["native_turn_id"] == (TURN_ID if bound else None)
        assert action_before["write_status"] == expected_write
        assert action_before["attempt_no"] == 1
        assert action_before["evidence"]["write_ref"] and action_before["evidence"]["write_receipt_ref"]
    else:
        assert not details_before
        assert action_before["attempt_no"] == 0
    sent = business_frames(lab)
    written_bytes = codex_business_bytes(trace)
    if written:
        [request] = native_calls(lab, "turn/start")
        assert request["params"]["clientUserMessageId"] == turn_before["client_user_message_id"]
        assert len(sent) == 1
    else:
        assert sent == []
    if partial:
        assert written_bytes[-1] == bytes.fromhex(fault["prefix_hex"])
        assert not written_bytes[-1].endswith(b"\n")
    owner.kill()
    # The gate also exits on EOF. Wait for the actual peer to exit before switching versions.
    eventually(lambda: lab.peers.events("codex"), lambda rows: any(row["event"] == "exit" for row in rows))

    with legacy_release():
        legacy = connect(lab)
        tasks = read_all(legacy, "tasks", "tasks")
        assert {row["task_id"] for row in tasks} == {
            sample["turns"][0]["task_id"] for sample in BASELINE["samples"].values()
        }
        assert legacy.close() == 0
        backup = save(lab, backups)
        cold_root = lab.directory / "cold-unsettled"
        restore(lab, backup, cold_root, backups)
    lab.root = cold_root

    in_progress = frame("turn-started", turn_id=TURN_ID)["params"]["turn"]
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[in_progress] if bound else []]),
    ], connection=2)
    recovered = connect(lab, codex=True, env=trace.env)
    if written:
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
        [query] = lab.peers.received("codex", connection=2, method="thread/turns/list")
        assert query["params"]["threadId"] == THREAD_ID
    after = codex_head(recovered, receipt, lambda head: bool(head.get("observation_end_basis")))
    assert ref(after) == ref(before)
    assert after["prompt_terminal"] is False
    assert after["native_start_evidence"] == before["native_start_evidence"]
    assert after["write_status"] == ("not_written" if cut == "before-write" else expected_write)
    if (written and not bound) or partial:
        assert after["acceptance"] == "native_prompt_send_unknown"
        assert after["native_prompt_send_unknown"] is True
    else:
        assert after["native_prompt_send_unknown"] is False
    assert wait_original(recovered, after, "unknown")["operation_id"] == receipt["operation_id"]
    replay = recovered.call("dispatch", **args)
    assert replay["replayed"] and ref(replay) == ref(before)
    assert replay["request_key"] == args["request_key"]
    [action_after] = details(recovered, task, "actions")["actions"]
    assert action_after["action_id"] == action_before["action_id"]
    assert action_after["attempt_no"] == action_before["attempt_no"]
    assert action_after["target"] == action_before["target"]
    assert action_after["write_status"] == after["write_status"]
    for field in ("write_ref", "write_receipt_ref"):
        if saved := action_before["evidence"].get(field):
            assert action_after["evidence"][field] == saved
            raw = codex_original(lab, saved, bound_to={
                **ref(before), "action_id": action_before["action_id"],
            })
            assert raw["method"] == "turn/start"
    actual_turns = details(recovered, task, "turns")["turns"]
    assert len(actual_turns) == len(details_before)
    for original, retained in zip(details_before, actual_turns, strict=True):
        for key in ("task_id", "operation_id", "turn_id", "thread_id", "native_turn_id",
                    "connection_id", "client_user_message_id", "terminal_kind", "native_binding"):
            assert retained[key] == original[key], (key, retained, original)
    if bound:
        original = codex_original(lab, after["native_start_evidence"]["native_record_ref"], bound_to=ref(after))
        assert original["frame"]["params"]["turn"]["id"] == TURN_ID
    if cut != "before-write":
        declined = recovered.call("followup", task_id=task, request_key="not-a-replay",
                                  instruction="original outcome still unresolved")
        assert declined["code"] in {"operation_unsettled", "recovery_unavailable"}, declined
        assert declined["this_call_may_have_sent"] is False
    assert recovered.close() == 0
    assert business_frames(lab) == sent
    assert codex_business_bytes(trace) == written_bytes


@pytest.mark.parametrize("damage", ["missing-lock", "wrong-token", "wrong-inode", "false-install-epoch"])
def test_untrusted_codex_lock_keeps_results_readable_but_refuses_new_write(lab, damage):
    trace = NativeTrace(lab)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab, text="retained with bad lock")])
    owner = connect(lab, codex=True, env=trace.env)
    admitted, args = begin_codex(owner, lab, key="completed-before-lock-damage")
    head = codex_answer(owner, admitted, "retained with bad lock")
    task = head["task_id"]
    [action] = details(owner, task, "actions")["actions"]
    assert owner.close() == 0
    traffic = trace.traffic()
    lock = codex_lock(lab, task)
    if damage == "wrong-token":
        original = lock.read_bytes()
        lock.write_bytes(bytes([ord("0") if original[0] != ord("0") else ord("1")]) + original[1:])
    elif damage == "wrong-inode":
        previous = lock.rename(lab.directory / "previous-codex.lock")
        lock.write_bytes(previous.read_bytes())
        lock.chmod(0o600)
        assert lock.stat().st_ino != previous.stat().st_ino
    else:
        lock.unlink()
        if damage == "false-install-epoch":
            # Change only the counter, leaving the maintenance lock's inode in place.
            write_database(lab, "UPDATE state_meta SET install_epoch=install_epoch+1")

    candidate = connect(lab, codex=True, env=trace.env)
    assert_saved_round(candidate, head, "retained with bad lock")
    replay = candidate.call("dispatch", **args)
    assert replay["replayed"] and ref(replay) == ref(head)
    refused(candidate.call("followup", task_id=task, request_key="new-under-bad-lock",
                           instruction="must not reach the native thread"), "recovery_unavailable")
    assert db_read(lab, "SELECT 1 FROM codex_operation WHERE request_key='new-under-bad-lock'") == []
    [retained] = details(candidate, task, "actions")["actions"]
    assert action_snapshot(retained) == action_snapshot(action)
    assert candidate.close() == 0
    assert trace.traffic() == traffic


def test_unknown_codex_extension_version_rejects_start_without_using_native_peers(lab):
    trace = NativeTrace(lab)
    candidate = connect(lab, codex=True, env=trace.env)
    assert candidate.close() == 0
    [version] = db_read(lab, "SELECT version FROM codex_extension")
    write_database(lab, "UPDATE codex_extension SET version=version+1")
    rejected = connect(lab, codex=True, env=trace.env, ready=False)
    assert rejected.close() != 0
    assert "extension version" in rejected.stderr.read_text(encoding="utf-8").lower()
    assert db_read(lab, "SELECT version FROM codex_extension") == [(version[0] + 1,)]
    assert trace.traffic() == []


def test_rejected_same_root_switch_keeps_both_archive_cutpoints(
    lab, legacy_release, private_baseline_archive, schema3_writer,
):
    backups = lab.directory / "archives"
    backups.mkdir(mode=0o700)
    state_root = lab.root
    lab.env["KIMI_CODE_HOME"] = str(lab.home / ".kimi-code")
    Path(lab.env["KIMI_CODE_HOME"]).mkdir(mode=0o700)
    with legacy_release():
        restore(lab, private_baseline_archive, state_root, backups)
        legacy = connect(lab)
        read_baseline_archive(legacy)
        tasks = {row["task_id"] for row in read_all(legacy, "tasks", "tasks")}
        originals = legacy_originals(lab, legacy, tasks)
        audit_before = audit_snapshot(legacy)
        assert legacy.close() == 0
        pre = save(lab, backups)
    pre_hash = sha256(Path(pre).read_bytes()).hexdigest()
    root_id, pre_epoch = generation(lab)
    trace = NativeTrace(lab)

    lab.peers.plan("codex", two_round_plan(lab))
    candidate = connect(lab, codex=True, tag="claude", env=trace.env)
    after_cut, _, answer = legacy_round(lab, candidate, "kimi", stage="fallback-after", connection=1)
    first, second, args = complete_two_round_usage(lab, candidate, key="fallback-codex")
    codex_task = first["task_id"]
    ledger = report_codex(lab, codex_task)
    assert_two_round_ledger(lab, ledger, first, second)
    codex_after = codex_originals(lab, candidate, first, second)
    audit_after = audit_snapshot(candidate)
    legacy_after = legacy_originals(lab, candidate, tasks | {after_cut["task_id"]})
    assert candidate.close() == 0
    traffic = trace.traffic()

    # Check both directions on real generations without changing the archive source.
    probe_archive = save(lab, backups)
    lab.root = lab.directory / "compat-probe"
    restore(lab, probe_archive, lab.root, backups)
    with use_command(lab, schema3_writer):
        rejected = connect(lab, ready=False)
        assert rejected.close() != 0
        assert "explicit state migrate" in rejected.error_output()
        assert db_read(lab, "PRAGMA user_version") == [(3,)]
        lab.root = lab.directory / "compat-probe-v4"
        current = connect(lab)
        assert current.close() == 0
    with legacy_release():
        rejected = connect(lab, ready=False)
        assert rejected.close() != 0
        assert "Not a v0.2.3 state directory" in rejected.error_output()
        assert db_read(lab, "PRAGMA user_version") == [(4,)]

    lab.root = state_root
    post_backups = lab.directory / "post-backups"
    post_backups.mkdir(mode=0o700)
    post = save(lab, post_backups)
    post_hash = sha256(Path(post).read_bytes()).hexdigest()
    assert pre_hash != post_hash

    old_root = lab.directory / "rollback"
    with legacy_release():
        restore(lab, pre, old_root, backups)
        lab.root = old_root
        before = connect(lab)
        read_baseline_archive(before)
        assert {row["task_id"] for row in read_all(before, "tasks", "tasks")} == tasks
        check_legacy_originals(lab, before, tasks, originals)
        retained_audit = audit_snapshot(before)
        same_entries(audit_before, retained_audit)
        assert not {after_cut["operation_id"], first["operation_id"], second["operation_id"]} & {
            row["operation_id"] for row in retained_audit.values()
        }
        assert before.close() == 0
        assert generation(lab)[0] == root_id and generation(lab)[1] > pre_epoch

    lab.root = lab.directory / "post-copy"
    restore(lab, post, lab.root, post_backups)
    preserved = connect(lab, codex=True, env=trace.env)
    assert_saved_round(preserved, after_cut, answer)
    assert_saved_round(preserved, first, "first accounting answer")
    assert_saved_round(preserved, second, "second accounting answer")
    check_legacy_originals(lab, preserved, tasks | {after_cut["task_id"]}, legacy_after)
    same_entries(audit_after, audit_snapshot(preserved))
    replay = preserved.call("dispatch", **args)
    assert replay["replayed"] and ref(replay) == ref(first)
    assert codex_originals(lab, preserved, first, second) == codex_after
    assert report_codex(lab, codex_task) == ledger
    assert_two_round_ledger(lab, ledger, first, second)
    assert preserved.close() == 0
    assert generation(lab)[0] == root_id and generation(lab)[1] > pre_epoch
    assert trace.traffic() == traffic
    assert [sha256(Path(path).read_bytes()).hexdigest() for path in (pre, post)] == [pre_hash, post_hash]

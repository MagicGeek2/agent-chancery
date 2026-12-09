"""Reconcile a stranded native writer with its original operation."""

from datetime import UTC, datetime
import json
import os
from pathlib import Path
import re
import stat

from chancery.agents.routes import program_file_identity
from chancery.common import dumps, fingerprint, rpc_id, utc_now
from chancery.native.process import ProcessExit, StdioProcessTracker, native_writer_state, process_group_has_exited
from chancery.state import StateError
from chancery.state.codex_extension import evidence_ref
from chancery.state.codex_payload import decode_payload
from chancery.state.journal import JournalCorrupt, Member, _open_segment, validate_segment
from chancery.state.v026 import OperationRef
from chancery.state.v026_store import admissions
from .records import (
    by_scope, delivery, finish_observation, notify_due, operation_row, prompt_action, release_operation, set_outcome,
    task_row, transition_action, turn_row,
)


PROCESS_ALIVE = "original_native_process_alive"
PROCESS_EXITED = "original_native_process_exited"
PROCESS_EXIT_UNVERIFIED = "native_process_exit_unverified"
OTHER_TURN_ACTIVITY = "native_turn_execution_unverified"
PROCESS_EXIT_RECHECK = (PROCESS_ALIVE, PROCESS_EXIT_UNVERIFIED, OTHER_TURN_ACTIVITY)


class LegacyPromptEvidenceError(ValueError):
    """The old records cannot establish the original prompt's write and route."""


_PROMPT_SCOPE = ("task_id", "operation_id", "turn_id", "connection_id", "owner_epoch", "action_id", "attempt_no")
_RECEIPT_TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)", re.ASCII)


def _legacy_object(value, problem):
    try:
        value = json.loads(value)
    except (TypeError, ValueError, RecursionError) as exc:
        raise LegacyPromptEvidenceError(problem) from exc
    if not isinstance(value, dict):
        raise LegacyPromptEvidenceError(problem)
    return value


def _legacy_rpc(value):
    try:
        value = json.loads(value)
    except (TypeError, ValueError, RecursionError) as exc:
        raise LegacyPromptEvidenceError("Missing or invalid original prompt RPC ID") from exc
    if not rpc_id(value):
        raise LegacyPromptEvidenceError("Missing or invalid original prompt RPC ID")
    return value


def _legacy_receipt_time(stamp):
    if isinstance(stamp, str) and _RECEIPT_TIME.fullmatch(stamp):
        try:
            return datetime.fromisoformat(stamp).astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
        except ValueError:
            pass
    raise LegacyPromptEvidenceError("Invalid UTC timestamp of the original prompt write receipt")


def _matches(record, binding, keys):
    return all(type(record[key]) is type(binding[key]) and record[key] == binding[key] for key in keys)


def _legacy_attempts(action):
    number = action["attempt_no"]
    receipt = _legacy_object(action["receipt_json"], "Missing original prompt write receipt")
    history = receipt.pop("attempts", [])
    if (type(number) is not int or number < 1 or not isinstance(history, list)
            or len(history) != number - 1 or any(not isinstance(item, dict) for item in history)):
        raise LegacyPromptEvidenceError("The original prompt's attempt history is incomplete")
    current = {**receipt, "attempt_no": number, "phase": action["phase"]}
    for expected, item in enumerate([*history, current], 1):
        if type(item.get("attempt_no")) is not int or item["attempt_no"] != expected:
            raise LegacyPromptEvidenceError("The original prompt's attempt history is ambiguous")
        status = item.get("write_status")
        phase = item.get("phase")
        if not (status == "written" and phase in ("sent", "confirmed")
                or status == "not_written" and phase == "not_sent"):
            raise LegacyPromptEvidenceError(f"The write status of original prompt attempt {expected} is unresolved")
        yield item


def _legacy_codex_receipt(db, binding, attempt):
    ref = attempt.get("write_receipt_ref")
    if not isinstance(ref, dict) or type(ref.get("event_id")) is not int:
        raise LegacyPromptEvidenceError("Missing Codex post-write evidence reference")
    # The old native-record envelope defaulted to observer. Its separate
    # transport_receipt projection is written later and references this row.
    saved = db.execute("SELECT * FROM codex_evidence WHERE event_id=?", (ref["event_id"],)).fetchone()
    if (saved is None or saved["kind"] != "native_record" or saved["category"] != "observer"
            or evidence_ref(saved) != ref or not _matches(saved, binding, _PROMPT_SCOPE)):
        raise LegacyPromptEvidenceError("Codex write receipt does not match the original prompt attempt")
    raw = _legacy_object(decode_payload(db, saved), "Codex write receipt failed payload verification")
    frame = raw.get("frame")
    method, status = "turn/start", attempt["write_status"]
    if (raw.get("provider") != "codex" or raw.get("direction") != "local" or raw.get("method") != method
            or not _matches({key: raw.get(key) for key in _PROMPT_SCOPE}, binding, _PROMPT_SCOPE)
            or raw.get("thread_id") != binding["thread_id"]
            or raw.get("native_turn_id") not in (None, binding["native_turn_id"])
            or not isinstance(frame, dict) or frame.get("write_status") != status
            or not _matches({"rpc_id": frame.get("rpc_id")}, binding, ("rpc_id",))
            or not _matches({"rpc_id": attempt.get("rpc_id")}, binding, ("rpc_id",))
            or frame.get("write_ref") != attempt.get("write_ref")):
        raise LegacyPromptEvidenceError("Codex evidence does not confirm the original turn/start write result")
    return {"ref": ref, "recorded_at": _legacy_receipt_time(saved["recorded_at"]), "sha256": saved["sha256"],
            "attempt_no": binding["attempt_no"], "direction": "local", "method": method, "write_status": status}


def _legacy_kimi_receipt(db, source, binding, attempt):
    ref = attempt.get("write_ref")
    if not isinstance(ref, dict) or type(ref.get("seq")) is not int:
        raise LegacyPromptEvidenceError("Missing Kimi post-write evidence reference")
    scope = ("task_id", "operation_id", "turn_id", "connection_id")
    saved = db.execute("SELECT * FROM native_event WHERE task_id=? AND seq=?",
                       (binding["task_id"], ref["seq"])).fetchone()
    status = attempt["write_status"]
    disposition = "action_write_receipt" if status == "written" else "prompt_not_sent"
    if (saved is None or (saved["origin"], saved["direction"], saved["disposition"]) != (
            "write_receipt", "local", disposition) or saved["rpc_id_json"] is not None
            or not _matches(saved, binding, scope)):
        raise LegacyPromptEvidenceError("Kimi write receipt index does not match the original prompt attempt")
    member_row = db.execute("SELECT * FROM native_member WHERE task_id=? AND first_seq=?",
                            (binding["task_id"], saved["member_first_seq"])).fetchone()
    if member_row is None:
        raise LegacyPromptEvidenceError("Missing committed Kimi write receipt member")
    member = Member(**member_row)
    try:
        validate_segment(binding["task_id"], member.file_rel)
        member._check_location(member.file_rel)
        # The old action sender appends each write result as its own member.
        if member.record_count != 1 or member.ref(saved) != ref or saved["member_ordinal"] != ref["member_ordinal"]:
            raise JournalCorrupt("Native write receipt reference mismatch")
        fd = _open_segment(source / "store" / member.file_rel, os.O_RDONLY)
        try:
            raw = member.read_records(fd)[ref["member_ordinal"]]
        finally:
            os.close(fd)
    except (IndexError, JournalCorrupt, OSError, StateError, TypeError, ValueError) as exc:
        raise LegacyPromptEvidenceError("Kimi write receipt failed journal verification") from exc
    keys = (*scope[1:], "action_id", "attempt_no")
    if (not _matches({key: raw.get(key) for key in keys}, binding, keys)
            or (raw["origin"], raw["direction"], raw["time_utc"], raw.get("write_status")) != (
                "write_receipt", "local", saved["time_utc"], status) or raw["raw"] is not None):
        raise LegacyPromptEvidenceError("Kimi journal does not confirm the original session/prompt write result")
    return {"ref": ref, "recorded_at": _legacy_receipt_time(saved["time_utc"]), "sha256": member.sha256,
            "attempt_no": binding["attempt_no"], "direction": "local", "method": "session/prompt",
            "write_status": status}


def _legacy_route_path(route, provider):
    if (not isinstance(route, dict) or set(route) != {"entry_id", "path"}
            or not isinstance(route["entry_id"], str) or not re.fullmatch(r"[0-9a-f]{64}", route["entry_id"])
            or not isinstance(route["path"], str) or not os.path.isabs(route["path"])):
        raise LegacyPromptEvidenceError(f"Missing original local {provider} executable and route binding")
    return route["path"]


_NATIVE_PROGRAM_HEADERS = {
    b"\x7fELF", b"\xfe\xed\xfa\xce", b"\xce\xfa\xed\xfe", b"\xfe\xed\xfa\xcf", b"\xcf\xfa\xed\xfe",
    b"\xca\xfe\xba\xbe", b"\xbe\xba\xfe\xca", b"\xca\xfe\xba\xbf", b"\xbf\xba\xfe\xca",
}
_LAUNCHER_LIMIT = 64 * 1024
_CODEX_RELEASE_SUFFIX = r"(?:-(?:aarch64|x86_64)-(?:apple-darwin|unknown-linux-(?:gnu|musl)))?"
_PROGRAM_NAMES = {
    ("codex", "standalone"): re.compile("codex-app-server" + _CODEX_RELEASE_SUFFIX),
    ("codex", "cli"): re.compile("codex" + _CODEX_RELEASE_SUFFIX),
    ("kimi", "acp"): re.compile(r"kimi(?:-code)?"),
}


def _legacy_file_prefix(path, size):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OSError("Program evidence is not a regular file")
        return os.pread(fd, size, 0)
    finally:
        os.close(fd)


def _legacy_codex_npm_launcher(path):
    # The package's codex.js dispatches to its local vendor binary, with a
    # platform package or an older embedded vendor directory supplying it.
    if path.name != "codex.js" or path.parent.name != "bin" or path.parent.parent.name != "codex":
        return None
    package = path.parent.parent
    data = _legacy_file_prefix(package / "package.json", _LAUNCHER_LIMIT + 1)
    try:
        manifest = json.loads(data) if len(data) <= _LAUNCHER_LIMIT else {}
    except (ValueError, RecursionError):
        return None
    if not isinstance(manifest, dict) or manifest.get("name") != "@openai/codex":
        return None
    bin_entry = manifest.get("bin")
    if isinstance(bin_entry, dict):
        bin_entry = bin_entry.get("codex")
    if bin_entry not in ("bin/codex.js", "./bin/codex.js"):
        return None
    launcher = _legacy_file_prefix(path, _LAUNCHER_LIMIT + 1)
    if (len(launcher) > _LAUNCHER_LIMIT or not launcher.startswith(b"#!/usr/bin/env node\n")
            or not all(marker in launcher for marker in (
                b'// Unified entry point for the Codex CLI.', b'from "node:child_process"',
                b'"vendor"', b'"codex"', b'spawn(binaryPath, process.argv.slice(2)',
            ))):
        return None
    platform, arch = os.uname().sysname.lower(), os.uname().machine
    release_arch = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "x64"}.get(arch)
    if release_arch is None or platform not in ("darwin", "linux"):
        return None
    triple = ("aarch64" if release_arch == "arm64" else "x86_64") + (
        "-apple-darwin" if platform == "darwin" else "-unknown-linux-musl")
    platform_package = f"codex-{platform}-{release_arch}"
    roots = (package / "node_modules" / "@openai" / platform_package, package.parent / platform_package, package)
    for root in roots:
        for vendor in (root / "vendor" / triple / "bin" / "codex", root / "vendor" / triple / "codex" / "codex"):
            if vendor.is_file():
                vendor = vendor.resolve(strict=True)
                if os.access(vendor, os.X_OK) and _legacy_file_prefix(vendor, 4) in _NATIVE_PROGRAM_HEADERS:
                    return {"kind": "codex_npm_launcher", "native_file_identity": program_file_identity(vendor)}
                return None
    return None


def _legacy_program_evidence(path, provider, mode):
    """Screen the recorded executable against known local launch forms without running it."""
    try:
        executable = Path(path).resolve(strict=True)
        identity = program_file_identity(executable)
    except (OSError, RuntimeError, ValueError):
        identity = None
    if identity is None or not os.access(executable, os.X_OK):
        raise LegacyPromptEvidenceError(f"Original {provider} executable is missing or cannot be read")
    try:
        evidence = None
        if (_PROGRAM_NAMES[provider, mode].fullmatch(executable.name)
                and _legacy_file_prefix(executable, 4) in _NATIVE_PROGRAM_HEADERS):
            evidence = {"kind": "native_executable"}
        elif (provider, mode) == ("codex", "cli"):
            evidence = _legacy_codex_npm_launcher(executable)
        if evidence is not None and program_file_identity(path) == identity:
            return {**evidence, "file_identity": identity}
    except (OSError, RuntimeError, ValueError) as exc:
        raise LegacyPromptEvidenceError(f"Original {provider} executable could not be verified") from exc
    raise LegacyPromptEvidenceError(f"Original {provider} executable uses an unverified launcher")


def _legacy_codex_route(db, turn, binding, native, target):
    connection = db.execute("SELECT owner_epoch FROM codex_connection WHERE task_id=? AND connection_id=?",
                            (binding["task_id"], binding["connection_id"])).fetchone()
    if not connection or not _matches(connection, binding, ("owner_epoch",)):
        raise LegacyPromptEvidenceError("Codex prompt is not bound to its original writer connection")
    thread = turn["thread_id"]
    client_message = turn["client_user_message_id"]
    if not thread or not client_message or (target.get("thread_id"), target.get("client_user_message_id")) != (
            thread, client_message):
        raise LegacyPromptEvidenceError("Missing or mismatched original Codex thread or client message")
    binding.update(thread_id=thread, native_turn_id=turn["native_turn_id"], client_user_message_id=client_message)
    route = native.get("agent_route")
    path = _legacy_route_path(route, "Codex")
    program = native.get("program")
    if (not isinstance(program, dict) or set(program) != {"mode", "path", "version"} or program["path"] != path
            or program["mode"] not in ("standalone", "cli")
            or not (program["version"] is None or isinstance(program["version"], str))):
        raise LegacyPromptEvidenceError("Original Codex program does not match a private stdio launch")
    # These are the exact arguments chosen by the old driver for the saved mode.
    args = (["--listen", "stdio://", "--session-source", "exec"] if program["mode"] == "standalone"
            else ["app-server", "--listen", "stdio://"])
    return {"kind": "codex_private_stdio", "agent_route": route, "program": program, "args": args,
            "executable": _legacy_program_evidence(path, "codex", program["mode"])}


def _legacy_kimi_route(db, turn, binding, native, target):
    connection = db.execute("""
        SELECT a.owner_epoch,a.home_ref,a.session_key,a.facts_json,s.native_session_id,s.log_root_ref
        FROM attachment a JOIN native_session s USING (task_id,session_key,home_ref)
        WHERE a.task_id=? AND a.connection_id=? AND s.provider='kimi'
    """, (binding["task_id"], binding["connection_id"])).fetchone()
    if (not connection or not _matches(connection, binding, ("owner_epoch",)) or not connection["native_session_id"]
            or (turn["session_key"], target.get("session_key"), target.get("native_session_id")) != (
                connection["session_key"], connection["session_key"], connection["native_session_id"])
            or not _matches({"rpc_id": target.get("rpc_id")}, binding, ("rpc_id",))):
        raise LegacyPromptEvidenceError("Kimi prompt is not bound to the original ACP connection and session")
    binding.update(session_key=connection["session_key"], native_session_id=connection["native_session_id"],
                   session_prompt_seq=turn["session_prompt_seq"])
    facts = _legacy_object(connection["facts_json"], "Missing original Kimi ACP attachment facts")
    method = facts.get("session_start_method")
    initialized, session = facts.get("initialization_ref"), facts.get("session_start_basis")
    if (set(facts) != {"agent_route", "session_start_method", "initialization_ref", "session_start_basis"}
            or method not in ("session/new", "session/load") or session != native.get("session_start_basis")
            or not all(isinstance(ref, dict) and type(ref.get("seq")) is int for ref in (initialized, session))
            or initialized["seq"] >= session["seq"]):
        raise LegacyPromptEvidenceError("Missing or ambiguous Kimi ACP initialization or session binding")
    for ref in (initialized, session):
        saved = db.execute("""
            SELECT e.*,m.file_rel,m.first_seq,m.byte_offset,m.byte_length,m.sha256,m.record_count
            FROM native_event e JOIN native_member m ON e.task_id=m.task_id AND e.member_first_seq=m.first_seq
            WHERE e.task_id=? AND e.connection_id=? AND e.seq=? AND e.turn_id IS NULL
              AND e.origin='acp' AND e.direction='in' AND e.disposition='initialization_response'
        """, (binding["task_id"], binding["connection_id"], ref["seq"])).fetchone()
        if saved is None or any(saved[key] != ref.get(key) for key in (
                "file_rel", "first_seq", "member_ordinal", "byte_offset", "byte_length", "sha256", "record_count")):
            raise LegacyPromptEvidenceError("Kimi ACP initialization or session reference belongs to another connection")
    route = facts.get("agent_route")
    path = _legacy_route_path(route, "Kimi")
    home = connection["home_ref"]
    if (not os.path.isabs(home) or connection["log_root_ref"] != os.path.join(home, "sessions")
            or route["entry_id"] != fingerprint(["kimi", home, ""])):
        raise LegacyPromptEvidenceError("Kimi ACP route has no matching original local home")
    return {"kind": "kimi_acp_stdio", "agent_route": route, "args": ["acp"], "home_ref": home,
            "session_start_method": method, "initialization_ref": initialized, "session_start_basis": session,
            "executable": _legacy_program_evidence(path, "kimi", "acp")}


def legacy_written_prompt(db, source, row):
    """Read v0.2.5's own post-write evidence from its original connection."""
    provider = row["provider"]
    if provider == "codex":
        actions, turns = "codex_action", "codex_task_turn"
    elif provider == "kimi":
        actions, turns = "action", "turn"
    else:
        raise LegacyPromptEvidenceError("No verified local execution route for this legacy provider")
    operation = row["operation_id"]
    turn = db.execute(f"SELECT * FROM {turns} WHERE operation_id=?", (operation,)).fetchone()
    action = db.execute(f"SELECT * FROM {actions} WHERE operation_id=? AND kind='prompt'", (operation,)).fetchone()
    scope = ("task_id", "operation_id", "turn_id")
    if (turn is None or action is None or not _matches(turn, row, (*scope, "connection_id"))
            or not _matches(action, row, (*scope, "action_id"))):
        raise LegacyPromptEvidenceError("Missing or mismatched original prompt action and turn")
    native = _legacy_object(turn["native_binding_json"], "Missing original native turn binding")
    target = _legacy_object(action["target_json"], "Missing original prompt target")
    epoch = native.get("owner_epoch")
    binding = {key: row[key] for key in (*scope, "connection_id", "action_id", "provider")}
    binding.update(owner_epoch=epoch, attempt_no=action["attempt_no"], rpc_id=_legacy_rpc(turn["prompt_rpc_json"]))
    if (type(epoch) is not int or epoch < 1 or not _matches(
            {key: target.get(key) for key in ("connection_id", "owner_epoch")}, binding, ("connection_id", "owner_epoch"))):
        raise LegacyPromptEvidenceError("Original prompt target has a different connection or owner epoch")
    attempts = list(_legacy_attempts(action))
    if attempts[-1]["write_status"] != "written":
        raise LegacyPromptEvidenceError("The current original prompt attempt is not known written")
    if provider == "codex" and db.execute("""
        SELECT 1 FROM codex_evidence WHERE (task_id,turn_id,action_id)=(?,?,?)
          AND kind='write_receipt' AND category='transport_receipt'
          AND (attempt_no IS NULL OR attempt_no NOT BETWEEN 1 AND ?) LIMIT 1
    """, (binding["task_id"], binding["turn_id"], binding["action_id"], binding["attempt_no"])).fetchone():
        raise LegacyPromptEvidenceError("Codex has another write receipt outside the recorded attempts")
    route = (_legacy_codex_route if provider == "codex" else _legacy_kimi_route)(db, turn, binding, native, target)
    receipts, unwritten = [], []
    for attempt in attempts:
        attempt_binding = {**binding, "attempt_no": attempt["attempt_no"]}
        receipt = (_legacy_codex_receipt(db, attempt_binding, attempt) if provider == "codex"
                   else _legacy_kimi_receipt(db, source, attempt_binding, attempt))
        if provider == "kimi" and receipt["ref"]["seq"] <= route["session_start_basis"]["seq"]:
            raise LegacyPromptEvidenceError("Kimi prompt write receipt precedes its original ACP session binding")
        (receipts if receipt["write_status"] == "written" else unwritten).append(receipt)
    return {"binding": binding, "route": route, "receipts": receipts, "unwritten_attempts": unwritten}


def writer_needs_exit_census(identity):
    if not isinstance(identity, dict) or not isinstance(stdio := identity.get("stdio"), dict):
        return False
    keys, stdout = stdio.get("keys"), stdio.get("stdout_key")
    return ("members" not in stdio and isinstance(keys, list) and all(isinstance(key, str) for key in keys)
            and isinstance(stdout, str) and stdout in keys)


def _writer_state(identity):
    status = native_writer_state(identity)
    if (status is not ProcessExit.UNKNOWN or not writer_needs_exit_census(identity)
            or not process_group_has_exited(identity)):
        return status
    # Some launch records had private endpoints but no descendant snapshot.
    # Check for surviving holders, including reparented/detached writers.
    # An empty or incomplete launch census alone cannot prove their exit.
    stdio = identity["stdio"]
    tracker = StdioProcessTracker(identity, stdio["keys"], stdio["stdout_key"], stdout_witnessed=True)
    return tracker.observation_exit(rescan=True)[0]


def original_process(turn, epoch):
    if turn is None or turn["terminal_kind"] is not None:
        return None, ProcessExit.UNKNOWN
    binding = json.loads(turn["native_binding_json"])
    old_epoch = binding.get("owner_epoch")
    identity = binding.get("writer_process_identity")
    if type(old_epoch) is int and old_epoch < epoch and identity is not None:
        return identity, _writer_state(identity)
    return None, ProcessExit.UNKNOWN


def retain_capacity(db, task, op, identity, status):
    if status is ProcessExit.ALIVE:
        reason = PROCESS_ALIVE
    else:
        reason = PROCESS_EXIT_UNVERIFIED if identity is not None else "native_process_identity_unavailable"
    saved = json.loads(operation_row(db, op, task["provider"])["outcome_json"])
    if saved.get("capacity_hold_reason") != reason:
        set_outcome(db, op, provider=task["provider"], capacity_hold_reason=reason)


def process_exit_due(db, task, operation):
    if operation is None or operation["operation_id"] != task["current_operation_id"]:
        return False
    outcome = json.loads(operation["outcome_json"])
    if outcome.get("capacity_hold_reason") not in PROCESS_EXIT_RECHECK:
        return False
    turn = turn_row(db, operation["operation_id"], task["provider"])
    return (_bound_written_prompt(db, task["provider"], turn)
            and original_process(turn, task["owner_epoch"] + 1)[1] is ProcessExit.EXITED)


def _bound_written_prompt(db, provider, turn):
    if turn is None:
        return False
    if provider == "codex":
        return bool(turn["native_turn_id"])
    return delivery(prompt_action(db, turn["operation_id"], provider))["write_status"] == "written"


def unavailable_writer_exits(db, task):
    """Inspect the original bound writers while holding the task lock, outside SQLite's writer."""
    exited = {}
    for op in admissions.held_operations(db, task):
        turn = turn_row(db, op, task["provider"])
        if not _bound_written_prompt(db, task["provider"], turn):
            continue
        identity, status = original_process(turn, task["owner_epoch"] + 1)
        if identity is None:
            continue
        table = "codex_connection" if task["provider"] == "codex" else "attachment"
        connection = db.execute(f"SELECT owner_epoch FROM {table} WHERE task_id=? AND connection_id=?",
                                (task["task_id"], turn["connection_id"])).fetchone()
        binding = json.loads(turn["native_binding_json"])
        if connection is not None and connection["owner_epoch"] == binding["owner_epoch"]:
            exited[op] = (turn, identity, status)
    return exited


def settle_unavailable_operations(db, state, task, writers, *, abandoned, reason):
    """Settle held capacity using original evidence, with the task guard held by the caller."""
    provider, task_id = task["provider"], task["task_id"]
    operations = admissions.held_operations(db, task)
    active = task["active_operation_id"]
    if active is not None and active not in operations:
        operations.append(active)
    for op in operations:
        ref = OperationRef(provider, task_id, op)
        turn = turn_row(db, op, provider)
        prompt = prompt_action(db, op, provider)
        evidence = {
            "binding": {"state_root_id": state.state_root_id, "provider": provider, "task_id": task_id,
                        "operation_id": op, "turn_id": turn["turn_id"] if turn is not None else None},
            "source_ref": None, "observed_at": utc_now(), "reason": reason,
        }
        if turn is not None and turn["terminal_kind"] is not None:
            if not state.evidence_store.release_saved_terminal(db, ref, turn["turn_id"]):
                basis = {**evidence, "observed_at": turn["terminal_at"], "reason": "saved_original_native_terminal"}
                state.evidence_store.record_terminal(db, ref, turn["turn_id"], turn["terminal_kind"], basis)
            release_operation(db, task_id, op, provider)
            continue
        if op in writers and turn is not None:
            saved, identity, status = writers[op]
            if all(turn[key] == saved[key] for key in ("turn_id", "connection_id", "native_binding_json")):
                if status is ProcessExit.EXITED and record_process_exit(
                    db, state, task, turn, identity, after_local_retirement=True,
                ):
                    continue
                if status is not ProcessExit.EXITED:
                    retain_capacity(db, task, op, identity, status)
        if prompt is None:
            continue
        outcome = json.loads(operation_row(db, op, provider)["outcome_json"])
        receipt = json.loads(prompt["receipt_json"] or "{}")
        never_attempted = (
            prompt["phase"] == "intent" and prompt["attempt_no"] == 0 and not receipt.get("attempts")
            and (turn is None or provider == "codex" and turn["native_turn_id"] is None)
        )
        proven_unsent = (prompt["phase"] == "not_sent" and delivery(prompt)["write_status"] == "not_written"
                         and all(item.get("write_status") == "not_written" for item in receipt.get("attempts", ())))
        if (never_attempted or proven_unsent) and not outcome.get("native_prompt_send_unknown"):
            if never_attempted:
                prompt = transition_action(db, prompt, "not_sent", provider=provider, write_status="not_written")
            finish_observation(db, op, "interrupted", reason, provider=provider, supersede_unknown=True)
            state.evidence_store.record_not_sent(db, ref, {**evidence, "source_ref": prompt["action_id"]})
            release_operation(db, task_id, op, provider)
        elif delivery(prompt)["write_status"] == "unknown" or outcome.get("native_prompt_send_unknown"):
            state.evidence_store.mark_send_unknown(db, ref)
        elif abandoned and op not in writers:
            retain_capacity(db, task, op, None, ProcessExit.UNKNOWN)


def _released_turns(db, prefix, *, task_id=None, operation_id=None):
    turn_table, connection_table = ("codex_task_turn", "codex_connection") if prefix else ("turn", "attachment")
    query = f"""
        SELECT u.*, c.provider FROM v026_capacity c
        JOIN {prefix}operation o USING (provider,task_id,operation_id)
        JOIN {turn_table} u USING (task_id,operation_id)
        JOIN {connection_table} a USING (task_id,connection_id)
        JOIN {prefix}task t ON t.task_id=c.task_id
        WHERE c.state IN ('held','held_unknown') AND u.terminal_kind IS NULL
          AND json_type(o.outcome_json,'$.observation_end_basis.local_end')='object'
          AND json_type(u.native_binding_json,'$.writer_process_identity')='object'
          AND a.owner_epoch=json_extract(u.native_binding_json,'$.owner_epoch')
          AND t.active_operation_id IS NOT c.operation_id
          AND (t.owner_id IS NULL OR (t.current_operation_id<>c.operation_id AND t.owner_epoch>a.owner_epoch))
    """
    params = []
    if task_id is not None:
        query += " AND c.task_id=?"
        params.append(task_id)
    if operation_id is not None:
        query += " AND c.operation_id=?"
        params.append(operation_id)
    return db.execute(query, params).fetchall()


def reconcile_released_writers(state, *, task_id=None, check_due=None):
    """Check the original writer of a locally ended operation, even after a later followup."""
    changed = False
    for prefix in ("", "codex_"):
        with state.read() as db:
            candidates = [turn for turn in _released_turns(db, prefix, task_id=task_id)
                          if _bound_written_prompt(db, turn["provider"], turn)]
        for saved in candidates:
            if check_due is not None and not check_due(saved["turn_id"]):
                continue
            identity = json.loads(saved["native_binding_json"])["writer_process_identity"]
            if _writer_state(identity) is not ProcessExit.EXITED:
                continue
            # The process census runs outside the write lock. Revalidate the
            # original binding and slot before publishing terminal and release.
            with state.write(timeout=0.25) as db:
                current = _released_turns(db, prefix, task_id=saved["task_id"], operation_id=saved["operation_id"])
                if not current:
                    continue
                turn = current[0]
                if any(turn[key] != saved[key] for key in ("turn_id", "connection_id", "native_binding_json")):
                    continue
                if record_process_exit(db, state, task_row(db, turn["task_id"]), turn, identity,
                                       after_local_retirement=True):
                    changed = True
    return changed


def record_process_exit(db, state, task, turn, identity, *, after_local_retirement=False):
    """Publish the original stop and its capacity release in the same transaction."""
    if turn is None or turn["terminal_kind"] is not None:
        return False
    provider, op = task["provider"], turn["operation_id"]
    if not _bound_written_prompt(db, provider, turn):
        return False
    original = json.loads(turn["native_binding_json"])
    if original.get("writer_process_identity") != identity or identity is None:
        return False
    turn_id = turn["turn_id"]
    observed_at = utc_now()
    basis = {
        "reason": PROCESS_EXITED, "pid": identity["pid"], "process_birth": identity["birth"],
        "owner_epoch": original["owner_epoch"], "connection_id": turn["connection_id"], "observed_at": observed_at,
    }
    connection_table = "codex_connection" if provider == "codex" else "attachment"
    connection = db.execute(f"SELECT owner_epoch FROM {connection_table} WHERE task_id=? AND connection_id=?",
                            (task["task_id"], turn["connection_id"])).fetchone()
    if connection is None or connection["owner_epoch"] != original["owner_epoch"]:
        return False
    operation = OperationRef(provider, task["task_id"], op)
    evidence = {
        "binding": {"provider": provider, "task_id": operation.task_id, "operation_id": op, "turn_id": turn_id,
                    "state_root_id": state.state_root_id, "connection_id": turn["connection_id"],
                    "owner_epoch": original["owner_epoch"]},
        "observed_at": observed_at, "source_ref": None, "reason": PROCESS_EXITED,
        "writer_process_identity": identity,
    }
    rows = "codex_interaction" if provider == "codex" else "interaction"
    if writer_needs_exit_census(identity):
        evidence["writer_exit_basis"] = basis
        db.execute(f"""
            UPDATE {rows} SET state='unobservable' WHERE turn_id=?
              AND state IN ('pending','auto_pending','conflict','reply_written','reply_unknown')
        """, (turn_id,))
        finish_observation(db, op, "interrupted", PROCESS_EXITED, provider=provider, supersede_unknown=True)
        set_outcome(db, op, provider=provider, writer_exit_evidence=basis, capacity_hold_reason=None)
        state.evidence_store.record_outcome(db, operation, "unknown", evidence)
        # The existing capacity enum groups verified writer stops with other
        # execution ends. Keep the actual basis in the release evidence and
        # leave the original turn and native-terminal ledger untouched.
        state.evidence_store._release(db, operation, "native_terminal", evidence)
        release_operation(db, operation.task_id, op, provider)
        return True
    table = "codex_task_turn" if provider == "codex" else "turn"
    outcome = {**json.loads(turn["outcome_json"]), "stop_reason": "interrupted", "terminal_basis": basis}
    db.execute(f"""
        UPDATE {table} SET terminal_kind='native_stop',terminal_at=?,outcome_json=? WHERE turn_id=?
    """, (observed_at, dumps(outcome), turn_id))
    db.execute(f"""
        UPDATE {rows} SET state='ended' WHERE turn_id=?
          AND state IN ('pending','auto_pending','conflict','reply_written','reply_unknown','unobservable')
    """, (turn_id,))
    evidence["terminal_basis"] = basis
    if provider == "codex" and after_local_retirement:
        evidence["reconciled_after_local_retirement"] = True
    state.evidence_store.record_terminal(db, operation, turn_id, "native_stop", evidence)
    args = (dumps(evidence), provider, operation.task_id, op)
    db.execute("UPDATE v026_native_terminal SET evidence_json=? WHERE (provider,task_id,operation_id)=(?,?,?)", args)
    db.execute("UPDATE v026_capacity SET release_evidence_json=? WHERE (provider,task_id,operation_id)=(?,?,?)", args)
    cancel = by_scope(db, f"cancel:{op}", provider)
    if cancel is not None and cancel["turn_id"] == turn_id and cancel["phase"] == "sent":
        target = json.loads(cancel["target_json"])
        if (target.get("method"), target.get("pid"), target.get("process_birth")) == (
                "stop_original_process", identity["pid"], identity["birth"]):
            transition_action(db, cancel, "confirmed", provider=provider, receipt={"kind": "original_native_process_exit"})
    previous = json.loads(operation_row(db, op, provider)["outcome_json"])
    failed = previous["state"] == "failed"
    set_outcome(db, op, provider=provider,
                state="failed" if failed else "cancelled" if provider == "codex" else "interrupted",
                observation_end_basis=None, limitation=None, last_recorded_state=None, capacity_hold_reason=None)
    if not failed:
        state.evidence_store.record_outcome(db, operation, "unknown", evidence)
    release_operation(db, operation.task_id, op, provider)
    if provider != "codex":
        notify_due(db, op, "native_terminal")
    return True

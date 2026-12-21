"""Keep the published CLI and MCP surfaces runnable on a real Mode B store."""

import argparse
from collections import defaultdict
from hashlib import sha256
from itertools import product
import json
from pathlib import Path
import shlex
import sys
import tomllib
from uuid import uuid4

from chancery.agents.routes import resolve_routes
from chancery.api.modeb_info import entry_key, inventory, program_key
from chancery.api.schema import TOOL_SCHEMAS
from chancery.cli import COMMAND_MODULES, _parser
from chancery.common import fingerprint
from chancery.state.classify import MODEB_FORMAT, classify_root
from chancery.state.generation import open_state
from peers import codex_frames
from peers.control import BINARIES, startup_steps
from tests.contract.mcp_cases import chunk, eventually, native_result, prompt

EXPECTED_STATEFUL_MODEB_COMMANDS = {
    "serve", "close", "codex archive-legacy", "setup", "ps", "review", "quota", "control",
    "agents probe", "agents list", "agents alias", "agents note",
    "policy show", "policy edit", "policy default", "policy posture", "policy budget", "policy concurrency",
    "policy impact",
    "policy capability show", "policy capability set-tier", "policy capability ban", "policy capability unban",
    "policy override add", "policy override list", "policy override revoke",
    "hook watch", "hook consume", "hook identity", "hook catchup", "hook codex",
    "state init", "state backup", "state verify", "state restore", "state compact", "state recover",
    "state read", "state upgrade",
    "usage import", "usage report", "usage profiles", "usage economics", "usage estimate", "usage pacing",
    "subscription list", "subscription use", "subscription claim",
    "permission fetch",
    "issue add", "issue list", "issue show", "issue update", "issue merge",
}
# Group parsers select a leaf command. The three other commands need no state root.
EXPECTED_STATELESS_COMMANDS = {
    "agents", "policy", "hook", "state", "usage", "subscription", "permission", "issue", "release", "release use", "observations",
    "policy override", "policy capability", "codex",
    "observations list", "observations add", "observations confirm", "observations dismiss",
    "guide", "config", "seal-source",
}
EXPECTED_MCP_TOOLS = {
    "info", "list_delegates", "dispatch", "status", "wait", "tasks", "result", "followup",
    "steer", "cancel", "close", "respond", "artifact", "report_issue",
}
EXPECTED_MCP_ENUMS = {
    ("info", "section"): {"installation", "source", "calls", "policy", "agents", "quota", "guide"},
    ("info", "view"): {"full", "summary"},
    ("result", "section"): {
        "answer", "configuration", "actions", "turns", "usage", "diagnostics",
        "resource", "projection", "observation", "stderr", "transcript",
    },
    ("result", "view"): {"full", "summary"},
    ("result", "transcript_view"): {"summary", "native"},
    ("tasks", "view"): {"full", "summary"},
    ("tasks", "scope"): {"all", "mine"},
    ("tasks", "state_filter"): {"all", "active"},
}
SOURCE_STUBS = ("pending_mode_b_adapters", "requires its Mode B adapter", "Mode B activation requires")
RUNTIME_ERRORS = SOURCE_STUBS + (
    "pending_mode_b", "requires its Mode B", "requires the Mode B", "Unknown Mode B",
    "no such table", "no such column", "Unrecognized state database or schema version",
)
ANSWER = "Surface fixture answer."
COMMENTARY = "Read the offline fixture."
FOLLOWUP = "Surface fixture followup."
ISSUE = {"title": "Parity fixture", "symptom": "Fixture symptom", "impact": "Fixture impact",
         "category": "ux", "severity": "low", "request_key": "parity-first"}


def _commands(parser, prefix=()):
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                path = (*prefix, name)
                yield " ".join(path)
                yield from _commands(child, path)


def _view_enums(schemas):
    view_fields = {"section", "view", "transcript_view", "scope", "state_filter"}
    return {
        (name, field): set(schema["properties"][field]["enum"])
        for name, schema in schemas.items()
        for field in schema["properties"].keys() & view_fields
        if "enum" in schema["properties"][field]
    }


def test_cli_and_mcp_discovery_match_the_covered_surface():
    # _parser loads only the selected module's nested parsers.
    discovered_commands = {path for name in (None, *COMMAND_MODULES) for path in _commands(_parser(name))}
    assert not (EXPECTED_STATEFUL_MODEB_COMMANDS & EXPECTED_STATELESS_COMMANDS)
    assert discovered_commands == EXPECTED_STATEFUL_MODEB_COMMANDS | EXPECTED_STATELESS_COMMANDS
    assert set(TOOL_SCHEMAS) == EXPECTED_MCP_TOOLS
    assert _view_enums(TOOL_SCHEMAS) == EXPECTED_MCP_ENUMS


def test_no_modeb_stub_markers_in_source():
    repo = Path(__file__).resolve().parents[2]
    found = []
    for path in sorted((repo / "src/chancery").rglob("*.py")):
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            found.extend((str(path.relative_to(repo)), number, marker) for marker in SOURCE_STUBS if marker in line)
    assert not found


def _clean(output):
    assert not [marker for marker in RUNTIME_ERRORS if marker.casefold() in output.casefold()], output


class Surface:
    def __init__(self, lab):
        self.lab = lab
        self.commands = set()
        self.tools = set()
        self.enums = defaultdict(set)

    def cli(self, command, *args, **options):
        done = self.lab.cli(*command.split(), *args, **options)
        assert done.returncode == 0, (command, args, done.stdout, done.stderr)
        _clean(done.stdout + done.stderr)
        self.commands.add(command)
        return done.stdout

    def document(self, command, *args, **options):
        return json.loads(self.cli(command, *args, **options))

    def serve(self, *args, **options):
        self.mcp = self.lab.serve(*args, **options)
        greeting = self.mcp.greeting
        assert greeting["protocolVersion"] == "2024-11-05"
        assert greeting["serverInfo"]["name"] == "agent-chancery"
        self.commands.add("serve")
        reply = self.mcp.request("tools/list")
        assert "error" not in reply, reply
        listed = reply["result"]["tools"]
        assert len(listed) == len(EXPECTED_MCP_TOOLS)
        schemas = {tool["name"]: tool["inputSchema"] for tool in listed}
        assert schemas == TOOL_SCHEMAS
        assert _view_enums(schemas) == EXPECTED_MCP_ENUMS

    def call(self, tool, *, meta=None, **args):
        reply = self.mcp.request("tools/call", {
            "name": tool, "arguments": args, **({"_meta": meta} if meta is not None else {}),
        })
        assert "error" not in reply and reply["result"]["isError"] is False, (tool, args, reply)
        content, = reply["result"]["content"]
        assert content["type"] == "text"
        _clean(content["text"])
        body = json.loads(content["text"])
        assert isinstance(body, dict), body
        self.tools.add(tool)
        for field, value in args.items():
            if (tool, field) in EXPECTED_MCP_ENUMS:
                self.enums[tool, field].add(value)
        return body

    def stop(self):
        assert self.mcp.close() == 0, self.mcp.error_output()
        _clean(self.mcp.stderr.read_text(encoding="utf-8"))


def _plan_native(lab):
    thread, turn, second = codex_frames.THREAD_ID, codex_frames.TURN_ID, str(uuid4())
    rollout = Path(lab.env["CODEX_HOME"]) / "sessions" / "2026" / "01" / "01" / f"rollout-2026-01-01T00-00-00-{thread}.jsonl"
    rollout.parent.mkdir(parents=True)
    rows = [
        {"type": "session_meta", "payload": {"id": thread}},
        {"type": "turn_context", "payload": {"turn_id": turn}},
        {"type": "event_msg", "payload": {"type": "agent_message", "phase": "commentary", "message": COMMENTARY}},
    ]
    rollout.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    opening = codex_frames.initialize_steps()
    opening[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    start = codex_frames.thread_steps(lab.workspace)
    start[1]["send"]["result"]["thread"]["path"] = str(rollout)
    first = codex_frames.completed_steps(text=ANSWER)
    next_turn = codex_frames.completed_steps(turn_id=second, text=FOLLOWUP)
    items = {turn: [first[-1]["send"]["params"]["turn"]["items"]],
             second: [next_turn[-1]["send"]["params"]["turn"]["items"]]}

    def tokens(turn_id, completed_turns):
        last = {"totalTokens": 30, "inputTokens": 20, "outputTokens": 10,
                "cachedInputTokens": 0, "reasoningOutputTokens": 0}
        return {"send": {"method": "thread/tokenUsage/updated", "params": {
            "threadId": thread, "turnId": turn_id,
            "tokenUsage": {"total": {key: value * completed_turns for key, value in last.items()},
                           "last": last, "modelContextWindow": 475000},
        }}}

    lab.peers.plan("codex", [
        *opening, *start, *codex_frames.turn_steps(), *codex_frames.history_steps(lab.workspace, items=items),
        *codex_frames.agent_message_steps(text=COMMENTARY, phase="commentary"),
        {"stderr": "fixture stderr\n"}, {"gate": "steer"},
        *codex_frames.steer_steps("Check the fixture"),
        codex_frames.user_message_step(codex_frames.captured_parameter("steer-client-id"), text="Check the fixture"),
        codex_frames.callback_step("command-request", workspace=lab.workspace, rpc_id="approve"),
        {"recv": {"id": "approve", "result": {"decision": "accept"}}, "exact": True},
        tokens(turn, 1), *first, *codex_frames.turn_steps(turn_id=second, label="followup"),
        tokens(second, 2), *next_turn, {"gate": "keep-open"},
    ])
    session = "parity-kimi"
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session),
        prompt(session, "kimi-prompt", "Hold fixture"), chunk("kimi", session, "Starting fixture"),
        {"recv": {"method": "session/cancel", "params": {"sessionId": session}}},
        native_result("kimi-prompt", stopReason="cancelled"), {"gate": "cancelled"},
    ])


def _result(surface, task, section, **args):
    page = surface.call("result", task_id=task, section=section, limit=16000, **args)
    assert page["source"] == section and page["task_id"] == task
    assert page["offset"] == 0 and page["eof"]
    assert page["total_characters"] == len(page["text"])
    assert page["snapshot_sha256"] == sha256(page["text"].encode()).hexdigest()
    return page["text"] if section == "answer" else json.loads(page["text"])


def _host_event(surface, command, event, session, *, tool=None, body=None):
    data = {"hook_event_name": event, "session_id": session}
    if tool is not None:
        data.update(tool_name=f"mcp__fixture__{tool}", tool_use_id=f"parity-{tool}")
    if body is not None:
        data["tool_response"] = [{"type": "text", "text": json.dumps(body, ensure_ascii=False, separators=(",", ":"))}]
    return surface.cli(command, "--state-dir", surface.lab.root, "--service", "fixture", input=data)


def _exercise_mcp(surface):
    lab, call = surface.lab, surface.call
    _plan_native(lab)
    surface.serve("--claude-hook-wake", client_name="claude-code")
    assert classify_root(lab.root).generation_format == MODEB_FORMAT
    listed = call("list_delegates")
    assert listed["inventory_present"] and {"codex", "kimi"} <= {row["provider"] for row in listed["rows"]}
    session = str(uuid4())
    assert _host_event(surface, "hook identity", "PreToolUse", session, tool="dispatch") == ""
    dispatch = call("dispatch", provider="codex", workspace=str(lab.workspace), instruction="Read fixture",
                    request_key="parity-first", meta={"claudecode/toolUseId": "parity-dispatch"})
    task, op = dispatch["task_id"], dispatch["operation_id"]
    lab.peers.wait_gate("codex", "steer")
    head = call("status", task_id=task)
    assert head["operation_id"] == op and head["write_status"] == "written"
    turn = head["turn_id"]
    _host_event(surface, "hook identity", "PreToolUse", session, tool="tasks")
    for view, scope, state_filter in product(("full", "summary"), ("all", "mine"), ("all", "active")):
        # A session-bound dispatch is visible under mine only to that verified session.
        meta = {"claudecode/toolUseId": "parity-tasks"}
        tasks = call("tasks", view=view, scope=scope, state_filter=state_filter, meta=meta)["tasks"]
        assert [row["operation_id"] for row in tasks] == [op]
    resource = _result(surface, task, "resource")
    assert resource["attached"] and resource["native_session_id"] == codex_frames.THREAD_ID
    assert eventually(lambda: _result(surface, task, "stderr"), lambda row: row["bytes_received"] > 0)["observation"] == "live"
    lab.peers.release("codex", "steer")
    assert call("steer", task_id=task, instruction="Check the fixture", request_key="parity-steer")["state"] == "accepted"
    pending = eventually(lambda: call("status", task_id=task), lambda row: row["pending_requests"])
    permission, = pending["pending_requests"]
    approval = {"task_id": task, "request_id": permission["request_id"]}
    source = call("result", **approval)["snapshot_ref"]
    output = lab.directory / "permission.json"
    fetched = surface.document("permission fetch", "--snapshot-file", source["snapshot_file"], "--output", output,
                               "--task-id", task, "--request-id", permission["request_id"],
                               "--expected-source-sha256", source["source_snapshot_sha256"])
    assert fetched["ok"] and sha256(output.read_bytes()).hexdigest() == source["source_snapshot_sha256"]
    response = call("respond", **approval, option_id="accept", review_sha256=permission["review_sha256"],
                    source_snapshot_sha256=permission["source_snapshot_sha256"])
    assert response["write_status"] == "written"
    terminal = eventually(lambda: call("wait", task_id=task, seconds=0.2), lambda row: row["final"])
    assert terminal["turn_id"] == turn and terminal["business_outcome"] == "succeeded"

    assert _result(surface, task, "answer", turn_id=turn) == ANSWER
    assert _result(surface, task, "configuration", turn_id=turn, view="full")["effective"]
    assert _result(surface, task, "configuration", turn_id=turn, view="summary")["effective"]["fields"]
    assert any(row["kind"] == "steer" for row in _result(surface, task, "actions"))
    assert _result(surface, task, "turns", turn_id=turn)[0]["turn_id"] == turn
    assert _result(surface, task, "usage", turn_id=turn)["parts"]["total_tokens"] == 30
    assert _result(surface, task, "diagnostics", turn_id=turn)["terminal_basis"]
    assert _result(surface, task, "observation")["progress"]
    assert _result(surface, task, "projection")["operation_id"] == op
    summary = _result(surface, task, "transcript", turn_id=turn, transcript_view="summary")
    native = _result(surface, task, "transcript", turn_id=turn, transcript_view="native",
                     source_ref=summary["source_refs"][-1])
    assert {"kind": "message", "role": "commentary", "text": COMMENTARY} in native["entries"]

    assert task in _host_event(surface, "hook catchup", "UserPromptSubmit", session)
    _host_event(surface, "hook identity", "PreToolUse", session, tool="status")
    received = call("status", task_id=task, meta={"claudecode/toolUseId": "parity-status"})
    assert received["claude_wakeup"]["proofs"]
    assert _host_event(surface, "hook consume", "PostToolUse", session, tool="status", body=received) == ""
    assert _host_event(surface, "hook watch", "Stop", session) == ""
    codex_hook = {"hook_event_name": "UserPromptSubmit", "session_id": str(uuid4()), "turn_id": "parity-host-turn"}
    assert surface.cli("hook codex", "--state-dir", lab.root, input=codex_hook) == ""

    followup = call("followup", task_id=task, instruction="Read next fixture", request_key="parity-followup")
    second = eventually(lambda: call("wait", task_id=task, seconds=0.2),
                        lambda row: row["operation_id"] == followup["operation_id"] and row["final"])
    assert second["turn_id"] != turn and _result(surface, task, "answer", turn_id=second["turn_id"]) == FOLLOWUP
    assert call("close", task_id=task)["task_closed"]
    kimi = call("dispatch", provider="kimi", workspace=str(lab.workspace), instruction="Hold fixture",
                request_key="parity-cancel")["task_id"]
    eventually(lambda: call("status", task_id=kimi), lambda row: row["write_status"] == "written")
    assert call("cancel", task_id=kimi)["write_status"] == "written"
    stopped = call("wait", task_id=kimi, seconds=3)
    assert stopped["state"] == stopped["stop_reason"] == "cancelled"

    name, text = "artifact.txt", "Verified artifact. 🧭\n"
    (lab.workspace / name).write_text(text, encoding="utf-8")
    artifact = call("artifact", task_id=task, relative_path=name)
    assert artifact["eof"] and artifact["text"] == text
    issue = call("report_issue", **ISSUE)
    assert issue["status"] == "open" and issue["issue_id"] > 0

    assert "codex" in call("info", section="installation")["providers"]
    assert len(call("info", section="source")["source_set_sha256"]) == 64
    assert "dsh" in call("info", section="quota")["quotas"]
    assert call("info", section="agents")["delegates"]["inventory_present"]
    assert call("info", section="guide")["workflow"]
    full = call("info", section="policy", view="full")
    assert full["state_root_id"] == classify_root(lab.root).state_root_id
    assert call("info", section="policy", view="summary")["revision"] == full["revision"]
    names = {"dispatch", "followup", "close", "steer", "respond", "cancel", "report_issue",
             "claude_consume", "codex_prompt_submit"}
    audit = eventually(lambda: call("info", section="calls", limit=100),
                       lambda page: names <= {row["tool"] for row in page["records"]})
    assert audit["coverage"] == "mutations_host_proofs_failures_v1"
    assert surface.tools == EXPECTED_MCP_TOOLS
    assert surface.enums == EXPECTED_MCP_ENUMS
    surface.stop()
    return task, turn, issue["issue_id"]


def _exercise_ticket_watch(surface):
    lab = surface.lab
    native_session = "parity-dsh"
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=native_session),
        prompt(native_session, "watch-prompt", "Watch fixture"),
        chunk("dsh", native_session, "Terminal watch fixture"), native_result("watch-prompt", stopReason="end_turn"),
    ])
    env = {"KIMI_CODE_SESSION_ID": str(uuid4())}
    surface.serve("--caller-family", "kimi", client_name="kimi-code", env=env)
    receipt = surface.call("dispatch", provider="dsh", workspace=str(lab.workspace), instruction="Watch fixture",
                           request_key="parity-watch")
    notice = surface.document("hook watch", "--state-dir", lab.root, "--ticket", receipt["notification"]["ticket"], env=env)
    args = notice["read"]["arguments"]
    assert notice["ref"]["operation_id"] == receipt["operation_id"]
    original = surface.call("wait", **args)
    assert original["operation_id"] == receipt["operation_id"] and original["final"]
    surface.stop()


def _import_usage(surface, root):
    rollout = surface.lab.workspace / "usage.jsonl"
    stamp = "2026-01-01T00:00:00Z"
    rollout.write_text("\n".join(map(json.dumps, [
        {"type": "session_meta", "timestamp": stamp, "payload": {"id": "parity-usage"}},
        {"type": "event_msg", "timestamp": stamp, "payload": {
            "type": "token_count", "info": {"total_token_usage": {
                "input_tokens": 80, "output_tokens": 25, "total_tokens": 105,
            }},
        }},
    ])) + "\n", encoding="utf-8")
    imported = surface.document("usage import", "--state-dir", root, "--codex-rollout", rollout)
    assert imported["counts"]["inserted"] == 1


def _exercise_inspectors(surface, task, turn, issue_id):
    lab, document = surface.lab, surface.document
    state = ("--state-dir", lab.root)
    programs = ("--codex-binary", BINARIES["codex"], "--kimi-binary", BINARIES["kimi"],
                "--dsh-binary", BINARIES["dsh"], "--agy-binary", lab.directory / "missing-agy")
    inventory = document("agents probe", *state, "--cc-switch", "no", *programs)
    entry = next(row["entry_id"] for row in inventory["entries"] if row["family"] == "codex")
    assert document("agents alias", *state, "--entry", entry, "--set", "Fixture")["status"] == "updated"
    assert document("agents note", *state, "--entry", entry, "--set", "Offline parity")["status"] == "updated"
    saved = next(row for row in document("agents list", *state, "--json")["entries"] if row["entry_id"] == entry)
    assert saved["alias"]["value"] == "Fixture" and saved["note"]["value"] == "Offline parity"

    initial = document("policy show", *state)
    impact = document("policy impact", *state, "--deny-provider", "codex", "--json")
    assert impact["revision"] == initial["revision"] and impact["counts"]["newly_denied"] >= 1
    assert initial["permissions"]["codex"]["default"] == "native/native"
    editor = lab.directory / "edit-policy.py"
    editor.write_text("from pathlib import Path\nimport sys\np = Path(sys.argv[1])\n"
                      "p.write_text(p.read_text().replace('allowed = [\"native/native\", \"read-only/never\"]', "
                      "'allowed = [\"native/native\", \"read-only/never\", \"workspace-write/never\"]'))\n", encoding="utf-8")
    edited = surface.cli("policy edit", *state, input="yes\n", env={"EDITOR": shlex.join([sys.executable, str(editor)])})
    assert "Publish this policy?" in edited
    default = document("policy default", *state, "codex", "workspace-write/never")
    assert default["permissions"]["codex"]["default"] == "workspace-write/never"
    assert default["revision"] != initial["revision"]
    assert document("policy posture", *state, "kimi", "balanced", "--apply")["delegation"]["posture"]["kimi"]["tier"] == "balanced"
    budget = document("policy budget", *state, "codex", "--max-tokens-5h", "400", "--apply")
    assert budget["delegation"]["budget"]["codex"]["max_tokens_5h"] == 400
    pool = document("policy concurrency", *state, "--max-open", "8", "--apply")
    assert pool["delegation"]["concurrency"]["max_open"] == 8
    control = document("control", *state, *programs, "--json")
    assert control["policy"]["revision"] == pool["revision"]
    assert control["slots"]["max_open"] == 8
    assert control["native_quota"]["codex"]["freshness"] == "unobserved"
    added = document("policy override add", *state, "deny", "dsh", "--duration", "1h", "--apply", "--json")
    assert added["applied"] and added["override"]["status"] == "active"
    active, = document("policy override list", *state, "--json")["overrides"]
    assert active["id"] == added["override"]["id"]
    revoked = document("policy override revoke", *state, active["id"], "--apply", "--json")
    assert revoked["applied"] and revoked["override"]["status"] == "revoked"
    cap_before = document("policy capability show", *state, "--json")
    cap_tier = document("policy capability set-tier", *state, "--tier", "review",
                        "--qualified", "gpt-6.3-astra:high", "--apply", "--json")
    assert cap_tier["capabilities"]["tiers"][0]["id"] == "review"
    cap_ban = document("policy capability ban", *state, "--provider", "dsh", "--tier", "review",
                       "--reason", "parity-check", "--apply", "--json")
    assert cap_ban["capabilities"]["hard_bans"][0]["reason"] == "parity-check"
    cap_unban = document("policy capability unban", *state, "--provider", "dsh", "--tier", "review",
                         "--reason", "parity-check", "--apply", "--json")
    assert cap_unban["capabilities"]["hard_bans"] == cap_before["capabilities"]["hard_bans"]

    _import_usage(surface, lab.root)
    usage = document("usage report", *state, "--provider", "codex")
    assert usage["totals"]["total_tokens"] == 165
    assert sorted(row["total_tokens"] for row in usage["records"]) == [30, 30, 105]
    assert "dsh" in document("quota", *state, "--provider", "dsh", "--json")["quotas"]
    assert task in {row["task_id"] for row in document("ps", *state, "--all", "--json")["tasks"]}
    assert document("codex archive-legacy", *state, "--dry-run", "--json")["confirm_digest"]
    assert document("close", *state, task, "--local-only", "--json")["task_closed"] is True
    review = document("review", *state, "--last-calls", "50", "--last-tasks", "10", "--json")
    assert review["state_root_id"] == classify_root(lab.root).state_root_id
    assert review["scope"]["calls"] > 0 and review["scope"]["tasks_with_operations"] == 3
    assert document("state read", *state, "--task-id", task, "--turn-id", turn)["text"] == ANSWER

    setup = document("setup", *state, "--client", "codex", "--cc-switch", "no")
    assert setup["generation_format"] == MODEB_FORMAT and setup["checks"]["local_self_check"]["status"] == "passed"
    config = tomllib.loads(surface.cli("config", *state))
    assert "--state-generation" not in config["mcp_servers"]["agent_chancery"]["args"]

    other = document("issue add", "--stdin", "--json", input=ISSUE | {"request_key": "parity-second"})["issue_id"]
    assert {row["id"] for row in document("issue list", "--json")} == {issue_id, other}
    assert document("issue show", issue_id, "--json")["id"] == issue_id
    assert document("issue update", other, "--severity", "medium", "--json")["severity"] == "medium"
    assert document("issue merge", other, "--into", issue_id, "--json")["merged_ids"] == [other]


def test_live_modeb_cli_and_mcp_surface(default_lab):
    surface = Surface(default_lab)
    state = ("--state-dir", default_lab.root)
    initialized = surface.document("state init", *state)
    assert initialized == {"status": "initialized", "generation_format": MODEB_FORMAT}
    task, turn, issue_id = _exercise_mcp(surface)
    _exercise_ticket_watch(surface)
    _exercise_inspectors(surface, task, turn, issue_id)

    document = surface.document
    assert document("state upgrade", *state) == {"status": "already_current", "generation_format": MODEB_FORMAT}
    backup = document("state backup", *state)
    assert backup["status"] == "backed_up" and backup["cut"]["task_max"] >= 2
    assert document("state verify", "--backup", backup["backup"])["orchestration"]["status"] == "verified"
    assert document("state compact", *state)["status"] == "compacted"
    assert document("state recover", *state)["status"] == "no_interrupted_maintenance"
    restored = default_lab.directory / "restored"
    result = document("state restore", "--state-dir", restored, "--backup", backup["backup"])
    assert result["status"] == "restored" and classify_root(restored).generation_format == MODEB_FORMAT
    assert document("state read", "--state-dir", restored, "--task-id", task, "--turn-id", turn)["text"] == ANSWER
    assert surface.commands & EXPECTED_STATELESS_COMMANDS == {"config"}
    assert surface.commands - EXPECTED_STATELESS_COMMANDS == EXPECTED_STATEFUL_MODEB_COMMANDS


def test_modeb_cli_and_mcp_agree_on_inventory_observations(default_lab):
    lab = default_lab
    surface = Surface(lab)
    flags = ("--state-dir", lab.root)
    surface.document("state init", *flags)
    route = resolve_routes({"dsh_binary": str(BINARIES["dsh"])}, cwd=lab.workspace, env=lab.env)["dsh"]
    observed_at = "2026-01-01T00:00:00.000000Z"
    observed_us = 1767225600000000
    note_at = "2026-01-01T01:00:02.000000Z"
    note = {"value": "Prepared for long reviews", "source": "user", "observed_at": note_at}
    card = {"app_type": "dsh", "card_id": "fixture-card", "name": "Fixture Card", "db_is_current": True}
    auth = {"status": "logged_in", "source": "terminal", "observed_at": None, "probe_timed_out": True}
    program = {"v": 1, "provider": "dsh", "entry_id": route.entry_id, "source": "cli_probe", "status": "timeout",
               "observed_us": observed_us, "settings": {"path": route.path, "auth": auth}}
    with open_state(lab.root) as state, state.write() as tx:
        tx.put_meta("inventory", "config/settings", {
            "v": 1, "status": "ok", "observed_us": observed_us,
            "settings": {"cc_switch_consent": "yes", "consent_at": observed_at,
                         "cc_switch_versions": [{"app_version": "4.1.2", "build_version": "7", "user_version": 8}]},
        })
        tx.put_meta("inventory", entry_key(route), {
            "v": 1, "provider": "dsh", "entry_id": route.entry_id, "source": "setup", "observed_us": observed_us,
            "settings": {"family": "dsh", "home": route.home, "profile": "acp", "role": "callee",
                         "note": note["value"], "user_fields": [{"field": "note", "observed_at": note_at}],
                         "cc_switch": {"value": [card, card], "observed_at": observed_at, "source": "cc_switch"}},
        })
        tx.put_meta("inventory", program_key(route), program)
    local = surface.document("agents list", *flags, "--json")
    [entry] = local["entries"]
    assert entry["note"] == note
    [local_program] = entry["programs"]
    assert local_program["version_probe_timed_out"] and local_program["observed_at"] is None
    assert local_program["auth"] == {**auth, "expired": False, "stale": True}

    # A different executable at this path has its own history, even when that history is newer.
    with open_state(lab.root) as state, state.write() as tx:
        key = "program/" + fingerprint([route.entry_id, route.path, "replacement-identity"])
        tx.put_meta("inventory", key, {**program, "status": "ok", "observed_us": observed_us + 1})
    with open_state(lab.root) as state, state.read() as db:
        [routed] = inventory(db, {"dsh": route})["entries"]
        assert routed["programs"] == [local_program]
    surface.serve("--caller-family", "claude")
    remote = surface.call("info", section="agents", provider="dsh", refresh=False)
    [entry] = remote["entries"]
    assert entry["note"] == note
    assert entry["programs"][0]["version_probe_timed_out"]
    assert remote["cc_switch"] == {
        "consent": "yes", "source": "user", "observed_at": observed_at, "read_source": "cc_switch",
        "read_observed_at": local["settings"]["cc_switch_observed_at"], "status": "unknown",
        "reason": "ambiguous_card_identity", "app_version": "4.1.2", "build_version": "7", "user_version": 8,
    }
    surface.stop()

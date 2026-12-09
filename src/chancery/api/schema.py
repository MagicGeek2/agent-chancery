"""The published tool discovery document and validation for its request shapes."""

import json
import math
import re

from chancery.common import ToolError, is_utf8
from chancery.feedback.issues import REPORT_SCHEMA, validate_report_issue
from chancery.guide import TOOL_DESCRIPTIONS, render_handshake
from chancery.policy.config import PERMISSION_MODES


DISCOVERY = json.loads(r'''{"jsonrpc":"2.0","id":1,"result":{"tools":[
{"name":"info","inputSchema":{"type":"object","properties":{"provider":{"enum":["kimi","dsh","codex","agy"]},"section":{"enum":["installation","source","calls","policy","agents","quota"]},"view":{"enum":["full","summary"],"default":"full","description":"Only for section=policy."},"refresh":{"type":"boolean","description":"For section=agents with a provider or section=quota. false reads existing observations. section=quota defaults to false and requires a provider when true."},"cursor":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100}}},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"list_delegates","inputSchema":{"type":"object","properties":{"requested_name":{"type":"string","minLength":1,"maxLength":80}},"additionalProperties":false},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"dispatch","inputSchema":{"type":"object","properties":{"provider":{"enum":["kimi","dsh","codex","agy"]},"workspace":{"type":"string"},"instruction":{"type":"string"},"request_key":{"type":"string"},"context":{"type":"string"},"model":{"type":"string"},"constraints":{"type":"string"},"reasoning_effort":{"type":"string"},"nested_delegation":{"enum":["allow","deny"],"description":"Codex only. Use deny to disable the callee agent_chancery MCP server. The default is allow."},"permissions":{"type":"object","properties":{"sandbox":{"enum":["read-only","workspace-write","danger-full-access","workspace-write+network","native"]},"approval_policy":{"enum":["untrusted","on-request","never","native"]},"mode":{"enum":["native","yolo","default","auto","auto-approve","reject","skip"]}},"additionalProperties":false},"label":{"type":"string","minLength":1,"maxLength":40},"progress_interval_seconds":{"type":"integer","minimum":300}},"required":["provider","workspace","instruction","request_key"]},"annotations":{"destructiveHint":false}},
{"name":"tasks","inputSchema":{"type":"object","properties":{"provider":{"enum":["kimi","dsh","codex","agy"]},"view":{"enum":["full","summary"],"default":"full"},"cursor":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100},"scope":{"enum":["all","mine"],"description":"默认 all。mine 按当前调用方会话或连接筛选。"},"state_filter":{"enum":["all","active"],"description":"默认 all。active 返回仍占用名额的原操作，包括在途、待答、待批和发送待证，并附 attention。"}}},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"status","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"since_revision":{"type":"string"}},"required":["task_id"]},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"wait","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"tasks":{"type":"array","minItems":1,"items":{"type":"object","properties":{"task_id":{"type":"string"},"operation_id":{"type":"string"},"turn_id":{"type":"string"}},"required":["task_id"]}},"seconds":{"type":"number","minimum":0,"maximum":25},"since_revision":{"type":"string"},"notification_id":{"type":"string"},"notification_offset":{"type":"integer","minimum":0}}},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"respond","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"request_id":{"type":"string"},"option_id":{"type":"string"},"review_sha256":{"type":"string"},"source_snapshot_sha256":{"type":"string"},"action":{"enum":["accept","decline","cancel"]},"content":{"type":"object"}},"required":["task_id","request_id"]},"annotations":{"destructiveHint":false}},
{"name":"followup","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"instruction":{"type":"string"},"request_key":{"type":"string"},"model":{"type":"string"},"reasoning_effort":{"type":"string"}},"required":["task_id","instruction","request_key"]},"annotations":{"destructiveHint":false}},
{"name":"steer","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"instruction":{"type":"string"},"request_key":{"type":"string"}},"required":["task_id","instruction","request_key"]},"annotations":{"destructiveHint":false}},
{"name":"cancel","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"]}},
{"name":"close","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"]}},
{"name":"result","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"section":{"enum":["answer","configuration","actions","turns","usage","diagnostics","resource","projection","observation","stderr"]},"turn_id":{"type":"string"},"request_id":{"type":"string"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":16000},"snapshot_sha256":{"type":"string"}},"required":["task_id"]},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"artifact","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"relative_path":{"type":"string"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":16000},"snapshot_sha256":{"type":"string"}},"required":["task_id","relative_path"]},"annotations":{"readOnlyHint":true,"openWorldHint":false}}
]}}''')["result"]
INSTRUCTIONS = render_handshake()
DISCOVERY["_meta"] = {"agent_chancery/instructions": INSTRUCTIONS}
TOOLS = DISCOVERY["tools"]
TOOLS.append({"name": "report_issue", "inputSchema": REPORT_SCHEMA,
              "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}})
for tool in TOOLS:
    tool["description"] = TOOL_DESCRIPTIONS[tool["name"]]

TOOL_SCHEMAS = {tool["name"]: tool["inputSchema"] for tool in TOOLS}
TOOL_SCHEMAS["result"]["properties"]["section"]["enum"].append("transcript")
TOOL_SCHEMAS["result"]["properties"].update({
    "transcript_view": {"enum": ["summary", "native"], "default": "summary",
                        "description": "Only for section=transcript."},
    "source_ref": {"oneOf": [{"type": "string", "minLength": 1}, {"type": "object"}],
                   "description": "Use a source_refs entry returned for this turn. Required for the native view."},
})
TOOL_SCHEMAS["result"]["allOf"] = [
    {"if": {"anyOf": [{"required": ["transcript_view"]}, {"required": ["source_ref"]}]},
     "then": {"required": ["section", "turn_id"], "properties": {"section": {"const": "transcript"}}}},
    {"if": {"required": ["transcript_view"], "properties": {"transcript_view": {"const": "native"}}},
     "then": {"required": ["source_ref"]}, "else": {"not": {"required": ["source_ref"]}}},
]


MUTATING = frozenset({"dispatch", "followup", "steer", "cancel", "close", "respond", "report_issue"})
SHA256 = re.compile(r"[0-9a-f]{64}\Z")
EMPTY_TEXT_ALLOWED = frozenset({"context", "constraints", "label"})


def invalid(field, reason, message=None):
    return ToolError("invalid_params", message or f"Invalid {field}: {reason}", field=field, reason=reason)


def _check_keys(value, schema, field):
    if not isinstance(value, dict):
        raise invalid(field or "arguments", "expected_object")
    for name in value:
        if name not in schema["properties"]:
            raise invalid(f"{field}.{name}" if field else name, "unknown_field")


def _object(value, schema, field=""):
    _check_keys(value, schema, field)
    for key in schema.get("required", ()):
        if key not in value:
            raise invalid(f"{field}.{key}" if field else key, "required")
    for key, entry in value.items():
        name = f"{field}.{key}" if field else key
        rule = schema["properties"][key]
        if "oneOf" in rule:
            if not (isinstance(entry, dict) and entry or isinstance(entry, str) and entry.strip() and is_utf8(entry)):
                raise invalid(name, "expected_source_ref")
        elif "enum" in rule:
            if entry not in rule["enum"]:
                raise invalid(name, "invalid_choice")
        elif rule["type"] == "string":
            if not isinstance(entry, str):
                raise invalid(name, "expected_string")
            if key not in EMPTY_TEXT_ALLOWED and not entry.strip():
                raise invalid(name, "empty_string")
            if not is_utf8(entry):
                raise invalid(name, "invalid_utf8")
            if not rule.get("minLength", 0) <= len(entry) <= rule.get("maxLength", math.inf):
                raise invalid(name, "length_out_of_range")
            if key.endswith("_sha256") and not SHA256.fullmatch(entry):
                raise invalid(name, "invalid_sha256")
        elif rule["type"] in ("integer", "number"):
            if type(entry) is not int and not (
                rule["type"] == "number" and type(entry) is float and math.isfinite(entry)
            ):
                raise invalid(name, f"expected_{rule['type']}")
            if entry < rule.get("minimum", -math.inf) or entry > rule.get("maximum", math.inf):
                raise invalid(name, "out_of_range")
        elif rule["type"] == "boolean":
            if type(entry) is not bool:
                raise invalid(name, "expected_boolean")
        elif rule["type"] == "array":
            if not isinstance(entry, list):
                raise invalid(name, "expected_array")
            if len(entry) < rule["minItems"]:
                raise invalid(name, "empty_array")
            for index, item in enumerate(entry):
                _object(item, rule["items"], f"{name}[{index}]")
        elif "properties" in rule:
            _object(entry, rule, name)
        elif not isinstance(entry, dict):
            raise invalid(name, "expected_object")


def validate(tool, args):
    if not isinstance(tool, str) or not tool.strip():
        raise invalid("name", "expected_tool_name")
    if tool not in TOOL_SCHEMAS:
        raise ToolError("unknown_tool", "Unknown tool. Read tools/list for the available names.", tool=tool)
    if tool == "report_issue":
        return validate_report_issue(args)
    schema = TOOL_SCHEMAS[tool]
    if tool == "dispatch":
        if isinstance(args, dict) and "cwd" in args:
            message = "Use 'workspace' instead of 'cwd'."
            if "workspace" in args:
                message += " Both fields were supplied. Remove 'cwd' and keep the intended 'workspace'."
            raise invalid("cwd", "unknown_field", message)
        _check_keys(args, schema, "")
        provider = args.get("provider")
        if "provider" not in args:
            raise invalid("provider", "required")
        if provider not in schema["properties"]["provider"]["enum"]:
            raise invalid("provider", "invalid_choice")
        if "constraints" in args and provider != "dsh":
            raise ToolError("unsupported_provider", "constraints are available for dsh.",
                            provider=provider, field="constraints")
        if "nested_delegation" in args and provider != "codex":
            raise ToolError("unsupported_provider", "nested_delegation is available for Codex.",
                            provider=provider, field="nested_delegation")

    _object(args, schema)
    if tool == "dispatch" and (permissions := args.get("permissions")):
        if provider == "codex":
            if "mode" in permissions:
                raise invalid("permissions.mode", "unsupported_provider")
            if permissions.get("sandbox") == "workspace-write+network" and permissions.get("approval_policy") != "never":
                raise invalid("permissions.approval_policy", "network_workspace_requires_never")
        else:
            if permissions.keys() != {"mode"}:
                raise ToolError("unsupported_provider", "Sandbox and approval policy are available for Codex.",
                                provider=provider, field="permissions")
            if permissions["mode"] not in PERMISSION_MODES[provider]:
                raise invalid("permissions.mode", "invalid_choice")
    keys = args.keys()
    if tool == "info":
        section = args.get("section")
        if section != "calls" and keys & {"cursor", "limit"}:
            raise invalid("cursor" if "cursor" in keys else "limit", "requires_calls_section")
        if "view" in keys and section != "policy":
            raise invalid("view", "requires_policy_section")
        if section == "quota":
            if args.get("refresh") and "provider" not in keys:
                raise invalid("refresh", "requires_quota_provider", "Set provider to refresh one quota route.")
        elif "refresh" in keys and (section != "agents" or "provider" not in keys):
            raise invalid("refresh", "requires_directed_agents_section")
    if tool == "wait":
        if len(keys & {"task_id", "tasks", "notification_id"}) != 1:
            raise invalid("task_id", "choose_one_of_task_id_tasks_notification_id")
        if "since_revision" in keys and "task_id" not in keys:
            raise invalid("since_revision", "requires_task_id")
        if "notification_id" in keys and args.get("seconds", 0) != 0:
            raise invalid("seconds", "notification_requires_immediate_read")
        if "notification_offset" in keys and "notification_id" not in keys:
            raise invalid("notification_offset", "requires_notification_id")
    if tool == "result":
        transcript = args.get("section") == "transcript"
        if not transcript and keys & {"transcript_view", "source_ref"}:
            raise invalid("transcript_view" if "transcript_view" in keys else "source_ref", "requires_transcript_section")
        if transcript and (args.get("transcript_view") == "native") != ("source_ref" in keys):
            raise invalid("source_ref", "native_view_requires_source_ref")
        if "request_id" in keys:
            if keys & {"section", "turn_id"}:
                raise invalid("request_id", "incompatible_with_section_or_turn_id")
            if "offset" not in keys and keys & {"limit", "snapshot_sha256"}:
                raise invalid("offset", "required_for_permission_page")
        elif "turn_id" in keys and args.get("section", "answer") not in (
            "answer", "turns", "usage", "configuration", "transcript",
        ):
            raise invalid("turn_id", "unsupported_section")
        elif args.get("section") == "transcript" and "turn_id" not in keys:
            raise invalid("turn_id", "required_for_transcript")
    if tool == "respond":
        action = args.get("action", "accept")
        if "option_id" in keys:
            if action != "accept" or "content" in keys:
                raise invalid("option_id", "incompatible_with_action_or_content")
        elif "source_snapshot_sha256" in keys:
            raise invalid("option_id", "required_with_permission_digest")
        elif (action == "accept") != ("content" in keys):
            raise invalid("content", "accept_requires_content_and_decline_or_cancel_omits_it")

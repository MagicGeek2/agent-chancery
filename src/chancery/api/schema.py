"""The published tool discovery document and validation for its request shapes."""

import json
import math
import re

from chancery.common import ToolError, is_utf8


DISCOVERY = json.loads(r'''{"jsonrpc":"2.0","id":1,"result":{"_meta":{"agent_chancery/instructions":"先 dispatch，再 wait，用 result 读结果。省略模型和推理强度时用原生值。同 request_key 重试回原操作。wait 超时不取消。按 next_offset 读到 eof，答案续页固定 turn_id，摘要变化从 0 重读。允许前核用户授权。ready 用 respond_args 和原 option_id。full_read_required 读完原件并提交两个摘要和原选项。review_required 只等复核或选已绑定的原拒绝项。"},"tools":[
{"name":"info","description":"查就绪、安装、来源或调用记录。","inputSchema":{"type":"object","properties":{"provider":{"enum":["kimi","dsh","codex"]},"section":{"enum":["installation","source","calls"]},"cursor":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100}}},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"dispatch","description":"默认 Kimi yolo、DSH auto-approve。constraints 限 DSH。reasoning_effort 供 DSH/Codex。","inputSchema":{"type":"object","properties":{"provider":{"enum":["kimi","dsh","codex"]},"workspace":{"type":"string"},"instruction":{"type":"string"},"request_key":{"type":"string"},"context":{"type":"string"},"model":{"type":"string"},"constraints":{"type":"string"},"reasoning_effort":{"type":"string"},"permissions":{"type":"object","properties":{"sandbox":{"enum":["read-only","workspace-write","danger-full-access","native"]},"approval_policy":{"enum":["untrusted","on-request","never","native"]}},"additionalProperties":false},"label":{"type":"string","minLength":1,"maxLength":40},"progress_interval_seconds":{"type":"integer","minimum":300}},"required":["provider","workspace","instruction","request_key"]},"annotations":{"destructiveHint":false}},
{"name":"tasks","description":"分页列任务。","inputSchema":{"type":"object","properties":{"provider":{"enum":["kimi","dsh","codex"]},"cursor":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100},"scope":{"enum":["all","mine"],"description":"默认 all。mine 按当前调用方会话或连接筛选。"}}},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"status","description":"查当前轮。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"since_revision":{"type":"string"}},"required":["task_id"]},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"wait","description":"task_id、tasks、notification_id 三选一。提醒用 seconds=0。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"tasks":{"type":"array","minItems":1,"items":{"type":"object","properties":{"task_id":{"type":"string"},"operation_id":{"type":"string"},"turn_id":{"type":"string"}},"required":["task_id"]}},"seconds":{"type":"number","minimum":0,"maximum":25},"since_revision":{"type":"string"},"notification_id":{"type":"string"}}},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"respond","description":"答复 Kimi 或 Codex 的权限或提问。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"request_id":{"type":"string"},"option_id":{"type":"string"},"review_sha256":{"type":"string"},"source_snapshot_sha256":{"type":"string"},"action":{"enum":["accept","decline","cancel"]},"content":{"type":"object"}},"required":["task_id","request_id"]},"annotations":{"destructiveHint":false}},
{"name":"followup","description":"在原会话续聊。须原轮终结或确证未发。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"instruction":{"type":"string"},"request_key":{"type":"string"}},"required":["task_id","instruction","request_key"]},"annotations":{"destructiveHint":false}},
{"name":"steer","description":"向正在运行的 Codex 原轮插话。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"instruction":{"type":"string"},"request_key":{"type":"string"}},"required":["task_id","instruction","request_key"]},"annotations":{"destructiveHint":false}},
{"name":"cancel","description":"请求原轮停止。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"]}},
{"name":"close","description":"关闭 DSH 会话。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"]}},
{"name":"result","description":"读原轮结果。answer、turns 和 usage 可传 turn_id。权限用 request_id 取引用，offset=0 读原文。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"section":{"enum":["answer","configuration","actions","turns","usage","diagnostics","resource","projection","observation","stderr"]},"turn_id":{"type":"string"},"request_id":{"type":"string"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":16000},"snapshot_sha256":{"type":"string"}},"required":["task_id"]},"annotations":{"readOnlyHint":true,"openWorldHint":false}},
{"name":"artifact","description":"读工作区当前 UTF-8 文件及摘要。","inputSchema":{"type":"object","properties":{"task_id":{"type":"string"},"relative_path":{"type":"string"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":16000},"snapshot_sha256":{"type":"string"}},"required":["task_id","relative_path"]},"annotations":{"readOnlyHint":true,"openWorldHint":false}}
]}}''')["result"]
INSTRUCTIONS = DISCOVERY["_meta"]["agent_chancery/instructions"]
TOOLS = DISCOVERY["tools"]

_TOOL_GUIDANCE = {
    "info": (
        "选择外部 Agent 或解释指定对象为何不可用时查当前连接的候选。section=agents 查当前服务的路由和排除原因。"
        "程序或登录变化后先用 chancery agents probe 更新清单，再查 info。也可查就绪、安装、服务来源或调用记录。"
    ),
    "dispatch": (
        "按用户指定或候选能力委派独立工作，只发送获准分享的材料。同类走调用方的原生子代理。"
        "Codex 只可选服务已批准的权限组合，省略用原生默认。"
        "默认 Kimi yolo、DSH auto-approve。constraints 限 DSH，reasoning_effort 供 DSH/Codex。"
    ),
    "status": (
        "读取任务当前操作及其 operation_id 和 turn_id。用 acceptance 查受理，write_status 查是否写出，"
        "native_start_evidence 查原生开工。用 prompt_terminal 和 stop_reason 查原轮终态，"
        "native_stop_confirmed 查原生取消是否确认。"
    ),
    "steer": (
        "向 Codex 当前活动的原生轮补充指令，沿用任务权限。用稳定的 request_key 关联插话。"
        "发送待证时沿原轮查证。等原轮终结后，要另开一轮用 followup。"
    ),
    "cancel": (
        "请求停止 task_id 的当前操作，可能阻止 prompt 发出或中断在途工作。先用 status 核对目标轮及开工或终态证据。"
        "delivery 记录取消指令的送达情况。调用后核对同一轮的 prompt_terminal、stop_reason 和 native_stop_confirmed，"
        "判断原轮是否被取消。DSH 会话由 close 关闭。"
    ),
}
for tool in TOOLS:
    tool["description"] = _TOOL_GUIDANCE.get(tool["name"], tool["description"])

TOOL_SCHEMAS = {tool["name"]: tool["inputSchema"] for tool in TOOLS}
TOOL_SCHEMAS["info"]["properties"]["section"]["enum"].append("agents")
MUTATING = frozenset({"dispatch", "followup", "steer", "cancel", "close", "respond"})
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
        if "enum" in rule:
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
    schema = TOOL_SCHEMAS[tool]
    if tool == "dispatch":
        _check_keys(args, schema, "")
        provider = args.get("provider")
        if "provider" not in args:
            raise invalid("provider", "required")
        if provider not in schema["properties"]["provider"]["enum"]:
            raise invalid("provider", "invalid_choice")
        for field, supported in (("constraints", ("dsh",)), ("reasoning_effort", ("dsh", "codex"))):
            if field in args and provider not in supported:
                raise ToolError("unsupported_provider", f"{field} is available for {' and '.join(supported)}.",
                                provider=provider, field=field)
        if provider != "codex" and "permissions" in args and args["permissions"] != {}:
            raise ToolError("unsupported_provider", "Task permissions are available for Codex",
                            provider=provider, field="permissions")

    _object(args, schema)
    keys = args.keys()
    if tool == "info" and args.get("section") != "calls" and keys & {"cursor", "limit"}:
        raise invalid("cursor" if "cursor" in keys else "limit", "requires_calls_section")
    if tool == "wait":
        if len(keys & {"task_id", "tasks", "notification_id"}) != 1:
            raise invalid("task_id", "choose_one_of_task_id_tasks_notification_id")
        if "since_revision" in keys and "task_id" not in keys:
            raise invalid("since_revision", "requires_task_id")
        if "notification_id" in keys and args.get("seconds", 0) != 0:
            raise invalid("seconds", "notification_requires_immediate_read")
    if tool == "result":
        if "request_id" in keys:
            if keys & {"section", "turn_id"}:
                raise invalid("request_id", "incompatible_with_section_or_turn_id")
            if "offset" not in keys and keys & {"limit", "snapshot_sha256"}:
                raise invalid("offset", "required_for_permission_page")
        elif "turn_id" in keys and args.get("section", "answer") not in ("answer", "turns", "usage"):
            raise invalid("turn_id", "requires_answer_or_turns_section")
    if tool == "respond":
        action = args.get("action", "accept")
        if "option_id" in keys:
            if action != "accept" or "content" in keys:
                raise invalid("option_id", "incompatible_with_action_or_content")
        elif "source_snapshot_sha256" in keys:
            raise invalid("option_id", "required_with_permission_digest")
        elif (action == "accept") != ("content" in keys):
            raise invalid("content", "accept_requires_content_and_decline_or_cancel_omits_it")

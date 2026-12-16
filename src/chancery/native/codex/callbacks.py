"""Decode Codex callbacks and build replies limited to their original scope."""

from __future__ import annotations

from dataclasses import dataclass

from chancery.common import fingerprint

from .connection import CodexError
from .forms import form_fields, validate_form
from .history import text_id


COMMAND = "item/commandExecution/requestApproval"
FILE = "item/fileChange/requestApproval"
PERMISSIONS = "item/permissions/requestApproval"
QUESTION = "item/tool/requestUserInput"
ELICITATION = "mcpServer/elicitation/request"
METHODS = {COMMAND, FILE, PERMISSIONS, QUESTION, ELICITATION}
SENSITIVE_PREFIXES = ("account/", "attestation/", "mcpServer/oauth", "remoteControl/")


@dataclass(frozen=True)
class Callback:
    method: str
    params: dict
    kind: str
    blocking: bool
    options: tuple[dict, ...] = ()
    changes: list | None = None

    def scope(self) -> dict:
        scope = {"method": self.method, "params": self.params}
        if self.changes is not None:
            scope["file_changes"] = self.changes
        return scope

    @property
    def scope_sha256(self) -> str:
        return fingerprint(self.scope())


def _command_options(params: dict) -> tuple[dict, ...]:
    decisions = params.get("availableDecisions")
    if decisions is None:
        return ()
    if not isinstance(decisions, list):
        raise ValueError("Codex did not provide a valid command decision list")
    options = []
    for decision in decisions:
        if isinstance(decision, str) and decision:
            ident = decision
            scope = {
                "accept": "once", "acceptForSession": "session", "decline": "decline", "cancel": "cancel",
            }.get(ident)
        elif isinstance(decision, dict) and len(decision) == 1:
            ident = f"decision:{fingerprint(decision)}"
            if "acceptWithExecpolicyAmendment" in decision:
                proposal = decision["acceptWithExecpolicyAmendment"]
                rules = proposal.get("execpolicy_amendment") if isinstance(proposal, dict) else None
                scope = "execpolicy_amendment" if (
                    isinstance(rules, list) and bool(rules) and all(isinstance(part, str) for part in rules)
                    and set(proposal) == {"execpolicy_amendment"}
                ) else None
            elif "applyNetworkPolicyAmendment" in decision:
                proposal = decision["applyNetworkPolicyAmendment"]
                rule = proposal.get("network_policy_amendment") if isinstance(proposal, dict) else None
                scope = "network_policy_amendment" if (
                    isinstance(rule, dict) and set(rule) == {"host", "action"}
                    and text_id(rule["host"]) and rule["action"] in ("allow", "deny")
                    and set(proposal) == {"network_policy_amendment"}
                ) else None
            else:
                scope = None
        else:
            raise ValueError("Codex provided a malformed command decision")
        options.append({"option_id": ident, "decision": decision, "scope": scope, "respondable": scope is not None})
    if len(options) != len({option["option_id"] for option in options}):
        raise ValueError("Codex provided duplicate command decisions")
    return tuple(options)


def _questions(value) -> dict:
    if not isinstance(value, list) or not value:
        raise ValueError("Codex did not provide the native questions")
    questions = {}
    for item in value:
        if (not isinstance(item, dict) or not text_id(item.get("id")) or item["id"] in questions
                or not isinstance(item.get("question"), str)
                or any(type(item.get(key, False)) is not bool for key in ("isOther", "isSecret"))):
            raise ValueError("Codex provided a malformed or duplicate question")
        options = item.get("options")
        if options is not None and (not isinstance(options, list) or any(
            not isinstance(option, dict) or not text_id(option.get("label")) for option in options
        )):
            raise ValueError("Codex provided malformed question options")
        questions[item["id"]] = item
    return questions


def _permission_profile(value) -> None:
    if not isinstance(value, dict) or value.keys() - {"network", "fileSystem"}:
        raise ValueError("Invalid Codex permission profile")
    network = value.get("network")
    if network is not None and (
        not isinstance(network, dict) or network.keys() - {"enabled"}
        or (network.get("enabled") is not None and type(network["enabled"]) is not bool)
    ):
        raise ValueError("Invalid Codex network permission")
    filesystem = value.get("fileSystem")
    if filesystem is None:
        return
    if not isinstance(filesystem, dict) or filesystem.keys() - {"read", "write", "entries", "globScanMaxDepth"}:
        raise ValueError("Invalid Codex filesystem permission")
    for key in ("read", "write", "entries"):
        paths = filesystem.get(key)
        if paths is None:
            continue
        if not isinstance(paths, list):
            raise ValueError("Invalid Codex permission paths")
        if key != "entries":
            valid = all(text_id(path) for path in paths)
        else:
            valid = all(
                isinstance(entry, dict) and set(entry) == {"path", "access"}
                and entry["access"] in ("read", "write", "deny") and isinstance(entry["path"], dict)
                and entry["path"].get("type") in ("path", "glob_pattern", "special")
                for entry in paths
            )
        if not valid:
            raise ValueError("Invalid Codex permission paths")
    depth = filesystem.get("globScanMaxDepth")
    if depth is not None and (type(depth) is not int or depth < 1):
        raise ValueError("Invalid Codex glob depth")


def decode_callback(method: str, params: dict, changes: list | None) -> Callback:
    if method not in METHODS or (method == ELICITATION and params.get("mode") != "form"):
        raise CodexError("unsupported_native_callback", "The Codex callback is unsupported")
    try:
        if method == ELICITATION:
            if not text_id(params.get("serverName")):
                raise ValueError("The native form is missing its server name")
            form_fields(params.get("requestedSchema"))
            meta = params.get("_meta")
            if meta is not None and not isinstance(meta, dict):
                raise ValueError("The native form has malformed metadata")
            kind = "permission" if meta and meta.get("codex_approval_kind") == "mcp_tool_call" else "question"
            return Callback(method, params, kind, True)
        if not text_id(params.get("itemId")):
            raise ValueError("The native callback is missing its item ID")
        if method == COMMAND:
            if not text_id(params.get("command")) and not isinstance(params.get("networkApprovalContext"), dict):
                raise ValueError("The native command callback is missing its command or network scope")
            if params.get("approvalId") is not None and not text_id(params["approvalId"]):
                raise ValueError("The native command callback has a malformed approval ID")
            return Callback(method, params, "permission", True, _command_options(params))
        if method == FILE:
            if not changes or not all(
                isinstance(item, dict) and text_id(item.get("path"))
                and isinstance(item.get("kind"), dict) and text_id(item["kind"].get("type"))
                and isinstance(item.get("diff"), str)
                for item in changes
            ):
                raise ValueError("The native file callback has no verified change scope")
            return Callback(method, params, "permission", True, changes=changes)
        if method == PERMISSIONS:
            if not text_id(params.get("cwd")):
                raise ValueError("The native permission callback is missing its working directory")
            _permission_profile(params.get("permissions"))
            return Callback(method, params, "permission", True)
        if type(params.get("isBlocking")) is not bool:
            raise ValueError("The native questions are missing their blocking status")
        _questions(params.get("questions"))
        return Callback(method, params, "question", params["isBlocking"])
    except ValueError as error:
        raise CodexError("native_callback_unbound", str(error)) from error


def _permission_subset(grant, requested):
    _permission_profile(grant)
    network = grant.get("network")
    if network is not None and network != requested.get("network"):
        raise ValueError("The grant exceeds the original network permission")
    if network and network.get("enabled") is True:
        raise ValueError("Codex network permission grants are unsupported")
    subset = grant.get("fileSystem")
    if subset is None:
        return
    original = requested.get("fileSystem")
    if not isinstance(original, dict):
        raise ValueError("The native request did not include filesystem permissions")
    for key, selected in subset.items():
        if selected is None:
            continue
        allowed = original.get(key)
        if isinstance(selected, list):
            if not isinstance(allowed, list) or any(entry not in allowed for entry in selected):
                raise ValueError("The grant exceeds the original filesystem permission")
        elif allowed != selected:
            raise ValueError("The grant exceeds the original filesystem permission")
    entries = subset.get("entries") or []
    if any(entry["path"]["type"] == "glob_pattern" for entry in entries):
        if subset.get("globScanMaxDepth") != original.get("globScanMaxDepth"):
            raise ValueError("The grant must retain the requested glob depth")
    if subset.get("read") or subset.get("write") or any(entry["access"] != "deny" for entry in entries):
        # The native profile can combine paths, globs, and special roots.
        # Preserve its exclusions without reinterpreting their resolution.
        if any(entry["access"] == "deny" and entry not in entries for entry in original.get("entries") or []):
            raise ValueError("The grant must retain the requested filesystem denials")


def _answer_questions(params: dict, content) -> dict:
    if not isinstance(content, dict) or set(content) != {"answers"} or not isinstance(content["answers"], dict):
        raise ValueError("Respond with answers indexed by the original Codex question IDs")
    questions = _questions(params["questions"])
    for key, answer in content["answers"].items():
        if (key not in questions or not isinstance(answer, dict) or set(answer) != {"answers"}
                or not isinstance(answer["answers"], list) or not all(isinstance(v, str) for v in answer["answers"])):
            raise ValueError("A Codex question answer is malformed or has an unknown ID")
        question = questions[key]
        options = question.get("options")
        if options and not question.get("isOther") and any(
            value not in {option["label"] for option in options} for value in answer["answers"]
        ):
            raise ValueError("An answer is outside the original Codex question options")
    return content


def build_reply(callback: Callback, *, option_id, action, content) -> dict:
    try:
        if callback.method == COMMAND:
            if action != "accept" or content is not None:
                raise ValueError("Select a single offered native command option")
            choice = next((option for option in callback.options if option["option_id"] == option_id), None)
            if choice is None or not choice["respondable"]:
                raise ValueError("The requested command option was not offered or is unsupported")
            return {"decision": choice["decision"]}
        if option_id is not None:
            raise ValueError("This Codex callback accepts an action instead of a command option")
        if callback.method == FILE:
            if action == "accept" and content == {}:
                return {"decision": "accept"}
            if action == "decline" and content is None:
                return {"decision": "decline"}
            raise ValueError("The file decision must accept the original scope or decline")
        if callback.method == PERMISSIONS:
            if action == "decline" and content is None:
                return {"permissions": {}, "scope": "turn"}
            if action != "accept" or not isinstance(content, dict) or set(content) != {"permissions"}:
                raise ValueError("The permission decision requires a turn-scoped subset or decline")
            _permission_subset(content["permissions"], callback.params["permissions"])
            return {"permissions": content["permissions"], "scope": "turn"}
        if callback.method == QUESTION:
            if action != "accept":
                raise ValueError("Respond with an answers map, using an empty map to skip")
            return _answer_questions(callback.params, content)
        if action == "accept":
            validate_form(content, callback.params["requestedSchema"])
            return {"action": action, "content": content}
        if action in ("decline", "cancel") and content is None:
            return {"action": action}
        raise ValueError("Invalid Codex form action or content")
    except ValueError as error:
        raise CodexError("invalid_params", str(error)) from error


def reply_evidence(callback: Callback, result: dict) -> dict:
    if callback.method != QUESTION:
        return result
    return redact_question_answers(callback.params, result)


def redact_question_answers(params: dict, result: dict) -> dict:
    secrets = {item["id"] for item in params["questions"] if item.get("isSecret") is True}
    return {"answers": {
        key: {"redacted": True} if key in secrets else answer
        for key, answer in result["answers"].items()
    }}

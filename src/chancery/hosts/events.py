"""Event references and read proof matching shared by host integrations."""


REF_FIELDS = ("task_id", "operation_id", "turn_id")
READ_TOOLS = ("status", "wait", "result")
ARM_TOOLS = ("dispatch", "followup", "respond")
EVENT_KINDS = (
    "completed", "failed", "start_failed", "start_unconfirmed", "observation_ended", "needs_interaction", "stuck", "progress",
)
SETTLED_KINDS = frozenset({"completed", "failed", "start_failed", "start_unconfirmed", "observation_ended"})


def ref(body):
    return {key: body.get(key) for key in REF_FIELDS}


def rpc_bodies(body):
    yield body
    for name in ("completed", "unknown", "pending", "tasks", "turns", "diagnostics"):
        rows = body.get(name)
        if isinstance(rows, list):
            yield from (row for row in rows if isinstance(row, dict))


def awaiting_recovery(item):
    """This revision leaves native terminal or final-answer evidence outstanding."""
    return (item.get("answer_pending") is True
            or item["event"] in {"observation_ended", "start_unconfirmed"}
            and item.get("write_status") in {"unknown", "written"}
            and (item.get("observation_end_basis") or {}).get("reason") != "original_native_process_exited")


def matches_read(item, body, tool, *, allow_final_growth=False):
    if ref(item) != ref(body) or body.get("unchanged"):
        return False
    if item["event"] in {"completed", "failed"}:
        final = item.get("final") is True
        final_matches = body.get("final") is final or (
            (allow_final_growth or item.get("answer_pending")) and not final and body.get("final") is True
        )
        if body.get("prompt_terminal") is True:
            return (body.get("terminal_kind") == item["terminal_kind"] and final_matches
                    and "stop_reason" in body and body["stop_reason"] == item["stop_reason"])
        return (tool == "result" and body.get("source") == "answer" and final_matches
                and body.get("state") == item["state"])
    if item["event"] in {"observation_ended", "start_failed", "start_unconfirmed"}:
        return (body.get("prompt_terminal") is False
                and body.get("observation_end_basis") == item["observation_end_basis"])
    return False

"""Exercise agy callbacks through MCP stdio and the original native JSON-RPC ID."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from textwrap import dedent

import pytest

from fixtures.hosts.interaction_wire import no_send, waiting
from mcp_cases import eventually, pages, settled


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "native" / "v026-acp"


def _recorded(name):
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))["frames"]


def _start(lab, session):
    results = {frame["message"]["id"]: frame["message"]["result"]
               for frame in _recorded("agy-success") if "result" in frame["message"]}
    attach = {**results[2], "sessionId": session}
    operations = [
        ("initialize", {"protocolVersion": 1, "clientCapabilities": {"elicitation": {"form": {}}}}, results[1]),
        ("session/new", {"cwd": str(lab.workspace), "mcpServers": []}, attach),
        ("session/set_config_option", {"configId": "model", "value": "gemini-4-neon"}, results[3]),
        ("session/set_config_option", {"configId": "thought_level", "value": "low"}, results[3]),
        ("session/set_config_option", {"configId": "mode", "value": "default"}, results[3]),
    ]
    steps = []
    for index, (method, params, result) in enumerate(operations):
        label = f"initial-{index}"
        steps.extend(({"recv": {"method": method, "params": params}, "capture_id": label},
                      {"send": {"result": result}, "reply_to": label}))
    return steps


def _unconfirmed_process_group(lab):
    directory = lab.directory / "unconfirmed-process-group"
    directory.mkdir()
    (directory / "sitecustomize.py").write_text(dedent("""
        from chancery.tasks import controller

        controller.process_group_has_exited = lambda identity: False
        controller.process_group_absent = lambda pid: False
        """), encoding="utf-8")
    return {"PYTHONPATH": str(directory)}


@pytest.mark.parametrize(("sample", "kind", "group_exited"), [
    ("agy-permission", "permission", True),
    ("agy-form", "question", True),
    ("agy-form", "question", False),
])
def test_agy_respond_round_trips_the_original_native_callback(lab, enable_agy, sample, kind, group_exited):
    frames = _recorded(sample)
    [prompt] = [frame["message"] for frame in frames if frame["message"].get("method") == "session/prompt"]
    session = prompt["params"]["sessionId"]
    plan = _start(lab, session)
    plan.append({"recv": {"method": "session/prompt", "params": {"sessionId": session}}, "capture_id": "prompt"})
    for frame in frames[1:]:
        message = frame["message"]
        if frame["direction"] == "client_to_provider":
            plan.append({"recv": message, "exact": True})
        elif message.get("id") == prompt["id"]:
            plan.append({"send": {"result": message["result"]}, "reply_to": "prompt"})
        else:
            plan.append({"send": message})
    lab.peers.plan("agy", plan)
    mcp = lab.serve(env=None if group_exited else _unconfirmed_process_group(lab))
    with closing(sqlite3.connect(lab.root / "store" / "state.sqlite3")) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 4
    admitted = mcp.call("dispatch", provider="agy", workspace=str(lab.workspace), instruction="sample",
                        request_key=sample, model="gemini-4-neon")
    task_id = admitted["task_id"]
    original, request = waiting(mcp, task_id, kind)
    ids = {"task_id": task_id, "request_id": request["request_id"]}

    if kind == "permission":
        review = request["permission_review"]
        assert review["status"] == "ready"
        no_send(mcp.call("respond", **ids, option_id="allow", review_sha256="0" * 64), "permission_changed")
        response = ids | {"option_id": "allow", "review_sha256": review["review_sha256"]}
    else:
        no_send(mcp.call("respond", **ids, content={"q1": "Birch"}), "invalid_params")
        response = ids | {"content": {"q1": "2"}}
    receipt = mcp.call("respond", **response)
    assert receipt["delivery"]["write_status"] == "written"
    assert receipt["operation_id"] == original["operation_id"]
    assert receipt["turn_id"] == original["turn_id"]
    end = settled(mcp, task_id)
    assert end["prompt_terminal"] and end["stop_reason"] == "end_turn"
    assert mcp.call("respond", **response)["replayed"] is True
    replies = [message for message in lab.peers.received("agy") if "result" in message]
    assert len(replies) == 1 and replies[0]["id"] == "1"
    if kind == "question":
        assert pages(mcp, "result", task_id=task_id)[1] == "Birch"
    usage = eventually(lambda: json.loads(pages(mcp, "result", task_id=task_id, turn_id=original["turn_id"],
                                                section="usage", limit=16000)[1]),
                       lambda reply: reply.get("turns") and reply["turns"][0]["total_tokens"] != "unknown")
    assert usage["turns"][0]["native_turn_id"] == "unknown"
    assert usage["turns"][0]["total_tokens"] == plan[-1]["send"]["result"]["usage"]["totalTokens"]
    report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task_id)
    assert report.returncode == 0, report.stderr
    [record] = json.loads(report.stdout)["records"]
    assert record["turn_id"] == original["turn_id"]
    assert record["turn_configuration"] == usage["turns"][0]["turn_configuration"]
    page, text = pages(mcp, "result", task_id=task_id, turn_id=original["turn_id"])
    expected_text = "".join(update["content"]["text"] for frame in frames
                            if (update := frame["message"].get("params", {}).get("update", {})).get("sessionUpdate")
                            == "agent_message_chunk")
    assert text == expected_text
    attribution = page["answer_attribution"]
    assert attribution["complete"] is bool(expected_text)
    assert attribution["final_separated"] is False and attribution["reason"]
    resources = eventually(
        lambda: json.loads(pages(mcp, "result", task_id=task_id, section="resource", limit=16000)[1]),
        lambda reply: bool(reply.get("retirement", {}).get("write_released_at")),
    )
    retired = resources["retirement"]
    attachment = resources["attachment"]
    assert retired["state"] == ("closed" if group_exited else "unconfirmed")
    assert retired["owner_epoch"] == attachment["owner_epoch"]
    assert retired["evidence"]["binding"]["turn_id"] == original["turn_id"]
    assert retired["evidence"]["source_ref"] == f"attachment:{attachment['connection_id']}"
    shutdown = attachment["facts"]["retirement"]
    assert shutdown["transport_open"] is False
    assert shutdown["process_exited"] is True
    assert shutdown["process_group_exited"] is group_exited
    assert shutdown["resources_released"] is group_exited

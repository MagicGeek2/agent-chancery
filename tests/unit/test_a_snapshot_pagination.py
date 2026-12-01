"""Read one result snapshot across installed processes with different hash seeds."""

from contextlib import closing
from functools import partial
from hashlib import sha256
import json
from pathlib import Path

import pytest

from chancery.api.schema import TOOL_SCHEMAS
from chancery.common import dumps
from chancery.state import State
from chancery.state.cutover import _fence
from chancery.state.policy_file import INITIAL_POLICY, write_policy
from fixtures.hosts.interaction_wire import permission, prefix, selected, terminal_steps, waiting
from peers.codex_frames import callback_step, frame, history_steps, turn_steps
from tests.contract.mcp_cases import eventually, settled
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import begin_codex, codex_answer, final_turn, opening


SEED_ONE = {"PYTHONHASHSEED": "1"}
SEED_TWO = {"PYTHONHASHSEED": "2"}
TURN_SECTIONS = {"answer", "configuration", "transcript", "turns", "usage"}
SECTIONS = TOOL_SCHEMAS["result"]["properties"]["section"]["enum"]


def assert_continuation(first, second):
    start = first(limit=7)
    assert "code" not in start and not start["eof"], start
    end = second(offset=start["next_offset"], limit=16000, snapshot_sha256=start["snapshot_sha256"])
    assert "code" not in end and end["eof"], end
    original = first(limit=16000)
    text = start["text"] + end["text"]
    assert text == original["text"]
    assert start["next_offset"] == end["offset"] == len(start["text"])
    assert end["next_offset"] == end["total_characters"] == len(text)
    assert start["snapshot_sha256"] == end["snapshot_sha256"] == sha256(text.encode()).hexdigest()
    return text


def assert_worktree_source(host):
    source = host.call("info", section="source")
    root = Path(__file__).resolve().parents[2] / "src/chancery"
    assert source["modules"] and not source["untracked_loaded_modules"]
    for entry in source["modules"]:
        assert Path(entry["path"]).resolve().is_relative_to(root)


@pytest.mark.parametrize("provider", ("codex", "dsh"))
def test_every_result_section_continues_across_hash_seeds(lab, provider):
    codex = provider == "codex"
    writer = connect(lab, codex=codex)
    answer = "A paged result with Unicode 中文"
    if codex:
        lab.peers.plan("codex", [
            *opening(lab), *history_steps(lab.workspace), *turn_steps(),
            *final_turn(lab, text=answer, usage=("usage-first", "usage-first-final")),
        ])
        receipt, _ = begin_codex(writer, lab)
        head = codex_answer(writer, receipt, answer)
    else:
        plan_acp(lab, provider, "Synthetic page source", answer=answer)
        receipt = writer.dispatch(provider, instruction="Synthetic page source")
        head = settled(writer, receipt["task_id"])
    assert writer.close() == 0

    first = connect(lab, codex=codex, env=SEED_ONE)
    second = connect(lab, codex=codex, env=SEED_TWO)
    for section in SECTIONS:
        args = {"task_id": head["task_id"], "section": section}
        if section in TURN_SECTIONS:
            args["turn_id"] = head["turn_id"]
        text = assert_continuation(partial(first.call, "result", **args), partial(second.call, "result", **args))
        if section == "answer":
            assert text == answer
            attribution = first.call("result", **args)["answer_attribution"]
            assert attribution == head["answer_attribution"]
            assert attribution["complete"] is True and attribution["final_separated"] is codex
        else:
            data = json.loads(text)
            assert text == dumps(data, sort_keys=True), section
            if section == "transcript":
                assert data["answer_attribution"] == head["answer_attribution"]
            if section == "usage" and codex:
                assert data["turns"][0]["settlement"] == "settled"
                assert data["turns"][0]["token_components"]["total_tokens"] > 0
    for reader in (first, second):
        assert_worktree_source(reader)
        assert reader.close() == 0

    if codex:
        # Seal the independent root to exercise the status CLI against the same
        # original bytes and usage records after both services have exited.
        _fence(lab.root, "a" * 32, "read_only")
        for section in ("answer", "usage"):
            def read_cli(env, *, offset=0, limit, snapshot_sha256=None):
                options = ("--snapshot-sha256", snapshot_sha256) if snapshot_sha256 else ()
                reply = lab.cli("state", "read", "--state-dir", lab.root, "--task-id", head["task_id"],
                                "--turn-id", head["turn_id"], "--section", section, "--offset", offset, "--limit",
                                limit, *options, env=env)
                assert reply.returncode == 0, reply.stdout or reply.stderr
                return json.loads(reply.stdout)

            text = assert_continuation(partial(read_cli, SEED_ONE), partial(read_cli, SEED_TWO))
            if section == "answer":
                assert text == answer
                assert read_cli(SEED_TWO, limit=16000)["answer_attribution"] == head["answer_attribution"]
            else:
                assert json.loads(text)["turns"][0]["settlement"] == "settled"


@pytest.mark.parametrize("provider", ("codex", "kimi"))
def test_bound_permission_original_continues_across_hash_seeds(lab, provider):
    codex = provider == "codex"
    if codex:
        rpc = 0
        choice = frame("command-accept")["result"]
        lab.peers.plan("codex", [
            *opening(lab), *history_steps(lab.workspace), *turn_steps(),
            callback_step("command-item-started", workspace=lab.workspace),
            callback_step("command-request", workspace=lab.workspace, rpc_id=rpc),
            {"recv": {"id": rpc, "result": choice}, "exact": True}, *final_turn(lab),
        ])
        writer = connect(lab, codex=True, env=SEED_ONE)
        receipt, _ = begin_codex(writer, lab)
        task_id = receipt["task_id"]
        status = eventually(lambda: writer.call("status", task_id=task_id),
                            lambda head: bool(head.get("pending_requests")))
        [request] = status["pending_requests"]
        [option] = [row for row in request["options"] if row["decision"] == choice["decision"]]
        response = {"review_sha256": request["review_sha256"], "option_id": option["option_id"]}
    else:
        with closing(State(lab.root)):
            default = INITIAL_POLICY.replace(b'[permissions.kimi]\ndefault = "yolo"',
                                             b'[permissions.kimi]\nallowed = ["default"]\ndefault = "default"')
            write_policy(lab.root, default)
        startup, session = prefix(lab, "kimi")
        command = {"command": "printf '蓝色🙂'", "cwd": str(lab.workspace)}
        lab.peers.plan("kimi", [*startup, *permission(session, command),
                               selected(0, "reject"), *terminal_steps(session, "done")])
        writer = connect(lab, "--kimi-permission-mode", "default", env=SEED_ONE)
        task_id = writer.dispatch("kimi")["task_id"]
        _, request = waiting(writer, task_id, "permission")
        response = {"option_id": "reject"}

    second = connect(lab, codex=codex, env=SEED_TWO)
    ids = {"task_id": task_id, "request_id": request["request_id"]}
    original = writer.call("result", **ids)["snapshot_ref"]
    text = assert_continuation(partial(writer.call, "result", offset=0, **ids),
                               partial(second.call, "result", **ids))
    sha = original["sha256" if codex else "source_snapshot_sha256"]
    assert sha == sha256(text.encode()).hexdigest()
    assert second.close() == 0
    assert writer.call("respond", **ids, **response)["delivery"]["write_status"] == "written"
    assert settled(writer, task_id, stop="completed" if codex else "end_turn")["prompt_terminal"]
    assert writer.close() == 0

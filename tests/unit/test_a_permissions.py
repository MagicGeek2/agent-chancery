"""Exercise D05 through installed MCP stdio with no local reader in that client path."""

from hashlib import sha256
import json
import os
import select
import subprocess
import time

import pytest

from fixtures.hosts.interaction_wire import (
    bash_input, no_send, permission, prefix, selected, terminal_steps, waiting,
)


@pytest.fixture
def kimi_default_policy(lab):
    lab.approve_legacy_permissions("--kimi-permission-mode", "default")


def test_durable_retry_receipt_supersedes_an_older_uncommitted_not_written_result():
    from chancery.state.modeb_store import action_attempts
    from chancery.state.modeb_schema import dump_json

    for phase in ("sent", "confirmed"):
        receipt = {"v": 1, "attempts": [{"attempt": 1, "phase": "not_sent"}, {"attempt": 2, "phase": phase}]}
        assert action_attempts(dump_json(receipt))[-1]["phase"] == phase


def _packet(mcp, **args):
    rpc_id = mcp.begin_call("result", **args)
    deadline = time.monotonic() + 8
    stdout = mcp.process.stdout
    while (end := mcp.buffer.find(b"\n")) < 0:
        ready, _, _ = select.select([stdout], [], [], max(0, deadline - time.monotonic()))
        assert ready, mcp.error_output()
        chunk = os.read(stdout.fileno(), 65536)
        assert chunk, mcp.error_output()
        mcp.buffer.extend(chunk)
    raw = bytes(mcp.buffer[:end+1])
    del mcp.buffer[:end+1]
    envelope = json.loads(raw)
    assert envelope["id"] == rpc_id and envelope["result"]["isError"] is False
    content, = envelope["result"]["content"]
    assert content["type"] == "text"
    return raw, json.loads(content["text"])


def _assemble(pages, reference):
    pieces = []
    offset = 0
    for page in pages:
        assert page["offset"] == offset
        assert page["binding"] == reference["binding"]
        assert page["snapshot_sha256"] == page["source_snapshot_sha256"] == reference["source_snapshot_sha256"]
        assert page["snapshot_native_frontier"] == pages[0]["snapshot_native_frontier"]
        assert page["total_characters"] == reference["source_characters"]
        piece = page["text"]
        assert page["next_offset"] == offset + len(piece)
        pieces.append(piece)
        offset = page["next_offset"]
    assert pages[-1]["eof"] and offset == reference["source_characters"]
    raw = "".join(pieces).encode("utf-8")
    assert len(raw) == reference["source_bytes"]
    assert sha256(raw).hexdigest() == reference["source_snapshot_sha256"]
    return raw


def _pages(mcp, ids, reference):
    frames, pages = [], []
    offset = 0
    while True:
        frame, page = _packet(mcp, **ids, offset=offset, snapshot_sha256=reference["source_snapshot_sha256"])
        frames.append(frame)
        pages.append(page)
        if page["eof"]:
            return frames, pages
        assert offset < page["next_offset"]
        offset = page["next_offset"]


def test_d05_raw_stdio_and_reader_preserve_a_multi_page_unicode_original(lab, kimi_default_policy, record_property):
    startup, session = prefix(lab, "kimi")
    command = "printf '蓝色🙂e\u0301" + "界Z🙂" * 7600 + "'"
    arguments = {"command": command, "cwd": str(lab.workspace)}
    frames = permission(session, arguments)
    changed = bash_input(session, {**arguments, "command": command + " "})
    lab.peers.plan("kimi", [*startup, *frames, {"gate": "advance-source"}, changed, selected(0, "reject"),
                            *terminal_steps(session, "D05 complete")])
    other_start, other_session = prefix(lab, "kimi", connection=2)
    lab.peers.plan("kimi", [*other_start, *terminal_steps(other_session, "separate task")], connection=2)
    mcp = lab.serve("--kimi-permission-mode", "default")
    task = mcp.dispatch(key="d05-original")["task_id"]
    _, pending = waiting(mcp, task, "permission")
    assert pending["permission_review"]["status"] == "full_read_required"
    ids = {"task_id": task, "request_id": pending["request_id"]}

    # The no-local-tools client uses only result, taking the advertised source
    # digest and the Unicode-code-point next_offset from each complete MCP reply.
    ref = mcp.call("result", **ids)["snapshot_ref"]
    raw_frames, raw_pages = _pages(mcp, ids, ref)
    raw = _assemble(raw_pages, ref)
    assert ref["source_characters"] > 16000 and len(raw_pages) >= 2
    assert len(raw) > ref["source_characters"]
    document = json.loads(raw)
    wanted = [item["send"]["params"]["update"] for item in frames[:-1]]
    assert [event["data"] for event in document["updates"]] == wanted
    assert document["request"]["params"] == frames[-1]["send"]["params"]
    assert [item["observed_sequence"] for item in document["updates"]] == sorted(
        item["observed_sequence"] for item in document["updates"]
    )
    assert document["updates"][-1]["observed_sequence"] < document["request"]["observed_sequence"]

    # The other client uses the published argv and gets the same exact original.
    output = lab.workspace / "d05 export.json"
    reader = ref["reader"]
    receipt = subprocess.run([*reader["argv"], reader["output_argument"], str(output)],
                             cwd=lab.workspace, env=lab.env, capture_output=True, text=True, timeout=5)
    assert receipt.returncode == 0, receipt.stderr
    assert output.read_bytes() == raw
    assert json.loads(receipt.stdout)["source_snapshot_sha256"] == ref["source_snapshot_sha256"]

    # A host truncating the actual serialized stdout frame cannot produce the
    # complete JSON reply. A lost code point in a surviving object fails the
    # cursor/length/digest check before it could authorize the native request.
    split = raw_frames[0].index("界".encode()) + 1
    with pytest.raises((UnicodeDecodeError, json.JSONDecodeError)):
        json.loads(raw_frames[0][:split])
    clipped = [{**raw_pages[0], "text": raw_pages[0]["text"][:-1]}, *raw_pages[1:]]
    with pytest.raises(AssertionError):
        _assemble(clipped, ref)

    other = mcp.dispatch(key="d05-other")["task_id"]
    no_send(mcp.call("result", task_id=other, request_id=ids["request_id"], offset=0,
                     snapshot_sha256=ref["source_snapshot_sha256"]), "binding_mismatch")
    wrong = lab.cli("permission", "fetch", "--snapshot-file", ref["snapshot_file"], "--task-id", other,
                    "--request-id", ids["request_id"], "--expected-source-sha256", ref["source_snapshot_sha256"],
                    "--output", str(output))
    assert wrong.returncode != 0 and output.read_bytes() == raw

    lab.peers.release("kimi", "advance-source")
    deadline = time.monotonic() + 3
    while True:
        current = mcp.call("result", **ids).get("snapshot_ref")
        if current and current["source_snapshot_sha256"] != ref["source_snapshot_sha256"]:
            break
        assert time.monotonic() < deadline
        time.sleep(.01)
    _, new_pages = _pages(mcp, ids, current)
    new_document = json.loads(_assemble(new_pages, current))
    assert [update["data"] for update in new_document["updates"]] == [*wanted, changed["send"]["params"]["update"]]
    assert new_document["updates"][-1]["observed_sequence"] > document["request"]["observed_sequence"]
    with pytest.raises(AssertionError):
        _assemble([raw_pages[0], *new_pages[1:]], ref)
    _, pinned = _pages(mcp, ids, ref)
    assert _assemble(pinned, ref) == raw and all(page["updates_after_snapshot"] for page in pinned)
    assert pinned[0]["latest_native_frontier"] == new_pages[0]["snapshot_native_frontier"]
    latest = mcp.call("result", **ids)
    denied = mcp.call("respond", **ids, option_id="reject", review_sha256=latest["review_sha256"],
                      source_snapshot_sha256=latest["source_snapshot_sha256"])
    assert denied["write_status"] == "written"

    record_property("d05_stdio_capture", json.dumps({
        "source_bytes": len(raw), "source_characters": ref["source_characters"],
        "frame_bytes_including_lf": [len(frame) for frame in raw_frames],
        "source_sha256": ref["source_snapshot_sha256"], "updated_sha256": current["source_snapshot_sha256"],
        "callback_seq": document["request"]["observed_sequence"],
        "update_seqs_before": [event["observed_sequence"] for event in document["updates"]],
        "update_seqs_after": [event["observed_sequence"] for event in new_document["updates"]],
        "truncation_byte": split, "wrong_binding": "binding_mismatch",
    }))


@pytest.mark.parametrize("restart", [False, True], ids=["idle-owner", "takeover"])
def test_original_publication_recovers_an_interrupted_first_write(lab, kimi_default_policy, restart):
    fault = lab.directory / "source-write-fault"
    fault.mkdir()
    release = fault / "release"
    (fault / "sitecustomize.py").write_text(
        """
import os
from pathlib import Path
import chancery.state.modeb_store as projection

retain = projection._retain_snapshot

def stalled(*args):
    if not Path(os.environ["CHANCERY_TEST_PERMISSION_RELEASE"]).exists():
        raise OSError("injected failure writing the original permission snapshot")
    return retain(*args)

projection._retain_snapshot = stalled
""",
        encoding="utf-8",
    )
    env = {"PYTHONPATH": str(fault), "CHANCERY_TEST_PERMISSION_RELEASE": str(release)}
    startup, session = prefix(lab, "kimi")
    native = permission(session, {"command": "printf '补齐'", "cwd": str(lab.workspace)})
    lab.peers.plan("kimi", [*startup, *native, selected(0, "reject"), *terminal_steps(session, "finished")])
    mcp = lab.serve("--kimi-permission-mode", "default", env=env)
    task = mcp.dispatch(key="first-write-fault")["task_id"]
    _, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    ids = {"task_id": task, "request_id": pending["request_id"]}
    assert review["status"] == "review_required" and review["reason"] == "permission_source_unavailable"
    no_send(mcp.call("result", **ids), "source_unavailable")
    no_send(mcp.call("respond", **review["respond_args"], option_id="approve_once"), "permission_review_required")
    assert not [msg for msg in lab.peers.received("kimi") if "result" in msg]

    if restart:
        mcp.kill()
        release.touch()
        mcp = lab.serve("--kimi-permission-mode", "default", env=env)
        assert mcp.call("status", task_id=task)["attached"] is False
    else:
        release.touch()
    deadline = time.monotonic() + 3
    while not (reference := mcp.call("result", **ids).get("snapshot_ref")):
        assert time.monotonic() < deadline
        time.sleep(.02)
    _, pages = _pages(mcp, ids, reference)
    source = json.loads(_assemble(pages, reference))
    assert source["binding"] == review["binding"]
    assert source["request"]["params"] == native[-1]["send"]["params"]
    assert [update["data"] for update in source["updates"]] == [item["send"]["params"]["update"] for item in native[:-1]]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    if not restart:
        _, pending = waiting(mcp, task, "permission")
        assert pending["permission_review"]["status"] == "ready"
        assert mcp.call("respond", **ids, option_id="reject", review_sha256=pending["review_sha256"],
                        source_snapshot_sha256=pending["source_snapshot_sha256"])["write_status"] == "written"

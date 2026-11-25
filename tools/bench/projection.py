"""Replay request_2 through the installed 0.2.3 MCP, one native update at a time."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from run import Benchmark, check, completed, digest, load, source_fingerprint, utc
from pressure import EXPECTED_UPDATES, LIMIT_NS, now, resources
from stdio import Client
from build import install_wheel
from v023 import V023, read_db

STACK_NS = 1_000_000_000
EVIDENCE_TIMEOUT_NS = 30_000_000_000


@contextmanager
def stress(root, env, stats, enabled):
    children = {}
    driver = Path(__file__).with_name("pressure.py").resolve()
    try:
        if enabled:
            for kind in ("cpu", "disk"):
                children[kind] = subprocess.Popen([sys.executable, "-I", "-B", str(driver), kind, str(root)],
                    env=env, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            deadline = time.monotonic() + 5
            for kind, child in children.items():
                while not (root / f"{kind}.ready").is_file():
                    check(child.poll() is None and time.monotonic() < deadline, f"{kind} pressure did not start")
                    time.sleep(.02)
            time.sleep(.15)
        yield
    finally:
        for child in children.values():
            if child.poll() is None:
                child.terminate()
        for kind, child in children.items():
            try:
                out, err = child.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                out, err = child.communicate()
            stats[kind] = json.loads(out) if child.returncode == 0 else {"exit": child.returncode, "stderr": err}


def prepare(fixture, control, workspace):
    kimi = fixture.native_session("kimi")
    command = {"command": fixture.COMMAND, "cwd": str(workspace), "timeout": 60}
    encoded = json.dumps(command)
    tool = "request-2"
    started, _, callback = fixture.permission(kimi, command, tool=tool)
    steps = fixture.startup_steps("kimi", workspace, session_id=kimi) + [fixture.prompt(kimi, "run"), started]
    for index in range(1, EXPECTED_UPDATES + 1):
        piece = encoded[:index * len(encoded) // EXPECTED_UPDATES]
        frame = fixture.update(kimi, "tool_call_update", toolCallId=tool, title="Bash", kind="execute",
                               status="in_progress", content=fixture.text_block(piece))
        steps += [{"gate": f"update-{index}"}, {**frame, "source": {"scenario": "request_2", "source_seq": index}}]
    steps += [{"gate": "permission"}, callback, fixture.selected(0, "reject"),
              fixture.chunk("kimi", kimi, "offline permission answered"), fixture.native_result("run", stopReason="end_turn")]
    control.plan("kimi", steps)
    dsh = fixture.native_session("dsh")
    control.plan("dsh", fixture.startup_steps("dsh", workspace, session_id=dsh) + [fixture.prompt(dsh, "run"),
        fixture.native_recv("session/cancel", {"sessionId": dsh}), fixture.native_result("run", stopReason="cancelled")])


def tool_sequences(state, task):
    with read_db(state) as db:
        return [row[0] for row in db.execute(
            "SELECT seq FROM permission_tool_event WHERE task_id=? AND tool_call_id='request-2' ORDER BY seq", (task,))]


def observe(client, task, row, is_visible, mode):
    wire = row["wire_return_ns"]
    sample_at = wire + STACK_NS
    limit = wire + EVIDENCE_TIMEOUT_NS
    row["polls"] = []

    def sample():
        if "stack_requested_ns" not in row:
            row["stack_requested_ns"] = now()
            row["resources_during"] = resources()
            client.process.send_signal(signal.SIGUSR1)

    while now() < limit:
        if now() >= sample_at:
            sample()
        rpc = client.send_tool("status", "kimi", task_id=task)
        poll = {"rpc": rpc, "sent_ns": client.sent[rpc]}
        row["polls"].append(poll)
        try:
            head = client.receive_tool(rpc, label="projection.status", condition=mode,
                timeout=max(0, (limit if "stack_requested_ns" in row else sample_at) - now()) / 1e9)
        except TimeoutError:
            if "stack_requested_ns" in row:
                raise
            sample()
            head = client.receive_tool(rpc, label="projection.status", condition=mode, timeout=max(0, limit-now())/1e9)
        poll.update(reply_ns=client.last_reply_ns, **{key: head["projection"][key]
                    for key in ("received_seq", "durable_seq", "consumed_seq", "pending_record_count")})
        check(not head["prompt_terminal"], "native prompt prematurely ended during request_2")
        check(poll["received_seq"] >= poll["durable_seq"] >= poll["consumed_seq"], "native frontiers are out of order")
        if is_visible(head):
            visible = client.last_reply_ns
            row.update(visible_ns=visible, write_to_visible_ns=visible - wire, over_window=visible - wire > LIMIT_NS)
            if visible >= sample_at and "stack_requested_ns" not in row:
                sample()
            if "stack_requested_ns" in row:
                projection = client.tool("result", "kimi", task_id=task, section="projection", limit=16000)
                check(projection["eof"], "projection diagnostics were truncated")
                row["product_projection"] = json.loads(projection["text"])
            return head
        time.sleep(.002)
    raise TimeoutError("request_2 remained invisible after the evidence window")


def drive(client, fixture, control, workspace, state, root, env, trial):
    prepare(fixture, control, workspace)
    kimi = fixture.accepted(client.tool("dispatch", "kimi", workspace=str(workspace), instruction="offline prompt",
                                       request_key="request-2"), "kimi")
    dsh = fixture.accepted(client.tool("dispatch", "dsh", workspace=str(workspace), instruction="offline prompt",
                                      request_key="cross-control"), "dsh")
    control.wait_gate("kimi", "update-1")
    control.wait_for("dsh", lambda row: is_native(row, "recv", "session/prompt"))
    task = kimi["task_id"]
    initial = Benchmark.until(client, "kimi", kimi, lambda view: (
        view["acceptance"] == "native_prompt_sent" and view["projection"].get("pending_record_count") == 0
        and tool_sequences(state, task) == [view["projection"].get("consumed_seq")]
    ), timeout=5)["projection"]["consumed_seq"]
    trial.update(initial_consumed_seq=initial, task_id=task, dsh_task_id=dsh["task_id"],
                 command_sha256=digest(fixture.COMMAND), resources_before=resources())
    mode = trial["condition"]
    with stress(root, env, trial["pressure"], mode == "cpu-and-disk"):
        for index in range(1, EXPECTED_UPDATES + 1):
            control.release("kimi", f"update-{index}")
            if index == 100:
                cancel = client.send_tool("cancel", "dsh", task_id=dsh["task_id"])
            wire = control.wait_for("kimi", lambda row: row.get("source", {}).get("source_seq") == index)
            row = {"index": index, "expected_seq": initial + index, "wire_return_ns": wire["monotonic_ns"]}
            trial["updates"].append(row)
            head = observe(client, task, row, lambda body: body["projection"]["consumed_seq"] == initial + index, mode)
            check(not head.get("pending_requests"), "permission appeared before all 280 updates")
            if index == 100:
                reply = client.receive_tool(cancel, label="cancel.dsh", condition=mode)
                sample = client.samples[-1]
                native = control.wait_for("dsh", lambda row: is_native(row, "recv", "session/cancel"))
                check(reply["cancel_requested"] and native["message"]["params"]["sessionId"] == fixture.native_session("dsh"),
                      "DSH cancellation did not reach the original native prompt")
                trial["cross_control"] = {"rpc": cancel, "sent_ns": sample["client_sent_ns"],
                    "reply_ns": sample["client_reply_ns"], "native_received_ns": native["monotonic_ns"],
                    "reply_latency_ns": sample["client_ns"],
                    "native_latency_ns": native["monotonic_ns"] - sample["client_sent_ns"]}
        control.release("kimi", "permission")
        callback = control.wait_for("kimi", lambda row: is_native(row, "send", "session/request_permission"))
        row = trial["permission"] = {"wire_return_ns": callback["monotonic_ns"], "native_rpc_id": callback["message"]["id"]}
        head = observe(client, task, row, lambda body: any(p.get("permission_review", {}).get("status") == "ready"
                       for p in body.get("pending_requests", [])), mode)
        pending, = head["pending_requests"]
        review = pending["permission_review"]
        row.update(connection_id=review["binding"]["connection_id"], review_sha256=review["review_sha256"],
                   update_count=review["update_count"], request_native_ref=review["binding"]["request_native_record_ref"])
        check(review["scope"]["command"] == fixture.COMMAND and row["update_count"] == EXPECTED_UPDATES + 1,
              "permission source differed from the original prefix sequence")
        client.measure("respond.kimi", mode, "respond", "kimi", option_id="reject", **review["respond_args"])
        Benchmark.until(client, "kimi", kimi, completed, timeout=5)
        terminated = Benchmark.until(client, "dsh", dsh, lambda h: h["state"] == "cancelled", timeout=5)
        check(terminated["native_stop_confirmed"], "DSH native cancel did not reach its terminal frame")
        trial["cross_control"].update(native_stop_confirmed=True, terminal_reply_ns=client.last_reply_ns)
        answer = client.tool("result", "kimi", task_id=task)
        check(answer["text"] == "offline permission answered" and answer["final"],
              "Kimi peer did not receive the correct native permission reply")
        trial["resources_after"] = resources()
    trial["committed_tool_sequences"] = tool_sequences(state, task)
    check(trial["committed_tool_sequences"] == list(range(initial, initial + EXPECTED_UPDATES + 1)),
          "committed native records did not match the 280 visibility observations")
    if mode == "cpu-and-disk":
        check(all(trial["pressure"][kind].get("operations", 0) > 0 for kind in ("cpu", "disk")),
              "CPU and disk pressure were not active")


def is_native(row, event, method):
    return row["event"] == event and row["message"].get("method") == method


def environment(root):
    for directory in ("home", "tmp"):
        (root / directory).mkdir(mode=0o700)
    return {"HOME": str(root / "home"), "TMPDIR": str(root / "tmp"), "PATH": os.defpath,
            "LANG": "en_US.UTF-8", "PYTHONDONTWRITEBYTECODE": "1"}


def one_trial(fixture, peer_control, peers, source, wheel, parent, mode, run):
    result = {"condition": mode, "run": run, "updates": [], "pressure": {}, "started_utc": utc(), "load_start": load()}
    started = now()
    with tempfile.TemporaryDirectory(prefix="trial.", dir=parent) as directory:
        root = Path(directory)
        state, trace, log, stacks = (root / name for name in ("state", "trace.json", "stderr", "stacks"))
        workspace = root / "workspace"
        workspace.mkdir()
        env = environment(root)
        # The replay launchers use env python3. Keep their monotonic clock on
        # the same basis as the driver and the installed MCP process.
        env["PATH"] = os.pathsep.join((str(wheel.parent), env["PATH"]))
        control = peer_control(root / "peers")
        adapter = V023(source, root, env, wheel_python=wheel)
        env.update(control.env, CHANCERY_BENCH_STACKS=str(stacks))
        client = Client(adapter.command(state, peers, trace), root, env, log, adapter)
        errors = []
        try:
            client.discover()
            drive(client, fixture, control, workspace, state, root, env, result)
        except Exception as error:
            errors.append(str(error))
        finally:
            try:
                client.close()
                result["audit"] = adapter.trace_result(trace, state, client.samples, mode, client.serial)
            except Exception as error:
                errors.append(str(error))
        result["mcp_samples"] = client.samples
        if trace.exists() and "permission" in result:
            permission = result["permission"]
            events = json.loads(trace.read_text(encoding="utf-8"))["permission_ingress"]
            bound = [event for event in events if (event["connection_id"], event["rpc_id"]) ==
                     (permission.get("connection_id"), permission["native_rpc_id"])]
            if len(bound) == 1 and "visible_ns" in permission:
                ingress = permission["received_ns"] = bound[0]["monotonic_ns"]
                permission["received_to_visible_ns"] = permission["visible_ns"] - ingress
            elif not errors:
                errors.append("permission visibility is missing its native ingress binding")
        for file, name in ((stacks, "thread_stacks"), (log, "stderr")):
            if file.exists() and file.stat().st_size:
                result[name] = file.read_text(encoding="utf-8", errors="replace")
        result.update(errors=errors, elapsed_ns=now() - started, load_end=load(),
                      exceedances=sum(row.get("over_window", False) for row in result["updates"]))
        result["status"] = "failed" if errors or result["exceedances"] else "complete"
        raw = json.dumps(result, ensure_ascii=False).replace(str(root), "<TRIAL_TMP>").replace(str(parent), "<BENCH_TMP>")
        raw = raw.replace(str(Path(__file__).resolve().parent), "<BENCH>").replace(str(source), "<SOURCE>")
        return json.loads(raw)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--tests", type=Path, default=Path(__file__).resolve().parents[2] / "tests")
    parser.add_argument("--wheel-python", type=Path, help="reuse the isolated interpreter with this snapshot installed")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=10, help="trials per condition")
    args = parser.parse_args()
    source = args.source.resolve(strict=True)
    tests = args.tests.resolve(strict=True)
    sys.path[:0] = [str(tests), str(tests / "contract")]
    import test_slow_read as fixture
    from peers.control import BINARIES, PeerControl

    check(fixture.UPDATES == EXPECTED_UPDATES and fixture.WINDOW_NS == LIMIT_NS, "contract request_2 shape changed")
    report = {"schema": "agent-chancery-request-2-mcp-v1", "threshold_ns": LIMIT_NS,
              "stack_threshold_ns": STACK_NS, "trials_per_condition": args.runs, "start_utc": utc(), "trials": [],
              "source_fingerprint": source_fingerprint(source, "src")}
    with tempfile.TemporaryDirectory(prefix="projection.") as directory:
        root = Path(directory).resolve()
        wheel = args.wheel_python.absolute() if args.wheel_python else install_wheel(
            source, root, environment(root), "src", Path(sys.executable))
        report["version"] = V023(source, root, {}, wheel_python=wheel).package["version"]
        for run in range(1, args.runs + 1):
            for mode in ("idle", "cpu-and-disk"):
                trial = one_trial(fixture, PeerControl, BINARIES, source, wheel, root, mode, run)
                report["trials"].append(trial)
                report["end_utc"] = utc()
                temporary = args.output.with_suffix(".json.tmp")
                temporary.write_text(json.dumps(report, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
                temporary.replace(args.output)
                print(f"{mode} {run}/{args.runs}: {trial['status']}, {len(trial['updates'])}/280 written, "
                      f"{trial['exceedances']} over window", flush=True)
    return int(any(row["status"] != "complete" for row in report["trials"]))


if __name__ == "__main__":
    raise SystemExit(main())

"""Run the same synthetic native events and MCP calls against either release."""

import argparse
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shlex
import shutil
from statistics import median
import subprocess
import sys
import tempfile
import time

from peer import MARKER, OPTIONS, PERMISSION_COMMAND, PERMISSION_OPTION, answer, partition
from stdio import Client
from v023 import V023

PROVIDERS = ("kimi", "dsh")
TASKS = 21
NATIVE_UPDATES = {"kimi": 284000, "dsh": 4700}
ROUNDS = {"kimi": 39, "dsh": 47}
AUDIT_LEVELS = ((0, 0), (1000, 150), (4000, 540), (10669, 1448))
ANSWER_SIZES = (6000, 48000, 192000)
PAGE = 5800
ARTIFACT = "Offline artifact. " * 1024
ARTIFACT_PATH = "offline.txt"
WAIT_SECONDS = .25


def check(condition, detail):
    if not condition:
        raise ValueError(detail)


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def completed(view):
    return view["state"] in {"completed", "prompt_ended"} and view.get("stop_reason") == "end_turn"


def distribution(values):
    values = sorted(values)
    return {"n": len(values), "p50": median(values),
            "p95": values[math.ceil(.95 * len(values)) - 1], "max": values[-1]}


def load():
    try:
        return list(os.getloadavg())
    except OSError:
        return None


def utc():
    return datetime.now(timezone.utc).isoformat()


def source_fingerprint(source, package):
    paths = [source / "pyproject.toml", *sorted((source / package).rglob("*.py"))]
    files = [[path.relative_to(source).as_posix(), hashlib.sha256(path.read_bytes()).hexdigest()]
             for path in paths]
    return {"files": len(files), "sha256": digest(json.dumps(files, separators=(",", ":")))}


def workload_definition(updates, audit_levels, repeats, warm_repetitions):
    return {"tasks_per_provider": TASKS, "seed_rounds": ROUNDS, "seed_update_targets": updates,
            "audit_fill_targets": [dict(zip(PROVIDERS, level)) for level in audit_levels],
            "history_characters": list(ANSWER_SIZES), "answer_page_characters": PAGE,
            "artifact_sha256": digest(ARTIFACT), "reopened_connections": repeats,
            "warm_repetitions_per_connection": warm_repetitions, "quiet_wait_seconds": WAIT_SECONDS}


class Benchmark:
    def __init__(self, root, adapter, env, report, smoke, kimi_updates, checkpoint):
        self.root, self.adapter, self.env, self.report = root, adapter, env, report
        self.state = root / "state"
        self.peers, self.tasks = {}, {provider: [] for provider in PROVIDERS}
        self.seed_poll = .05 if smoke else .5
        self.updates = {"kimi": 780, "dsh": 470} if smoke else dict(NATIVE_UPDATES)
        if kimi_updates is not None:
            self.updates["kimi"] = kimi_updates
        self.audit_levels = ((0, 0), (12, 4), (32, 8), (60, 12)) if smoke else AUDIT_LEVELS
        self.repeats, self.warm_n = (1, 2) if smoke else (3, 8)
        self.checkpoint = checkpoint
        self.report["workload"] = workload_definition(self.updates, self.audit_levels, self.repeats, self.warm_n)
        shell = shutil.which("sh", path=os.defpath)
        check(shell is not None, "a POSIX shell is required for the offline peers")
        for provider in PROVIDERS:
            peer = root / ("peer-" + provider)
            script = Path(__file__).with_name("peer.py").resolve()
            peer.write_text(f"#!{shell}\nexec " + shlex.join([sys.executable, "-I", "-B", str(script), provider])
                            + ' "$@"\n', encoding="utf-8")
            peer.chmod(0o700)
            self.peers[provider] = peer

    @contextmanager
    def connect(self, name, state=None):
        state = state or self.state
        trace, stderr = (self.root / f"{name}.{suffix}" for suffix in ("json", "stderr"))
        command = self.adapter.command(state, self.peers, trace)
        started = load()
        client = Client(command, self.root, self.env, stderr, self.adapter)
        row = {"name": name, "load_start": started, "samples": client.samples}
        self.report["connections"].append(row)

        def finish():
            eof, exited = client.close()
            row.update(self.adapter.trace_result(trace, state, client.samples, name, client.serial))
            row.update({"close_ns": exited - eof, "eof_to_server_return_ns": row["serve_return_ns"] - eof,
                        "audit_commit_after_eof_ns": max(0, row["last_audit_commit_ns"] - eof),
                        "load_end": load(), "status": "complete"})

        try:
            try:
                row["startup"] = client.discover()
                yield client
            except BaseException as failure:
                try:
                    finish()
                except Exception as cleanup:
                    failure.add_note(f"Connection evidence incomplete: {cleanup}")
                raise
            else:
                finish()
        except BaseException as failure:
            row["status"] = "failed"
            note = stderr.read_text(encoding="utf-8", errors="replace")[-5000:]
            if note:
                failure.add_note(note)
            raise

    @staticmethod
    def action(client, provider, case, *, workspace=None, task=None, **scenario):
        args = {"request_key": case, "instruction": MARKER + json.dumps({"case": case, **scenario})}
        if task is None:
            return client.tool("dispatch", provider, workspace=str(workspace), **args)
        return client.tool("followup", provider, task_id=task, **args)

    @staticmethod
    def until(client, provider, receipt, predicate, interval=.05, timeout=60):
        end = time.monotonic() + timeout
        while True:
            view = client.tool("status", provider, task_id=receipt["task_id"])
            if view.get("operation_id") == receipt["operation_id"]:
                if predicate(view):
                    return view
                if view["state"] in {"failed", "unknown", "needs_review", "interrupted", "cancelled"}:
                    sections = {}
                    for section in ("diagnostics", "stderr"):
                        sections[section] = client.tool("result", provider, task_id=receipt["task_id"],
                                                        section=section, limit=4000)["text"]
                    raise ValueError(f"{provider} unexpected terminal: {view}, {sections}")
            if time.monotonic() >= end:
                raise TimeoutError(f"{provider} did not reach expected state: {view}")
            time.sleep(interval)

    @staticmethod
    def validate_answer(page, size, offset=0, final=True):
        text = answer(size)
        check(page["text"] == text[offset:offset + PAGE] and page["final"] is final
              and page["snapshot_sha256"] == digest(text)
              and page["next_offset"] == min(offset + PAGE, size)
              and page["eof"] == (offset + PAGE >= size), "answer content, pagination, or finality mismatch")

    def read_to_eof(self, client, provider, *, size, final, **args):
        offset = 0
        while offset < size:
            page = client.tool("result", provider, limit=PAGE, offset=offset, **args)
            self.validate_answer(page, size, offset, final)
            if page.get("turn_id") is not None:
                args.setdefault("turn_id", page["turn_id"])
            offset = page["next_offset"]
        self.report.setdefault("answers_checked_to_eof", []).append({"provider": provider, "size": size,
            "final": final, "sha256": digest(answer(size)), "task_id": args["task_id"], "turn_id": args.get("turn_id")})

    def seed(self):
        beginning = time.monotonic()
        checkpoints = []
        self.report["seed"] = {"checkpoints": checkpoints}
        with self.connect("seed") as client:
            for provider, multi in (("kimi", 18), ("dsh", 5)):
                num = 0
                for index in range(TASKS):
                    workspace = self.root / f"{provider}-{index:02}"
                    workspace.mkdir()
                    (workspace / ARTIFACT_PATH).write_text(ARTIFACT, encoding="utf-8")
                    task_id = None
                    count = (1 if provider == "kimi" else 2) + (index < multi)
                    for turn in range(count):
                        num += 1
                        events = self.updates[provider] * num // ROUNDS[provider] - (
                            self.updates[provider] * (num - 1) // ROUNDS[provider])
                        size = ANSWER_SIZES[index] if provider == "kimi" and index < len(ANSWER_SIZES) and turn == 0 else 6000
                        receipt = self.action(client, provider, f"seed-{provider}-{index}-{turn}", workspace=workspace,
                                              task=task_id, mode="bulk", events=events, size=size)
                        task_id = receipt["task_id"]
                        view = self.until(client, provider, receipt, completed, interval=self.seed_poll, timeout=1500)
                        check(view["answer_characters"] == size, "seed answer length mismatch")
                        if turn == 0:
                            self.tasks[provider].append({"id": task_id, "turn": view["turn_id"], "size": size,
                                "chunks": max(1, partition(events, provider)[0])})
                    if index == 0 or (index + 1) % 7 == 0:
                        mark = {"provider": provider, "tasks": index + 1, "rounds": num,
                                "elapsed_s": time.monotonic() - beginning, "load": load()}
                        checkpoints.append(mark)
                        print(f"seed {provider}: {index + 1}/{TASKS} tasks, {mark['elapsed_s']:.1f}s",
                              file=sys.stderr, flush=True)
                        self.checkpoint()
                check(num == ROUNDS[provider], "seed round count mismatch")
        self.report["seed"]["native_journal_records"] = self.adapter.native_counts(self.state)
        for provider in PROVIDERS:
            check(self.report["seed"]["native_journal_records"][provider] >= self.updates[provider] + ROUNDS[provider],
                  "native journal is missing emitted updates")
        compact_start = time.monotonic_ns()
        self.report["compaction"] = self.adapter.compact(self.state)
        self.report["compaction_elapsed_ns"] = time.monotonic_ns() - compact_start
        self.checkpoint()

    def calls_page(self, client, provider, condition, cursor=None):
        page = client.measure(f"info.calls.{provider}", condition, "info", provider,
                              **self.adapter.calls_args(cursor))
        next_cursor, snapshot, facts = self.adapter.calls_cursor(page, cursor, provider)
        client.samples[-1].update(audit_page=1 if cursor is None else 2, page_content=facts)
        return next_cursor, snapshot

    def scale_audit(self):
        points = []
        self.report["audit_scale"] = points
        with self.connect("audit-scale") as client:
            for index, level in enumerate(self.audit_levels):
                previous = self.audit_levels[index - 1] if index else (0, 0)
                for provider, start, end in zip(PROVIDERS, previous, level):
                    for number in range(start, end):
                        task_id = self.tasks[provider][number % TASKS]["id"]
                        if number % 7 == 0:
                            client.tool("artifact", provider, task_id=task_id, relative_path=ARTIFACT_PATH,
                                        limit=PAGE)
                        else:
                            client.tool("status", provider, task_id=task_id)
                point = {"level": index, "fill_calls": dict(zip(PROVIDERS, level)), "load": load(),
                         "volume": {p: self.adapter.audit_size(self.state, p) for p in PROVIDERS}}
                points.append(point)
                for provider in PROVIDERS:
                    prior_hash = None
                    stable = 0
                    for _ in range(self.warm_n):
                        cursor, first = self.calls_page(client, provider, f"scale-{index}")
                        _, second = self.calls_page(client, provider, f"scale-{index}", cursor=cursor)
                        stable += first is not None and first == second
                        prior_hash = first
                    point.setdefault("page_snapshot", {})[provider] = prior_hash
                    point.setdefault("stable_page_pairs", {})[provider] = stable
                print(f"audit level {index}: {level[0]} Kimi, {level[1]} DSH fill calls", file=sys.stderr, flush=True)
        self.checkpoint()

    def retained_reads(self, client, condition):
        for provider in PROVIDERS:
            task_id = self.tasks[provider][10]["id"]
            for name, extra in (("status", {}), ("wait", {"seconds": 0})):
                view = client.measure(f"{name}.{provider}.terminal", condition, name, provider,
                                      task_id=task_id, **extra)
                ended = completed(view) or (provider == "dsh" and view["state"] == "closed"
                                            and view["stop_reason"] == "end_turn" and view["native_session_closed"])
                check(view["task_id"] == task_id and ended and not view.get("wait_timed_out"),
                      f"unexpected retained {provider} {name} state: {view}")
            task_page = client.measure(f"tasks.{provider}", condition, "tasks", provider, limit=100)
            check({item["task_id"] for item in task_page["tasks"]} == {t["id"] for t in self.tasks[provider]}
                  and task_page["next_cursor"] is None, "task inventory mismatch")
            artifact = client.measure(f"artifact.{provider}", condition, "artifact", provider,
                                      task_id=task_id, relative_path=ARTIFACT_PATH, limit=PAGE)
            check(artifact["text"] == ARTIFACT[:PAGE]
                  and artifact.get("sha256", artifact.get("snapshot_sha256")) == digest(ARTIFACT),
                  "artifact content mismatch")
            info = client.measure(f"info.{provider}", condition, "info", provider)
            check(info["availability"] == "not_live_verified" and info["binary"] == str(self.peers[provider]),
                  "offline peer path not in effective use")
            self.calls_page(client, provider, condition)
            for index, size in enumerate(ANSWER_SIZES if provider == "kimi" else (6000,)):
                row = self.tasks[provider][index]
                page = client.measure(f"result.{provider}.history.{size}", condition, "result", provider,
                                      task_id=row["id"], turn_id=row["turn"], limit=PAGE)
                self.validate_answer(page, size)

    def interactions(self, client, cycle):
        for index, size in enumerate(ANSWER_SIZES):
            row = self.tasks["kimi"][index]
            receipt = self.action(client, "kimi", f"current-{cycle}-{index}", task=row["id"],
                                  mode="current", size=size, chunks=row["chunks"])
            self.until(client, "kimi", receipt,
                       lambda view: view["state"] == "running" and view["answer_characters"] == size)
            condition = "first-current"
            for _ in range(self.warm_n + 1):
                live = client.measure("status.kimi.current", condition, "status", "kimi", task_id=row["id"])
                check(live["state"] == "running" and live["answer_characters"] == size,
                      "current answer was not projected")
                page = client.measure(f"result.kimi.current.{size}", condition, "result", "kimi",
                                      task_id=row["id"], limit=PAGE)
                self.validate_answer(page, size, final=False)
                condition = "warm"
            if cycle == 0:
                self.read_to_eof(client, "kimi", size=size, final=False, task_id=row["id"])
            client.tool("cancel", "kimi", task_id=row["id"])
            self.until(client, "kimi", receipt, lambda view: view["state"] == "cancelled")
        task = self.tasks["dsh"][0]["id"]
        held = self.action(client, "dsh", f"hold-{cycle}", task=task, mode="hold", quiet=True)
        self.until(client, "dsh", held, lambda view: view["state"] == "running" and view["answer_characters"] == 0)
        for index in range(self.warm_n + 1):
            condition = "first-request" if index == 0 else "warm"
            kimi_task = self.tasks["kimi"][3]["id"]
            receipt = self.action(client, "kimi", f"permission-{cycle}-{index}", task=kimi_task, mode="permission")
            self.until(client, "kimi", receipt,
                       lambda row: any(item.get("permission_review", {}).get("status") == "ready"
                                       for item in row.get("pending_requests", [])))
            view = client.measure("status.kimi.permission", condition, "status", "kimi", task_id=kimi_task)
            pending, = view["pending_requests"]
            review = pending["permission_review"]
            options = pending.get("params", {}).get("options", review.get("options"))
            check(options == OPTIONS and review["status"] == "ready"
                  and review["scope"]["command"] == PERMISSION_COMMAND, "synthetic permission review mismatch")
            wait = client.send_tool("wait", "dsh", task_id=task, seconds=WAIT_SECONDS)
            respond = client.send_tool("respond", "kimi", task_id=kimi_task, request_id=pending["request_id"],
                                       option_id=PERMISSION_OPTION, review_sha256=review["review_sha256"])
            response = client.receive_tool(respond, label="respond.kimi", condition=condition)
            delivery = response["delivery"]
            check(delivery.get("sent") or delivery.get("write_status") == "written",
                  "native permission reply was not sent")
            view = client.receive_tool(wait, label="wait.dsh.timeout", condition=condition, intentional_wait=WAIT_SECONDS)
            check(view["wait_timed_out"] and view["state"] == "running", "quiet wait did not time out on active task")
            self.until(client, "kimi", receipt, lambda row: row["state"] == "completed")
            final = client.tool("result", "kimi", task_id=kimi_task)
            check(final["text"] == "Offline permission selected " + PERMISSION_OPTION and final["final"],
                  "native peer did not confirm the exact permission selection")
        client.measure("cancel.dsh", "warm", "cancel", "dsh", task_id=task)
        self.until(client, "dsh", held, lambda view: view["state"] == "cancelled" and view["native_stop_confirmed"])

    def run(self):
        for cycle in range(self.repeats):
            with self.connect(f"empty-{cycle}", self.root / f"empty-{cycle}"):
                pass
        self.checkpoint()
        self.seed()
        self.scale_audit()
        for cycle in range(self.repeats):
            with self.connect(f"retained-{cycle}") as client:
                self.retained_reads(client, "reopened")
                for _ in range(self.warm_n):
                    self.retained_reads(client, "warm")
                if cycle == 0:
                    for provider in PROVIDERS:
                        for row in self.tasks[provider][:len(ANSWER_SIZES) if provider == "kimi" else 1]:
                            self.read_to_eof(client, provider, size=row["size"], final=True,
                                             task_id=row["id"], turn_id=row["turn"])
                self.interactions(client, cycle)
            print(f"retained cycle {cycle + 1}/{self.repeats}", file=sys.stderr, flush=True)
            self.checkpoint()
        self.report["final_native_journal_records"] = self.adapter.native_counts(self.state)


def summarize(report):
    groups = defaultdict(list)
    for connection in report["connections"]:
        for sample in connection["samples"]:
            if "handler_adjusted_ns" in sample and not sample.get("tool_error"):
                groups[sample["condition"], sample["label"]].append(sample)
    return {f"{condition}/{label}": {
        key: distribution([sample[key] for sample in group]) for key in
        ("handler_adjusted_ns", "ingress_to_durable_adjusted_ns", "audit_after_write_ns", "client_ns")
    } for (condition, label), group in sorted(groups.items())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="release source reference")
    parser.add_argument("--wheel-python", type=Path, help="reuse an interpreter with the release wheel installed")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true", help="small qualification workload, not the baseline")
    parser.add_argument("--kimi-updates", type=int, help="change only the Kimi history size")
    args = parser.parse_args()
    if args.kimi_updates is not None and (args.smoke or args.kimi_updates < 2 * ROUNDS["kimi"]):
        parser.error("--kimi-updates requires at least two updates per seed round and no --smoke")
    source = args.source.resolve(strict=True)
    wheel_python = args.wheel_python.absolute() if args.wheel_python else None
    report = {"schema": "agent-chancery-benchmark-v1",
              "smoke": args.smoke, "start_utc": utc(), "environment": {
        "system": platform.system(), "release": platform.release(), "machine": platform.machine(),
        "mac_version": platform.mac_ver()[0], "python": platform.python_version(),
        "cpu_count": os.cpu_count(), "initial_load": load()}, "connections": []}
    start = time.monotonic()
    report["status"] = "running"

    def checkpoint():
        temporary = args.output.with_suffix(args.output.suffix + ".tmp")
        temporary.write_text(json.dumps(report, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
        temporary.replace(args.output)

    with tempfile.TemporaryDirectory(prefix="cb.", dir=Path(tempfile.gettempdir()).resolve()) as directory:
        root = Path(directory)
        for name in ("home", "tmp"):
            (root / name).mkdir(mode=0o700)
        env = {"HOME": str(root / "home"), "TMPDIR": str(root / "tmp"), "PATH": os.defpath,
               "LANG": "en_US.UTF-8", "PYTHONDONTWRITEBYTECODE": "1"}
        try:
            report["source_fingerprint"] = source_fingerprint(source, "src")
            adapter = V023(source, root, env, wheel_python)
            report["source_version"] = adapter.package["version"]
            report["package"] = adapter.package
            Benchmark(root, adapter, env, report, args.smoke, args.kimi_updates, checkpoint).run()
            report["status"] = "complete"
        except Exception as failure:
            details = "\n".join([str(failure), *getattr(failure, "__notes__", [])])
            if wheel_python:
                details = details.replace(str(wheel_python.parent.parent), "<WHEEL_ENV>")
            report["status"] = "failed"
            report["error"] = {"type": type(failure).__name__,
                "message": details.replace(str(root), "<BENCH_TMP>").replace(str(source), "<SOURCE>")
                    .replace(str(Path(__file__).resolve().parent), "<BENCH>")}
            print(report["error"]["message"], file=sys.stderr)
    report.update({"end_utc": utc(), "elapsed_s": time.monotonic() - start, "summary": summarize(report)})
    checkpoint()
    return int(report["status"] != "complete")


if __name__ == "__main__":
    raise SystemExit(main())

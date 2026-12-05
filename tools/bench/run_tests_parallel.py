#!/usr/bin/env python3
"""Run pytest files in LPT shards and verify every collected node in JUnit."""

import argparse
from collections import Counter, defaultdict, deque
from contextlib import suppress
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
import hashlib
from io import BytesIO
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from xml.etree import ElementTree as ET


DEFAULT_SERIAL = "tests/contract/test_slow_read.py"
NODE_PROPERTY = "pytest_nodeid"
COLLECTION_PATH = "CHANCERY_PARALLEL_COLLECTION"
SESSION_LOG = "CHANCERY_PARALLEL_SESSION_LOG"
COLLECTION_ISSUES = []
PROCESS_ERRORS = (OSError, subprocess.SubprocessError, ValueError)
PS_ENV = {"PATH": os.defpath, "LC_ALL": "C"}


def pytest_configure(config):
    COLLECTION_ISSUES.clear()
    if not (destination := os.environ.get(SESSION_LOG)):
        return
    start = subprocess.Popen.__init__

    def record_session(process, *args, **kwargs):
        start(process, *args, **kwargs)
        if kwargs.get("start_new_session"):
            # Record direct children even when the test constructs a fresh env.
            # The parent runner can find these sessions after pytest has died.
            identity = ""
            with suppress(*PROCESS_ERRORS):
                identity = subprocess.run(
                    ["ps", "-p", str(process.pid), "-o", "lstart="],
                    capture_output=True, text=True, timeout=1, env=PS_ENV,
                ).stdout.strip()
            if identity or process.poll() is None:
                with open(destination, "a", encoding="utf-8") as stream:
                    stream.write(json.dumps([process.pid, identity]) + "\n")

    subprocess.Popen.__init__ = record_session
    config.add_cleanup(lambda: setattr(subprocess.Popen, "__init__", start))


# These hooks are loaded explicitly by pytest through -p. Save identities before
# JUnit mangles file separators, double colons and parameter IDs.
def pytest_collectreport(report):
    if os.environ.get(COLLECTION_PATH) and (report.skipped or report.failed):
        reason = report.longrepr
        if isinstance(reason, tuple):
            reason = reason[-1]
        COLLECTION_ISSUES.append((report.nodeid or ".", report.outcome, str(reason)))


def pytest_sessionfinish(session):
    if destination := os.environ.get(COLLECTION_PATH):
        Path(destination).write_text(
            json.dumps({
                "nodes": [item.nodeid for item in session.items],
                "issues": COLLECTION_ISSUES,
            }), encoding="utf-8",
        )


def pytest_itemcollected(item):
    item.user_properties.append((NODE_PROPERTY, item.nodeid))


def file_of(node):
    return node.partition("::")[0]


def temporary_root():
    root = TemporaryDirectory(prefix="chp-", dir="/tmp")
    if len(os.fsencode(Path(root.name).resolve())) >= 40:
        root.cleanup()
        raise ValueError("resolved temporary root must be shorter than 40 bytes")
    return root


def profile_weights(files, profile):
    sizes = {file: Path(file).stat().st_size for file in files}
    if profile is None:
        return sizes

    modules = {file.removesuffix(".py").replace("/", "."): file for file in files}
    seconds = defaultdict(float)
    for case in ET.parse(profile).iter("testcase"):
        file = case.get("file")
        if file not in sizes:
            module = case.get("classname", "")
            while module and module not in modules:
                module = module.rpartition(".")[0]
            file = modules.get(module)
        if file is not None:
            duration = float(case.get("time", "0"))
            if not math.isfinite(duration) or duration < 0:
                raise ValueError(f"invalid profile duration for {file}")
            seconds[file] += duration

    # Scale unprofiled files into seconds before comparing them to profiled ones.
    bytes_profiled = sum(sizes[file] for file in seconds)
    if not bytes_profiled or not sum(seconds.values()):
        return sizes
    seconds_per_byte = sum(seconds.values()) / bytes_profiled
    return {file: seconds.get(file, size * seconds_per_byte) for file, size in sizes.items()}


def lpt(files, weights, jobs):
    ordered = sorted(files, key=lambda file: (-weights[file], file))
    shards = [[] for _ in range(min(jobs, len(ordered)))]
    loads = [0.0] * len(shards)
    for file in ordered:
        slot = min(range(len(shards)), key=lambda slot: (loads[slot], len(shards[slot]), slot))
        shards[slot].append(file)
        loads[slot] += weights[file]
    return shards


def process_table():
    sample = subprocess.run(
        ["ps", "-ax", "-o", "pid=,ppid=,pgid=,rss=,state=,lstart="],
        capture_output=True, text=True, check=True, timeout=1, env=PS_ENV,
    )
    rows = {}
    for line in sample.stdout.splitlines():
        pid, parent, group, rss, state, birth = line.split(maxsplit=5)
        if not state.startswith("Z"):
            rows[int(pid)] = ProcessRow(int(parent), int(group), int(rss), birth.strip())
    if not rows:
        raise ValueError("empty process table")
    return rows


@dataclass
class ProcessRow:
    parent: int
    group: int
    rss: int
    birth: str


def descendants(table, roots):
    children = defaultdict(list)
    seen = set(roots)
    pending = list(roots)
    for pid, row in table.items():
        if pid != row.parent:
            children[row.parent].append(pid)
    for pid in pending:
        for child in children[pid]:
            if child not in seen:
                seen.add(child)
                pending.append(child)
    return seen


@dataclass
class Job:
    file: str
    process: subprocess.Popen
    log: Path
    xml: Path
    started: float
    sessions: Path
    wall: float = 0.0
    observed: dict[int, str] = field(default_factory=dict)
    leader_birth: str | None = None
    unverified_sessions: set[int] = field(default_factory=set)

    def owned_processes(self, table):
        # Check birth times before using a PID retained from an earlier snapshot.
        known = self.observed.copy()
        for line in self.sessions.read_text(encoding="utf-8").splitlines():
            pid, birth = json.loads(line)
            if birth:
                known[pid] = birth
            elif pid in table:
                self.unverified_sessions.add(pid)
        leader = self.process.pid
        if self.process.returncode is None and leader in table:
            if self.leader_birth is None:
                self.leader_birth = table[leader].birth
            known[leader] = self.leader_birth
        roots = {
            pid for pid, birth in known.items()
            if pid in table and table[pid].birth == birth
        }
        groups = {table[pid].group for pid in roots if pid == table[pid].group}
        if leader not in table or leader in roots:
            groups.add(leader)
        # An orphan can still belong to the job's original process group.
        roots.update(pid for pid, row in table.items() if row.group in groups)
        owned = descendants(table, roots)
        self.unverified_sessions.difference_update(owned)
        self.observed = {pid: table[pid].birth for pid in owned}
        return owned


HOST_ENV_PREFIXES = ("CLAUDE", "ANTHROPIC", "ANTIGRAVITY_", "AGY_CLI_")
HOST_ENV_KEYS = frozenset({
    "CODEX_THREAD_ID",
    "HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy",
    "SSL_CERT_FILE", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS",
})


def build_worker_env(environ, worker_root, *, inherit_host_env=False, cwd=None):
    base = dict(environ)
    if not inherit_host_env:
        for key in list(base):
            if key.startswith(HOST_ENV_PREFIXES) or key in HOST_ENV_KEYS:
                base.pop(key, None)
    root = Path(cwd or Path.cwd()).resolve()
    pythonpath = [str(Path(__file__).resolve().parent)]
    for extra in (root / "tests", root / "tests" / "contract"):
        if extra.is_dir():
            text = str(extra)
            if text not in pythonpath:
                pythonpath.append(text)
    existing = base.get("PYTHONPATH")
    if existing:
        pythonpath.append(existing)
    base.update({
        "TMPDIR": str(worker_root),
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTEST_ADDOPTS": "",
        "PYTHONPATH": os.pathsep.join(pythonpath),
    })
    base.pop(COLLECTION_PATH, None)
    return base


class Run:
    def __init__(self, args, root):
        self.args = args
        self.root = root
        self.started = time.monotonic()
        self.deadline = self.started + args.timeout if args.timeout else math.inf
        self.peak_rss = None
        self.sample_at = self.started
        self.active = {}
        self.allowed_collection_skips = set()
        self.cleanup_errors = []

    def check_deadline(self, phase):
        if time.monotonic() >= self.deadline:
            raise TimeoutError(f"run exceeded {self.args.timeout:g}s {phase}")

    def start(self, slot, job_id, file, targets, *, collect=False):
        self.check_deadline(f"before starting {file}")
        worker_root = self.root / f"w{slot}"
        if len(os.fsencode(worker_root.resolve())) >= 40:
            raise ValueError("resolved worker temporary root must be shorter than 40 bytes")
        worker_root.mkdir(exist_ok=True)
        env = build_worker_env(
            os.environ, worker_root,
            inherit_host_env=getattr(self.args, "inherit_host_env", False),
        )
        log = worker_root / f"{job_id}.log"
        xml = worker_root / f"{job_id}.xml"
        sessions = worker_root / f"{job_id}.sessions"
        sessions.touch(exist_ok=False)
        env[SESSION_LOG] = str(sessions)
        command = [
            self.args.python, "-m", "pytest", "-q", "-p", "no:cacheprovider",
            "-p", Path(__file__).stem, "--basetemp", str(worker_root / "pt"),
        ]
        for group in self.args.v024:
            command.append(f"--v024={group}")
        if self.args.markexpr is not None:
            command.extend(("-m", self.args.markexpr))
        if collect:
            env[COLLECTION_PATH] = str(self.root / "collection.json")
            command.append("--collect-only")
        else:
            command.extend((
                "-o", "junit_family=xunit1", "-o", "junit_duration_report=total",
                "--junitxml", str(xml),
            ))
        started = time.monotonic()
        with log.open("wb") as output:
            process = subprocess.Popen(
                [*command, "--", *targets], env=env, stdin=subprocess.DEVNULL,
                stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
            )
        self.active[slot] = Job(file, process, log, xml, started, sessions)

    def poll(self):
        now = time.monotonic()
        if now >= self.sample_at:
            try:
                table = process_table()
                for job in self.active.values():
                    job.owned_processes(table)
                pids = descendants(table, [os.getpid()])
                rss = sum(table[pid].rss for pid in pids if pid in table)
                if rss:
                    self.peak_rss = max(rss, self.peak_rss or 0)
            except PROCESS_ERRORS:
                # Cleanup independently retries the table and reports failures.
                pass
            self.sample_at = now + 0.25

        finished = {}
        for slot, job in self.active.items():
            if job.process.poll() is not None:
                job.wall = time.monotonic() - job.started
                finished[slot] = job
        names = ", ".join(job.file for job in self.active.values())
        self.check_deadline(f"while running {names}" if names else "between batches")
        for slot, job in finished.items():
            if job.process.returncode:
                self.stop_job(job)
            del self.active[slot]
        return finished

    def stop_job(self, job):
        try:
            limit = time.monotonic() + 2
            while owned := job.owned_processes(process_table()):
                if time.monotonic() >= limit:
                    raise TimeoutError(f"live processes remain after SIGKILL: {sorted(owned)}")
                # Stop pytest first so it cannot launch further sessions.
                for pid in [job.process.pid, *sorted(owned - {job.process.pid})]:
                    if pid in owned:
                        with suppress(ProcessLookupError):
                            os.kill(pid, signal.SIGKILL)
                job.process.poll()
                time.sleep(0.02)
            job.process.wait(timeout=1)
            if job.unverified_sessions:
                raise ValueError(f"session identities unavailable: {sorted(job.unverified_sessions)}")
        except PROCESS_ERRORS as exc:
            if job.process.poll() is None:
                with suppress(ProcessLookupError):
                    os.killpg(job.process.pid, signal.SIGKILL)
                with suppress(subprocess.TimeoutExpired):
                    job.process.wait(timeout=1)
            message = f"{job.file}: could not verify descendant cleanup: {exc}"
            self.cleanup_errors.append(message)
            print(f"Warning: {message}", file=sys.stderr)

    def stop_active(self):
        for slot, job in list(self.active.items()):
            self.stop_job(job)
            del self.active[slot]

    def collect(self):
        self.start(0, "collect", "collection", self.args.targets, collect=True)
        while not (finished := self.poll()):
            time.sleep(0.05)
        job = finished[0]
        manifest = self.root / "collection.json"
        if manifest.exists():
            collection = json.loads(manifest.read_text(encoding="utf-8"))
            nodes = collection["nodes"]
            allowed = set(self.args.allow_skip)
            issues = [
                f"collection {outcome}: {path}: {reason}"
                for path, outcome, reason in collection["issues"]
                if outcome == "failed" or path not in allowed
            ]
            if issues:
                raise ValueError("\n".join(issues))
            self.allowed_collection_skips = {
                path for path, outcome, _ in collection["issues"] if outcome == "skipped"
            }
        if job.process.returncode:
            show_log(job)
            raise ValueError(f"collection exited {job.process.returncode}")
        if not manifest.exists():
            raise ValueError("pytest did not write the collection manifest")
        duplicates = [node for node, count in Counter(nodes).items() if count > 1]
        if not nodes or duplicates:
            raise ValueError(f"empty or duplicate collection: {duplicates}")
        return nodes

    def execute(self, shards, targets, first_slot):
        queues = [deque(shard) for shard in shards]
        results = []
        while self.active or any(queues):
            for index, queue in enumerate(queues):
                slot = first_slot + index
                if queue and slot not in self.active:
                    file = queue.popleft()
                    self.start(slot, len(results), file, targets[file])
            for slot, job in self.poll().items():
                results.append(job)
                print(
                    f"[w{slot}] pytest={job.process.returncode} {job.wall:.2f}s {job.file}",
                    flush=True,
                )
            if self.active:
                time.sleep(0.05)
        return results


def show_log(job):
    print(f"--- pytest output for {job.file} (exit {job.process.returncode}) ---", file=sys.stderr)
    print(job.log.read_text(encoding="utf-8", errors="replace"), file=sys.stderr, end="")


def merge_results(jobs, expected, allowed_skips, destination):
    root = ET.Element("testsuites")
    errors = []
    seen = Counter()
    counts = Counter()
    file_seconds = {}
    for job in jobs:
        file_seconds[job.file] = 0.0
        if job.process.returncode:
            errors.append(f"{job.file}: pytest exited {job.process.returncode}")
            show_log(job)
        try:
            document = ET.parse(job.xml).getroot()
            suites = [document] if document.tag == "testsuite" else document.findall("testsuite")
            if not suites:
                raise ValueError("no testsuite in JUnit report")
        except (OSError, ET.ParseError, ValueError) as exc:
            errors.append(f"{job.file}: cannot merge JUnit: {exc}")
            continue

        for suite in suites:
            suite.set("name", job.file)
            root.append(suite)
            for case in suite.iter("testcase"):
                properties = case.findall(f"properties/property[@name='{NODE_PROPERTY}']")
                node = properties[0].get("value") if len(properties) == 1 else None
                if not node:
                    errors.append(f"{job.file}: missing unique node identity for {case.get('name')}")
                else:
                    seen[node] += 1
                    if file_of(node) != job.file:
                        errors.append(f"{job.file}: executed node from another file: {node}")

                file_seconds[job.file] += float(case.get("time", "0"))
                outcomes = [
                    (tag, label) for tag, label in (
                        ("error", "errors"), ("failure", "failed"), ("skipped", "skipped"),
                    ) if case.find(tag) is not None
                ]
                if not outcomes:
                    counts["passed"] += 1
                for tag, label in outcomes:
                    counts[label] += 1
                    if tag != "skipped" or node not in allowed_skips:
                        message = case.find(tag).get("message", "")
                        errors.append(f"{label}: {node or job.file}: {message}")

    for node in sorted(expected - seen.keys()):
        errors.append(f"missing node: {node}")
    for node in sorted(seen.keys() - expected):
        errors.append(f"unexpected node: {node}")
    for node, count in sorted(seen.items()):
        if count > 1:
            errors.append(f"duplicate node ({count} reports): {node}")

    destination.parent.mkdir(parents=True, exist_ok=True)
    ET.indent(root)
    ET.ElementTree(root).write(destination, encoding="utf-8", xml_declaration=True)
    return seen, counts, file_seconds, errors


def positive_seconds(value):
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("must be a finite number greater than zero")
    return seconds


def arguments():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("targets", nargs="+", help="pytest test paths, files or node IDs")
    parser.add_argument("-j", "--jobs", type=int, default=1, help="parallel shards (default: 1)")
    parser.add_argument("--python", default=sys.executable, help="interpreter containing pytest")
    parser.add_argument("--profile-xml", type=Path, help="historical pytest JUnit timing report")
    parser.add_argument("--junitxml", type=Path, required=True, help="merged JUnit output file")
    parser.add_argument("--serial", action="append", help=(
        f"repeatable file or glob for the serial tail, replacing the default ({DEFAULT_SERIAL})"
    ))
    parser.add_argument("--allow-skip", action="append", default=[], metavar="NODEID",
                        help="allow a skip of this exact collected node or collection path")
    parser.add_argument("--v024", action="append", default=[], help="pytest --v024 group")
    parser.add_argument("-m", dest="markexpr", help="pytest marker expression")
    parser.add_argument("--timeout", type=positive_seconds, help="run deadline in seconds")
    parser.add_argument("--baseline-seconds", type=positive_seconds,
                        help="measured -j 1 wall time for speedup calculation")
    parser.add_argument("--inherit-host-env", action="store_true",
                        help="keep host session and proxy/CA variables instead of stripping them")
    args = parser.parse_intermixed_args()
    if args.jobs < 1:
        parser.error("--jobs must be at least 1")
    return args


def run_tests(run, profile):
    args = run.args
    nodes = run.collect()
    expected = set(nodes)
    allowed_skips = set(args.allow_skip)
    if unknown := allowed_skips - expected - run.allowed_collection_skips:
        raise ValueError(f"--allow-skip node(s) not collected: {sorted(unknown)}")

    by_file = defaultdict(list)
    for node in nodes:
        by_file[file_of(node)].append(node)
    weights = profile_weights(by_file, profile)
    serial = sorted(
        file for file in by_file
        if any(fnmatchcase(file, p) for p in (args.serial or [DEFAULT_SERIAL]))
    )
    shards = lpt(by_file.keys() - set(serial), weights, args.jobs)
    restricted = any("::" in target for target in args.targets)
    targets = {file: group if restricted else [file] for file, group in by_file.items()}
    print(f"Collected {len(nodes)} nodes in {len(by_file)} files", flush=True)
    parallel_jobs = run.execute(shards, targets, first_slot=1)
    serial_jobs = run.execute([serial], targets, first_slot=len(shards) + 1)
    merged = run.root / "merged.xml"
    seen, counts, seconds, errors = merge_results(
        parallel_jobs + serial_jobs, expected, allowed_skips, merged,
    )

    elapsed = time.monotonic() - run.started
    baseline = args.baseline_seconds or (elapsed if args.jobs == 1 else None)
    speedup = f"{baseline / elapsed:.2f}x" if baseline else "unknown (supply --baseline-seconds)"
    peak = f"{run.peak_rss / 1024:.1f} MiB" if run.peak_rss is not None else "unknown"
    digest = hashlib.sha256(json.dumps(sorted(expected), ensure_ascii=True).encode()).hexdigest()
    duplicates = sum(count - 1 for count in seen.values())
    print(f"Wall {elapsed:.2f}s | speedup {speedup} | peak process-tree RSS {peak}")
    print(" | ".join(f"{counts[key]} {key}" for key in ("passed", "skipped", "failed", "errors")))
    print(
        f"Nodes: {len(expected)} collected, {len(seen)} unique in JUnit, "
        f"{len(expected - seen.keys())} missing, {len(seen.keys() - expected)} unexpected, "
        f"{duplicates} duplicate report(s) | collected SHA-256 {digest}"
    )
    if parallel_jobs:
        print(f"Last parallel file to finish: {parallel_jobs[-1].file}")
    if serial_jobs:
        print("Serial tail: " + ", ".join(job.file for job in serial_jobs))
    print("Files by cumulative pytest node time (* marks the slowest 10):")
    for rank, file in enumerate(sorted(seconds, key=lambda path: (-seconds[path], path)), 1):
        marker = "*" if rank <= 10 else " "
        print(f" {marker} {seconds[file]:8.2f}s  {file}")
    for error in errors:
        print(f"Error: {error}", file=sys.stderr)
    run.check_deadline("before publishing JUnit")
    args.junitxml.parent.mkdir(parents=True, exist_ok=True)
    args.junitxml.write_bytes(merged.read_bytes())
    print(f"Merged JUnit: {args.junitxml}")
    run.check_deadline("before returning")
    return int(bool(errors or run.cleanup_errors))


def main():
    args = arguments()
    try:
        profile = args.profile_xml
        try:
            # Preserve a timing profile reused as the destination this run.
            if profile and profile.resolve() == args.junitxml.resolve():
                profile = BytesIO(profile.read_bytes())
        finally:
            args.junitxml.unlink(missing_ok=True)

        with temporary_root() as directory:
            run = Run(args, Path(directory))
            try:
                return run_tests(run, profile)
            except BaseException as exc:
                args.junitxml.unlink(missing_ok=True)
                if isinstance(exc, TimeoutError):
                    for job in run.active.values():
                        show_log(job)
                raise
            finally:
                run.stop_active()
                if run.cleanup_errors:
                    print(f"Cleanup unverified for {len(run.cleanup_errors)} job(s)", file=sys.stderr)
    except KeyboardInterrupt:
        print("Interrupted", file=sys.stderr)
        return 130
    except (OSError, ValueError, ET.ParseError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    # Give SIGTERM the same cleanup path as a terminal interrupt.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    sys.exit(main())

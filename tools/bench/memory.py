"""Measure per-serve RSS on macOS with the shared offline MCP workload."""

import argparse
from contextlib import contextmanager
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import signal
import sys
import tempfile
import threading
import time

from compare import COMMON, NEW, OLD, pin
from projection import environment
from run import Benchmark, check, distribution, load, utc, workload_definition
from stdio import Client
from build import install_wheel
from v023 import V023

VERSIONS = (OLD, NEW)
ENTRY = {OLD: "chancery.cli", NEW: "chancery.cli"}
PRODUCT = {"chancery"}
SERVE = """
import runpy
import sys

peak, census, entry = sys.argv[1:4]
sys.argv = [entry, *sys.argv[4:]]
handler = '_handle'
suffix = '/chancery/api/stdio.py'

def snapshot(frame, event, value):
    if (event == 'return' and frame.f_code.co_name == handler
            and frame.f_code.co_filename.endswith(suffix)
            and frame.f_locals.get('method') == 'tools/list'):
        sys.setprofile(None)
        # The normal -m launcher also puts the entry module in __main__.
        names = (set(sys.modules) - {'__main__'}) | {entry}
        with open(census, 'w', encoding='utf-8') as stream:
            stream.write('\\n'.join(sorted(names)) + '\\n')

if census:
    sys.setprofile(snapshot)
try:
    runpy.run_module(entry, run_name='__main__', alter_sys=True)
finally:
    # RUSAGE_SELF excludes native peers. On macOS wait4 can include their maxima.
    import resource
    maximum = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    with open(peak, 'w', encoding='ascii') as stream:
        stream.write(str(maximum))
"""


class ResidentSize:
    def __init__(self):
        self.read = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pidinfo
        self.read.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64,
                              ctypes.c_void_p, ctypes.c_int]
        self.read.restype = ctypes.c_int

    def __call__(self, pid):
        # proc_taskinfo is 6 uint64_t fields followed by 12 int32_t fields.
        task = (ctypes.c_uint64 * 12)()
        size = ctypes.sizeof(task)
        if self.read(pid, 4, 0, task, size) != size:  # PROC_PIDTASKINFO
            raise OSError(ctypes.get_errno(), "proc_pidinfo(PROC_PIDTASKINFO) failed")
        return task[1]


class MemoryBenchmark(Benchmark):
    def __init__(self, *args, version, rss):
        super().__init__(*args)
        self.version, self.rss = version, rss
        self.census = None

    def command(self, state, peak):
        python = str(self.adapter.wheel_python)
        entry = ENTRY[self.version]
        args = self.adapter.serve_args(state, self.peers)
        return [python, "-I", "-B", "-c", SERVE, str(peak), str(self.census or ""), entry, *args]

    @contextmanager
    def connect(self, name, state=None):
        log = self.root / f"{name}.stderr"
        peak = self.root / f"{name}.rss"
        row = {"name": name, "started_utc": utc(), "load_start": load()}
        self.report["connections"].append(row)
        client = Client(self.command(state or self.state, peak), self.root, self.env, log, self.adapter)
        try:
            row["startup"] = client.discover()
            check(row["startup"]["tools"], "empty MCP tools/list")
            sample_start = time.monotonic_ns()
            row["ready_rss_bytes"] = self.rss(client.process.pid)
            row["ready_sample_ns"] = time.monotonic_ns() - sample_start
            yield client
            client.close()
            row["peak_rss_bytes"] = int(peak.read_text(encoding="ascii"))
            check(row["ready_rss_bytes"] > 0 and row["peak_rss_bytes"] >= row["ready_rss_bytes"],
                  "inconsistent RSS measurement")
            row["status"] = "complete"
        except BaseException as failure:
            row["status"] = "failed"
            if client.process.returncode is None:
                try:
                    client.close()
                except Exception as cleanup:
                    failure.add_note(f"Shutdown: {cleanup}")
            stderr = log.read_text(encoding="utf-8", errors="replace")[-3000:]
            if stderr:
                failure.add_note(stderr)
            raise
        finally:
            row.update(end_utc=utc(), load_end=load())
            self.checkpoint()


def module_groups(names):
    groups = {"product": [], "stdlib": [], "third_party": []}
    for name in sorted(names):
        top = name.split(".", 1)[0]
        if top in PRODUCT:
            groups["product"].append(name)
        elif top in sys.stdlib_module_names:
            groups["stdlib"].append(name)
        else:
            groups["third_party"].append(name)
    return groups


def trial(report, builds, root, version, name, checkpoint, rss, *,
          smoke=False, kimi_updates=None):
    home = root / f"{name}-{version}"
    home.mkdir()
    env = environment(home)
    source, wheel = builds[version]
    adapter = V023(source, home, env, wheel_python=wheel)
    return MemoryBenchmark(home, adapter, env, report, smoke, kimi_updates, checkpoint,
                           version=version, rss=rss)


def measure(args, root, report, checkpoint):
    rss = ResidentSize()
    env = environment(root)
    builds = {}
    for version, source, package, extra, adapter in (
        (OLD, args.baseline, "src", (), V023),
        (NEW, args.candidate, "src", (), V023),
    ):
        snapshot, build = root / version, root / f"wheel-{version}"
        pinned = pin(str(source), snapshot, package, (*COMMON, package, *extra), env)
        build.mkdir()
        wheel = install_wheel(snapshot, build, env, package, Path(sys.executable))
        artifact, = (build / "wheel").glob("*.whl")
        report["sources"][version] = {
            **pinned, "package": adapter(snapshot, build, env, wheel).package,
            "wheel_sha256": hashlib.sha256(artifact.read_bytes()).hexdigest(),
        }
        builds[version] = snapshot, wheel
    checkpoint()

    startup_builds = {}
    for version in VERSIONS:
        startup_builds[version] = trial(report["startup"][version], builds, root, version,
                                       "startup", checkpoint, rss)
    for index in range(args.startups):
        for version in VERSIONS:
            bench = startup_builds[version]
            name = f"empty-{index + 1:02}"
            with bench.connect(name, bench.root / name):
                pass

    module_names = {}
    for version in VERSIONS:
        module_report = report["module_census"].setdefault(version, {"connections": []})
        bench = trial(module_report, builds, root, version, "census", checkpoint, rss)
        bench.census = bench.root / "modules.txt"
        with bench.connect("empty-module-census"):
            pass
        names = set(bench.census.read_text(encoding="utf-8").splitlines())
        check(ENTRY[version] in names and "sys" in names, "module census missing")
        module_names[version] = names
        module_report["modules"] = module_groups(names)
    report["only_in"] = {version: module_groups(module_names[version] - module_names[other])
                         for version, other in ((OLD, NEW), (NEW, OLD))}
    checkpoint()

    for version in VERSIONS:
        print(f"representative workload: {version}", file=sys.stderr, flush=True)
        data = report["representative"].setdefault(version, {"connections": []})
        bench = trial(data, builds, root, version, "representative", checkpoint, rss,
                      smoke=args.smoke, kimi_updates=None if args.smoke else args.kimi_updates)
        bench.repeats, bench.warm_n = 1, 2
        data["workload"] = workload_definition(bench.updates, bench.audit_levels, bench.repeats, bench.warm_n)
        bench.run()
        data["status"] = "complete"
        checkpoint()

    retained = {}
    for version in reversed(VERSIONS):
        print(f"prepare retained state: {version}", file=sys.stderr, flush=True)
        data = report["retained_preparation"].setdefault(version, {"connections": []})
        bench = trial(data, builds, root, version, "retained", checkpoint, rss, smoke=args.smoke)
        bench.warm_n = 1
        data["workload"] = workload_definition(bench.updates, bench.audit_levels, 0, bench.warm_n)
        bench.seed()
        bench.scale_audit()
        data["audit_after_close"] = {p: bench.adapter.audit_size(bench.state, p) for p in bench.tasks}
        data["state_file_bytes"] = sum(p.stat().st_size for p in bench.state.rglob("*") if p.is_file())
        data["status"] = "complete"
        retained[version] = bench.state
        checkpoint()

    for index in range(args.startups):
        for version in VERSIONS:
            with startup_builds[version].connect(f"retained-{index + 1:02}", retained[version]):
                pass


def summarize(report):
    for version, data in report["startup"].items():
        data["summary"] = {}
        for scope in ("empty", "retained"):
            rows = [row for row in data["connections"]
                    if row["name"].startswith(scope + "-") and row.get("status") == "complete"]
            if rows:
                data["summary"][scope] = {key: distribution([row[key] for row in rows])
                                          for key in ("ready_rss_bytes", "peak_rss_bytes")}
    for data in report["representative"].values():
        loaded = [row for row in data["connections"]
                  if not row["name"].startswith("empty-") and row.get("status") == "complete"]
        if loaded:
            data["max_observed_peak_rss_bytes"] = max(row["peak_rss_bytes"] for row in loaded)


def timeout(signum, frame):
    raise TimeoutError("memory benchmark time limit reached")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--startups", type=int, default=10, help="starts per version and database")
    parser.add_argument("--kimi-updates", type=int, default=28400, help="Kimi updates in the peak RSS run")
    parser.add_argument("--timeout-minutes", type=int, default=80)
    parser.add_argument("--smoke", action="store_true", help="qualify with small retained and peak RSS runs")
    args = parser.parse_args()
    if sys.platform != "darwin" or args.startups < 1 or args.kimi_updates < 78 or args.timeout_minutes < 1:
        parser.error("requires macOS, at least one start, 78 Kimi updates and a positive time limit")
    report = {
        "schema": "chancery-bench-memory-v1", "status": "running", "smoke": args.smoke,
        "start_utc": utc(), "sources": {}, "environment": {
            "darwin": platform.release(), "macos": platform.mac_ver()[0],
            "machine": platform.machine(), "python": platform.python_version(),
            "logical_cpus": os.cpu_count(),
        }, "rss_unit": "bytes",
        "startup": {v: {"connections": []} for v in VERSIONS},
        "module_census": {}, "representative": {}, "retained_preparation": {},
        "machine_load_samples": [],
    }
    stop = threading.Event()

    def sample_load():
        while not stop.is_set():
            report["machine_load_samples"].append({"at_utc": utc(), "load": load()})
            stop.wait(10)

    def checkpoint():
        temporary = args.output.with_suffix(args.output.suffix + ".tmp")
        temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        temporary.replace(args.output)

    start = time.monotonic()
    sampler = threading.Thread(target=sample_load, daemon=True)
    sampler.start()
    signal.signal(signal.SIGALRM, timeout)
    signal.alarm(args.timeout_minutes * 60)
    try:
        with tempfile.TemporaryDirectory(prefix="chancery-memory.") as directory:
            root = Path(directory).resolve()
            try:
                measure(args, root, report, checkpoint)
                report["status"] = "complete"
            except (Exception, KeyboardInterrupt) as failure:
                details = "\n".join([str(failure), *getattr(failure, "__notes__", [])])
                for path, label in ((root, "BENCH_TMP"), (Path.home(), "HOME")):
                    details = details.replace(str(path), f"<{label}>")
                report.update(status="failed", error={"type": type(failure).__name__, "message": details})
                print(details, file=sys.stderr, flush=True)
    finally:
        signal.alarm(0)
        stop.set()
        sampler.join()
    report.update(end_utc=utc(), elapsed_s=time.monotonic() - start)
    summarize(report)
    checkpoint()
    return int(report["status"] != "complete")


if __name__ == "__main__":
    raise SystemExit(main())

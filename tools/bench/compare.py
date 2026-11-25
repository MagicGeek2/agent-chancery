"""Run the complete offline comparison against pinned source directories or Git commits."""

import argparse
import hashlib
from importlib.metadata import version as installed_version
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from xml.etree import ElementTree

from projection import environment
from run import distribution, source_fingerprint, summarize, utc
from build import install_wheel, run
from v023 import V023, module_digests

BENCH = Path(__file__).resolve().parent
REPO = BENCH.parents[1]
COMMON = ("pyproject.toml", "LICENSE")
TOOLS_SPEC = "tests/fixtures/tools.json"
TESTS = ("tests/contract", "tests/unit", "tests/conftest.py", "tests/peers",
         *("tests/fixtures/" + name for name in ("native", "hosts", "usage", "journal_faults", "maintenance_faults")))
OLD, NEW = "baseline", "candidate"


def copy_input(source, target, env):
    target.parent.mkdir(parents=True, exist_ok=True)
    if sys.platform == "darwin":
        run(["cp", "-cR", str(source), str(target)], env, target.parent, quiet=True)
    elif source.is_dir():
        shutil.copytree(source, target, ignore=shutil.ignore_patterns("__pycache__"))
    else:
        shutil.copy2(source, target)


def pin(selector, target, package, paths, env):
    target.mkdir()
    source = Path(selector).expanduser()
    if source.is_dir():
        source = source.resolve()
        before = source_fingerprint(source, package)
        for relative in paths:
            if (source / relative).exists():
                copy_input(source / relative, target / relative, env)
        if before != source_fingerprint(target, package) or before != source_fingerprint(source, package):
            raise ValueError(f"source changed during the copy for {target.name}")
        provenance = {"kind": "directory"}
    else:
        git = ["git", "-C", str(REPO)]
        git_env = {**env, "GIT_NO_LAZY_FETCH": "1"}
        commit = run([*git, "rev-parse", "--verify", "--end-of-options", selector + "^{commit}"],
                     git_env, target, quiet=True)
        tracked = run([*git, "ls-tree", "-r", "--name-only", "-z", commit, "--", *paths],
                      git_env, target, quiet=True).split("\0")
        present = [name for name in paths if any(p == name or p.startswith(name + "/") for p in tracked)]
        if not set((*COMMON, package)).issubset(present):
            raise ValueError(f"required source files are missing from commit {commit}")
        archive = target.parent / (target.name + ".tar")
        subprocess.run([*git, "archive", "--format=tar", "--output", str(archive), commit, "--", *present],
                       env=git_env, cwd=target, check=True)
        with tarfile.open(archive) as document:
            document.extractall(target, filter="data")
        archive.unlink()
        provenance = {"kind": "commit", "commit": commit}
    if not all((target / path).exists() for path in (*COMMON, package)):
        raise ValueError(f"required source files are missing for {target.name}")
    return {**provenance, "fingerprint": source_fingerprint(target, package)}


def pin_tests(candidate, fallback, env):
    origins = {}
    for relative in (*TESTS, TOOLS_SPEC):
        target = candidate / relative
        if target.exists():
            origins[relative] = "candidate"
        elif (fallback / relative).exists():
            copy_input(fallback / relative, target, env)
            origins[relative] = "tests_from"
    if not (candidate / "tests/contract/test_slow_read.py").is_file() or not (candidate / "tests/unit").is_dir():
        raise ValueError("the request_2 fixture or unit tests are missing from the benchmark inputs")
    files = {}
    for root in (candidate / "tests", candidate / "docs"):
        for path in sorted(root.rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts and path.suffix != ".pyc":
                files[path.relative_to(candidate).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return {"origins": origins, "files_sha256": files}


def prepare(args, root):
    env = environment(root)
    baseline, candidate = root / OLD, root / NEW
    sources = {OLD: pin(args.baseline, baseline, "src", (*COMMON, "src"), env),
               NEW: pin(args.candidate, candidate, "src", (*COMMON, "src", *TESTS, TOOLS_SPEC), env)}
    sources[NEW]["modules_sha256"] = module_digests(candidate)
    tests = pin_tests(candidate, args.tests_from, env)
    wheels = {}
    for version, source, package, adapter in ((OLD, baseline, "src", V023), (NEW, candidate, "src", V023)):
        build = root / ("wheel-" + version)
        build.mkdir()
        wheel = install_wheel(source, build, env, package, Path(sys.executable), target=source / ".venv")
        sources[version]["wheel"] = adapter(source, build, env, wheel).package
        wheels[version] = wheel
        if version == NEW:
            uv = shutil.which("uv")
            test_env = {**env, "UV_CACHE_DIR": str(build / "uv-cache"),
                        "UV_PYTHON_DOWNLOADS": "never", "UV_LINK_MODE": "copy"}
            expected = installed_version("pytest")
            run([uv, "pip", "install", "--offline", "--python", str(wheel), f"pytest=={expected}"],
                test_env, build, quiet=True)
            tests["pytest_version"] = run([str(wheel), "-I", "-B", "-m", "pytest", "--version"], env, build)
    return sources, tests, wheels, env


def scrub(text, root, *, xml=False):
    for path, label in ((root, "BENCH_TMP"), (REPO, "REPO"), (Path.home(), "HOME")):
        replacement = f"&lt;{label}&gt;" if xml else f"<{label}>"
        text = text.replace(str(path), replacement)
    return text


def suite(candidate, wheel, root):
    work = root / "suite"
    work.mkdir()
    env = {**environment(work), "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
    zstd = shutil.which("zstd")
    if zstd:
        tools = work / "tools"
        tools.mkdir()
        (tools / "zstd").symlink_to(Path(zstd).resolve())
        env["PATH"] = os.pathsep.join((str(tools), env["PATH"]))
    junit = work / "junit.xml"
    args = ["-B", "-m", "pytest", "-p", "no:cacheprovider", "-o", "junit_family=xunit1", "-q",
            "--junitxml", str(junit), "--basetemp", str(work / "cases"), "tests/contract/", "tests/unit/"]
    files = []
    for relative in TESTS:
        path = candidate / relative
        if path.is_dir():
            files.extend(path.rglob("*.py"))
        elif path.is_file():
            files.append(path)
    for name in ("kimi", "dsh"):
        path = candidate / "tests/peers" / name
        if path.is_file():
            files.append(path)
    lines = {path.relative_to(candidate).as_posix(): len(path.read_bytes().splitlines()) for path in sorted(set(files))}
    before = source_fingerprint(candidate, "src")
    started = time.monotonic()
    process = subprocess.run([wheel, *args], cwd=candidate, env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True)
    elapsed = time.monotonic() - started
    after = source_fingerprint(candidate, "src")
    if before != after:
        raise ValueError("candidate source changed during the serial suite")
    result = {"exit_code": process.returncode, "elapsed_s": elapsed, "lines": lines, "source_fingerprint": before,
              "zstd_available": bool(zstd), "stdout": scrub(process.stdout, root)}
    if junit.is_file():
        raw = junit.read_text(encoding="utf-8")
        tests = ElementTree.fromstring(raw).find("testsuite")
        result["summary"] = {key: int(tests.attrib[key]) for key in ("tests", "failures", "errors", "skipped")}
        result["summary"]["case_seconds"] = sum(float(case.attrib["time"]) for case in tests.iter("testcase"))
        result["junit_xml"] = scrub(raw, root, xml=True)
    return result


def overview(phases):
    result = {}
    for version in (OLD, NEW):
        rounds = [row["result"] for row in phases if row["kind"] == "full" and row["version"] == version
                  and row["result"].get("status") == "complete"]
        connections = [conn for row in rounds for conn in row["connections"]]
        startup = {}
        for scope in ("empty", "retained"):
            rows = [conn for conn in connections if conn["name"].startswith(scope + "-")]
            if rows:
                startup[scope] = {name: distribution([c["startup"][name] for c in rows]) for name in
                                  ("spawn_to_tools_list_ns", "initialize_to_tools_list_ns", "tools_list_frame_bytes",
                                   "instructions_bytes")}
                startup[scope]["modules"] = distribution([c["modules"][0] for c in rows])
        result[version] = {"tools": summarize({"connections": connections}), "startup": startup,
                           "round_count": len(rounds)}
    return result


def invoke(plan, root, wheels, env):
    version = plan["version"]
    wheel, source = wheels[version], root / version
    name = f"{plan['kind']}-{version}-{plan.get('round', 1)}"
    output = root / (name + ".json")
    if plan["kind"] == "suite":
        result = suite(source, wheel, root)
        return {**plan, "exit_code": result["exit_code"], "result": result}
    if plan["kind"] == "projection":
        script = BENCH / "projection.py"
        args = ["--tests", str(source / "tests"), "--runs", "10"]
    else:
        script = BENCH / "run.py"
        args = ["--smoke"] if plan.get("smoke") else []
    command = [wheel, "-B", script, "--source", source, "--wheel-python", wheel, "--output", output, *args]
    process = subprocess.run(command, env=env)
    result = json.loads(output.read_text(encoding="utf-8")) if output.is_file() else {"status": "no_result"}
    return {**plan, "exit_code": process.returncode or int(result.get("status") == "no_result"), "result": result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", required=True, help="candidate source directory or Git commit")
    parser.add_argument("--baseline", required=True, help="baseline source directory or Git commit")
    parser.add_argument("--tests-from", type=Path, default=REPO, help="project directory for test inputs absent from candidate")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=2, help="full-size runs per version")
    parser.add_argument("--smoke", action="store_true", help="run one small workload per source, without projection or suite")
    parser.add_argument("--prepare-only", action="store_true", help="verify snapshots and installs without running measurements")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be at least 1")
    args.tests_from = args.tests_from.resolve(strict=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temp = args.output.with_suffix(args.output.suffix + ".tmp")
    schedule = [{"kind": "full", "version": version, "round": index}
                for index in range(1, args.rounds + 1) for version in (OLD, NEW)]
    if args.smoke:
        schedule = [{"kind": "full", "version": version, "round": 1, "smoke": True} for version in (OLD, NEW)]
    else:
        schedule += [{"kind": "projection", "version": NEW, "trials_per_condition": 10},
                     {"kind": "suite", "version": NEW}]
    report = {"schema": "agent-chancery-offline-comparison-v1", "start_utc": utc(),
              "schedule": schedule, "phases": [], "status": "preparing"}

    def save():
        temp.write_text(json.dumps(report, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
        temp.replace(args.output)

    with tempfile.TemporaryDirectory(prefix="chancery-compare.") as directory:
        root = Path(directory).resolve()
        save()
        try:
            sources, tests, wheels, env = prepare(args, root)
            report.update(sources=sources, test_inputs=tests, status="prepared" if args.prepare_only else "running")
            save()
            if not args.prepare_only:
                for plan in schedule:
                    print(f"{plan['kind']} {plan['version']} {plan.get('round', '')}".rstrip(), flush=True)
                    row = invoke(plan, root, wheels, env)
                    report["phases"].append(row)
                    save()
                report["overview"] = overview(report["phases"])
                report["status"] = "failed" if any(row["exit_code"] for row in report["phases"]) else "complete"
        except (Exception, KeyboardInterrupt) as error:
            report.update(status="failed", error={"type": type(error).__name__, "message": scrub(str(error), root)})
            print(report["error"]["message"], file=sys.stderr)
        finally:
            report["end_utc"] = utc()
            save()
    return int(report["status"] == "failed")


if __name__ == "__main__":
    raise SystemExit(main())

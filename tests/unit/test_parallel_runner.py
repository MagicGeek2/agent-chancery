from contextlib import suppress
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from textwrap import dedent
from time import monotonic, sleep
from types import SimpleNamespace
from xml.etree import ElementTree as ET

import pytest

from tools.bench import run_tests_parallel as runner


def test_lpt_assigns_longest_files_to_the_least_loaded_shard():
    weights = {"a.py": 9, "b.py": 7, "c.py": 6, "d.py": 4, "e.py": 2}
    assert runner.lpt(reversed(weights), weights, 3) == [
        ["a.py"], ["b.py", "e.py"], ["c.py", "d.py"],
    ]
    assert runner.lpt([], {}, 3) == []


def test_worker_paths_remain_short_after_resolving_tmp():
    with runner.temporary_root() as first, runner.temporary_root() as second:
        assert isinstance(first, str)
        assert first != second
        path = Path(first) / "w100"
        path.mkdir()
        assert len(bytes(path.resolve())) < 40
    assert not Path(first).exists()
    assert not Path(second).exists()


def junit_job(directory, file, reports):
    xml = directory / f"{Path(file).stem}.xml"
    root = ET.Element("testsuites")
    suite = ET.SubElement(root, "testsuite")
    for node, skipped in reports:
        case = ET.SubElement(suite, "testcase", name="fallback name", time="0.250")
        properties = ET.SubElement(case, "properties")
        ET.SubElement(properties, "property", name=runner.NODE_PROPERTY, value=node)
        if skipped:
            ET.SubElement(case, "skipped", message="optional on this platform")
    ET.ElementTree(root).write(xml, encoding="utf-8")
    return SimpleNamespace(file=file, xml=xml, process=SimpleNamespace(returncode=0))


def test_junit_merges_files_and_preserves_exact_identities():
    with TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory)
        first = "tests/a.py::Test::test_case[参数::value.x]"
        second = "tests/b.py::test_case"
        jobs = [
            junit_job(root, "tests/a.py", [(first, False)]),
            junit_job(root, "tests/b.py", [(second, True)]),
        ]
        destination = root / "merged.xml"
        seen, counts, durations, errors = runner.merge_results(
            jobs, {first, second}, {second}, destination,
        )

        assert seen == {first: 1, second: 1}
        assert counts == {"passed": 1, "skipped": 1}
        assert durations == {"tests/a.py": 0.25, "tests/b.py": 0.25}
        assert errors == []
        assert [suite.get("name") for suite in ET.parse(destination).findall("testsuite")] == [
            "tests/a.py", "tests/b.py",
        ]


def test_junit_rejects_missing_duplicate_extra_and_unexpected_skip():
    with TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory)
        duplicate = "tests/a.py::test_duplicate"
        missing = "tests/a.py::test_missing"
        extra = "tests/a.py::test_extra"
        skipped = "tests/a.py::test_skipped"
        job = junit_job(
            root, "tests/a.py", [(duplicate, False), (duplicate, False), (extra, False), (skipped, True)],
        )
        _, _, _, errors = runner.merge_results(
            [job], {duplicate, missing, skipped}, set(), root / "merged.xml",
        )
        assert errors == [
            f"skipped: {skipped}: optional on this platform",
            f"missing node: {missing}",
            f"unexpected node: {extra}",
            f"duplicate node (2 reports): {duplicate}",
        ]


def cli(*args):
    return [sys.executable, "-B", str(Path(runner.__file__).resolve()),
            "--junitxml", "report.xml", *args]


@pytest.mark.parametrize(("issue", "source", "reason"), [
    ("skipped", "import pytest\npytest.skip('offline module', allow_module_level=True)\n", "offline module"),
    ("failed", "raise RuntimeError('broken collection')\n", "broken collection"),
])
def test_collection_issues_fail_before_sharding_and_remove_stale_junit(tmp_path, issue, source, reason):
    (tmp_path / "test_good.py").write_text("def test_ok(): pass\n", encoding="utf-8")
    (tmp_path / "test_issue.py").write_text(source, encoding="utf-8")
    previous = tmp_path / "report.xml"
    previous.write_text('<testsuite tests="1" failures="0"><testcase name="old"/></testsuite>', encoding="utf-8")
    result = subprocess.run(cli("test_good.py", "test_issue.py"), cwd=tmp_path,
                            capture_output=True, text=True, timeout=15)
    assert result.returncode == 1, result
    assert f"collection {issue}: test_issue.py:" in result.stderr and reason in result.stderr
    assert "[w1]" not in result.stdout
    assert not previous.exists()

    if issue == "skipped":
        allowed = subprocess.run(cli("--allow-skip", "test_issue.py", "test_good.py", "test_issue.py"),
                                 cwd=tmp_path, capture_output=True, text=True, timeout=15)
        assert allowed.returncode == 0, allowed
        assert "1 collected, 1 unique" in allowed.stdout


def test_marker_and_v024_deselections_do_not_report_collection_skips(tmp_path):
    # Use the project's actual v024 filtering hooks in this isolated example.
    repository = Path(runner.__file__).resolve().parents[2]
    (tmp_path / "conftest.py").write_text(dedent("""\
        import os
        import sys
        from pathlib import Path
        from runpy import run_path

        suite = Path(os.environ["CHANCERY_TEST_SUITE"])
        sys.path.insert(0, str(suite))
        hooks = run_path(str(suite / "conftest.py"))
        pytest_addoption = hooks["pytest_addoption"]
        pytest_collection_modifyitems = hooks["pytest_collection_modifyitems"]
    """), encoding="utf-8")
    (tmp_path / "test_filters.py").write_text(dedent("""\
        import pytest

        def test_default():
            pass

        @pytest.mark.v024("integration")
        def test_history():
            pass

        @pytest.mark.v024("a")
        def test_wrong_group():
            raise AssertionError("group deselection did not apply")

        @pytest.mark.full_only
        def test_heavy():
            raise AssertionError("marker deselection did not apply")
    """), encoding="utf-8")
    result = subprocess.run(cli("-m", "not full_only", "--v024=integration", "test_filters.py"),
                            cwd=tmp_path, capture_output=True, text=True, timeout=15,
                            env={**os.environ, "CHANCERY_TEST_SUITE": str(repository / "tests")})
    assert result.returncode == 0, result
    document = ET.parse(tmp_path / "report.xml")
    assert {case.get("name") for case in document.iter("testcase")} == {"test_default", "test_history"}


@pytest.mark.parametrize(("ending", "exit_code", "message"), [
    ("abnormal", 1, "pytest exited 23"),
    ("timeout", 1, "run exceeded"),
    ("interrupt", 130, "Interrupted"),
])
def test_runner_cleans_independent_sessions(tmp_path, ending, exit_code, message):
    try:
        runner.process_table()
    except PermissionError as exc:
        if exc.filename != "ps":
            raise
        pytest.skip("The sandbox denies ps. Cannot verify exit of a detached child here.")
    (tmp_path / "test_worker.py").write_text(dedent(f"""\
        import os
        from pathlib import Path
        import subprocess
        import sys
        import time

        def test_stops():
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"],
                                     env={{}}, start_new_session=True)
            Path("pid.pending").write_text(str(child.pid), encoding="utf-8")
            Path("pid.pending").rename("child.pid")
            if {ending!r} == "abnormal":
                os._exit(23)
            time.sleep(60)
    """), encoding="utf-8")
    args = ["--timeout", "4"] if ending == "timeout" else []
    process = subprocess.Popen(cli(*args, "test_worker.py"), cwd=tmp_path, text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    child = None
    original = None
    try:
        marker = tmp_path / "child.pid"
        deadline = monotonic() + 10
        while not marker.exists() and process.poll() is None and monotonic() < deadline:
            sleep(0.01)
        if marker.exists():
            child = int(marker.read_text(encoding="utf-8"))
            original = runner.process_table().get(child)
            if ending == "interrupt":
                process.send_signal(signal.SIGINT)
        stdout, stderr = process.communicate(timeout=10)
        assert marker.exists(), (stdout, stderr)
        assert process.returncode == exit_code and message in stderr, (stdout, stderr)
        assert child not in runner.process_table(), (child, stdout, stderr)
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
            process.communicate(timeout=5)
        survivor = runner.process_table().get(child)
        if original is not None and survivor is not None and survivor.birth == original.birth:
            with suppress(ProcessLookupError):
                os.kill(child, signal.SIGKILL)


def test_runner_reports_unverified_cleanup_when_process_table_fails(monkeypatch, tmp_path, capsys):
    def unavailable():
        raise OSError("process table inaccessible")

    monkeypatch.setattr(runner, "process_table", unavailable)
    run = runner.Run(SimpleNamespace(timeout=None), tmp_path)
    process = SimpleNamespace(poll=lambda: 23)
    run.active[0] = runner.Job("worker", process, tmp_path / "log", tmp_path / "xml",
                               run.started, tmp_path / "sessions")
    run.stop_active()
    assert not run.active
    assert "could not verify descendant cleanup" in run.cleanup_errors[0]
    assert "process table inaccessible" in capsys.readouterr().err


def test_last_worker_exit_after_deadline_fails_the_run(monkeypatch, tmp_path, capsys):
    clock = SimpleNamespace(now=10.0)
    polls = []
    cleaned = []

    def collect(self):
        return ["test_one.py::test_ok"]

    def start(self, slot, job_id, file, targets):
        def poll():
            polls.append(clock.now)
            if clock.now >= self.deadline:
                process.returncode = 0
            return process.returncode

        process = SimpleNamespace(poll=poll, returncode=None)
        self.active[slot] = SimpleNamespace(process=process, file=file, started=clock.now)
        self.sample_at = float("inf")

    monkeypatch.chdir(tmp_path)
    (tmp_path / "test_one.py").touch()
    (tmp_path / "report.xml").write_text("<testsuite/>", encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["runner", "--timeout", "1", "--junitxml", "report.xml", "test_one.py"])
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock.now)
    monkeypatch.setattr(runner.time, "sleep", lambda _: setattr(clock, "now", 11.1))
    monkeypatch.setattr(runner.Run, "collect", collect)
    monkeypatch.setattr(runner.Run, "start", start)
    monkeypatch.setattr(runner.Run, "stop_job", lambda self, job: cleaned.append(job.process.returncode))
    monkeypatch.setattr(runner, "show_log", lambda job: None)

    assert runner.main() == 1
    assert polls == [10.0, 11.1] and cleaned == [0]
    assert "run exceeded 1s" in capsys.readouterr().err
    assert not (tmp_path / "report.xml").exists()


def test_build_worker_env_strips_host_and_proxy_vars_and_adds_test_paths(tmp_path):
    (tmp_path / "tests" / "contract").mkdir(parents=True)
    source = {
        "PATH": "/usr/bin",
        "ANTIGRAVITY_CONVERSATION_ID": "conv-1",
        "AGY_CLI_SESSION": "sess-1",
        "CLAUDECODE": "1",
        "CODEX_THREAD_ID": "thread-1",
        "HTTP_PROXY": "http://127.0.0.1:9999",
        "http_proxy": "http://127.0.0.1:9999",
        "SSL_CERT_FILE": "/tmp/proxy_cert_1.pem",
    }
    cleaned = runner.build_worker_env(source, tmp_path / "w0", cwd=tmp_path)
    for key in (
        "ANTIGRAVITY_CONVERSATION_ID", "AGY_CLI_SESSION", "CLAUDECODE",
        "CODEX_THREAD_ID", "HTTP_PROXY", "http_proxy", "SSL_CERT_FILE",
    ):
        assert key not in cleaned
    parts = cleaned["PYTHONPATH"].split(os.pathsep)
    assert str((tmp_path / "tests").resolve()) in parts
    assert str((tmp_path / "tests" / "contract").resolve()) in parts

    inherited = runner.build_worker_env(source, tmp_path / "w0", inherit_host_env=True, cwd=tmp_path)
    assert inherited["ANTIGRAVITY_CONVERSATION_ID"] == "conv-1"
    assert inherited["HTTP_PROXY"] == "http://127.0.0.1:9999"


def test_runner_single_file_shard_imports_contract_helpers(tmp_path):
    (tmp_path / "tests" / "contract").mkdir(parents=True)
    (tmp_path / "tests" / "unit").mkdir(parents=True)
    (tmp_path / "tests" / "contract" / "contract_helper.py").write_text("VALUE = 42\n", encoding="utf-8")
    (tmp_path / "tests" / "unit" / "test_cross_import.py").write_text(
        "from contract_helper import VALUE\ndef test_cross(): assert VALUE == 42\n",
        encoding="utf-8",
    )
    run = subprocess.run(
        cli("tests/unit/test_cross_import.py"),
        cwd=tmp_path, capture_output=True, text=True, check=False,
    )
    assert run.returncode == 0, (run.stdout, run.stderr)
    assert "1 passed" in run.stdout


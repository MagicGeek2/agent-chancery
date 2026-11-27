"""The comparison uses the candidate snapshot's declared development dependencies."""

import importlib
from pathlib import Path
import tomllib
from types import SimpleNamespace


def test_benchmark_installs_candidate_dev_group_and_records_actual_pytest(tmp_path, monkeypatch):
    bench_dir = Path(__file__).resolve().parents[2] / "tools/bench"
    monkeypatch.syspath_prepend(str(bench_dir))
    bench = importlib.import_module("compare")

    def pin(selector, target, *_):
        target.mkdir()
        (target / "pyproject.toml").write_text(f'[dependency-groups]\ndev = ["pytest{selector}"]\n', encoding="utf-8")
        return {}

    monkeypatch.setattr(bench, "pin", pin)
    monkeypatch.setattr(bench, "pin_tests", lambda *_: {})
    monkeypatch.setattr(bench, "module_digests", lambda *_: {})
    monkeypatch.setattr(bench, "install_wheel", lambda *_, target: target / "bin/python")
    monkeypatch.setattr(bench, "V023", lambda *args: SimpleNamespace(package={}))
    monkeypatch.setattr(bench.shutil, "which", lambda name: name)

    installs = []

    def run(arguments, *_args, **_kwargs):
        if arguments[-1] == "--version":
            return "pytest 9.2.0"
        assert arguments[:4] == ["uv", "pip", "install", "--offline"]
        assert "--group" in arguments
        project, group = arguments[arguments.index("--group") + 1].rsplit(":", 1)
        project = Path(project)
        installs.append((project, tomllib.loads(project.read_text())["dependency-groups"][group]))

    monkeypatch.setattr(bench, "run", run)
    args = SimpleNamespace(baseline=">=7", candidate=">=9", tests_from=tmp_path)
    _, records, _, _ = bench.prepare(args, tmp_path)
    assert installs == [(tmp_path / "candidate/pyproject.toml", ["pytest>=9"])]
    assert records["pytest_version"] == "pytest 9.2.0"

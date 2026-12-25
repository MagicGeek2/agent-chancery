from hashlib import sha256
import json
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

import pytest

from chancery.agents.installation import registration_preview
from chancery.feedback.issues import CATEGORIES, SEVERITIES
from chancery.guide import (
    CONFIGURATION_GUIDANCE, DELEGATE_SELECTION, REFERENCE_SECTIONS, SELECTION_RULES, SKILL_DESCRIPTION,
    WORKFLOW, render_handshake, render_reference,
)
from chancery.release import apply_use, plan_use
from tests.contract.test_v025_setup import report, setup
from tests.contract.test_v025_inventory import programs
from tests.contract.v025_cases import cli_ok, packaged_skill


REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def lab(lab):
    lab.env["PYTHONPATH"] = str(REPO / "src")
    return lab


def test_guide_and_skill_match_mcp_workflow_and_tool_descriptions(lab):
    mcp = lab.serve()
    source = {row["module"]: row for row in mcp.call("info", section="source")["modules"]}
    assert all(Path(row["path"]).resolve().is_relative_to(REPO / "src/chancery") for row in source.values())
    for name in ("cli", "guide"):
        expected = REPO / f"src/chancery/{name}.py"
        assert Path(source[f"chancery.{name}"]["path"]).resolve() == expected
        assert source[f"chancery.{name}"]["sha256"] == sha256(expected.read_bytes()).hexdigest()
    guide = cli_ok(lab, "guide").stdout
    skill = cli_ok(lab, "guide", "--format", "skill").stdout
    assert skill.encode() == packaged_skill().read_bytes()
    rules, _, workflow = mcp.greeting["instructions"].split("\n\n")
    base_rules, _, base_workflow = render_handshake().split("\n\n")
    assert (rules, workflow) == (base_rules, base_workflow)
    assert rules == SELECTION_RULES and rules.startswith(DELEGATE_SELECTION)
    assert len(mcp.greeting["instructions"]) <= 1200
    assert f"description: {SKILL_DESCRIPTION}" in skill
    assert DELEGATE_SELECTION in guide and DELEGATE_SELECTION in skill
    assert CONFIGURATION_GUIDANCE in guide
    references = packaged_skill().parent / "references"
    for name, sections in REFERENCE_SECTIONS.items():
        recorded = (references / name).read_bytes()
        text = recorded.decode("utf-8")
        assert render_reference(name, text).encode("utf-8") == recorded
        for section, content in sections.items():
            text = text.replace(f"<!-- begin: {section} -->{content}<!-- end: {section} -->",
                                f"<!-- begin: {section} -->out-of-date<!-- end: {section} -->")
        assert "out-of-date" in text
        assert render_reference(name, text).encode("utf-8") == recorded
    details = (references / "operation-details.md").read_text()
    assert "## 实际配置" in details and CONFIGURATION_GUIDANCE in details
    assert "operation-details.md#实际配置" in (references / "orchestration.md").read_text()
    version = mcp.greeting["serverInfo"]["version"]
    assert f"机枢院 {version} 委派指南" in guide
    assert f'version: "{version}"' in skill
    for _, text in WORKFLOW:
        assert text in guide and text in skill
    for item in mcp.request("tools/list")["result"]["tools"]:
        assert f'`{item["name"]}`。{item["description"]}' in guide
    assert mcp.close() == 0


def test_skill_keeps_daily_workflow_and_links_setup_and_handoff():
    skill_path = packaged_skill()
    skill = skill_path.read_text()
    for term in ('info(section="policy", view="summary")', 'tasks(view="summary")', 'refresh=false',
                 '默认权限、能力档位、预算和近期用量', '保留原 `section` 或 `provider`', '主力池有余量',
                 '`respond`', '`steer`', '`followup`', '`chancery-review`'):
        assert term in skill
    setup_page = "references/setup-and-upgrade.md"
    assert f"]({setup_page})" in skill
    setup = (skill_path.parent / setup_page).read_text()
    for retired in ("--state-generation", "state migrate", "state upgrade-agy-subscriptions", "chancery policy posture"):
        assert retired not in setup
    for term in ("chancery setup --scope user", "chancery state upgrade --state-dir", "chancery state backup",
                 "chancery state verify", "chancery state restore", "chancery policy budget",
                 'info(section="policy", provider="agy")'):
        assert term in setup and term not in skill
    assert "## 安装与配置" in setup and "`chancery-review`" in setup
    review = (skill_path.parents[1] / "chancery-review/SKILL.md").read_text()
    assert all(f"`{value}`" in review for value in (*CATEGORIES, *SEVERITIES))
    assert "UTC 自然日" in review and "`chancery issue add --stdin --json`" in review
    assert "`request_key`" in review and "chancery issue merge" in review
    orchestration = (skill_path.parent / "references/orchestration.md").read_text()
    for term in ("标准派发要素", "上下游交接格式", "未决", "恢复在途任务",
                 'tasks(scope="mine", state_filter="active")', "原引用"):
        assert term in orchestration


def test_review_skill_keeps_model_observations_out_of_issue_inbox():
    skill = (packaged_skill().parents[1] / "chancery-review/SKILL.md").read_text()
    inspection = next(line for line in skill.splitlines() if "--section routes" in line)
    assert all(term in inspection for term in ("model + effort", "P50/P95", "续轮", "取消", "终态",
                                                "policy.toml", "model-profiles.md"))
    observation = next(line for line in skill.splitlines() if "model-observations.md" in line)
    assert all(term in observation for term in ("单独列一节", "请用户逐条确认", "确认后", "脱敏格式追加",
                                                 "~/.config/agent-chancery/model-observations.md",
                                                 "日期", "场景", "model + effort", "预期与实际偏差", "匿名证据引用",
                                                 "由用户决定", "不写入 `issue inbox`"))
    submission = next(line for line in skill.splitlines() if "`report_issue`" in line)
    assert all(term in submission for term in ("用户确认的机枢院共性问题", "issue inbox", "chancery issue add"))


@pytest.fixture
def install(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    for key in ("CODEX_HOME", "CLAUDE_CONFIG_DIR", "KIMI_CODE_HOME", "DSH_HOME"):
        monkeypatch.delenv(key, raising=False)
    install = tmp_path / "managed install"
    launcher = install / "bin/chancery"
    controller = install / "libexec/release.py"
    for destination, source in ((launcher, "bin/chancery"), (controller, "src/chancery/release.py")):
        destination.parent.mkdir(parents=True)
        shutil.copy2(REPO / source, destination)
    for version in ("v0.2.5", "v0.2.6"):
        directory = install / "releases" / version / "bin"
        directory.mkdir(parents=True)
        (directory / "python").symlink_to(sys.executable)
        executable = directory / "chancery"
        executable.write_text(f"""#!/bin/sh
printf '%s\n' {version}
if [ "${{1-}}" = hold ]; then
    IFS= read -r line
    printf '%s\n' {version}
fi
""")
        executable.chmod(0o755)
    return install


def run(install, *args, check=True):
    return subprocess.run([install / "bin/chancery", *args], check=check, capture_output=True, text=True, timeout=10)


def test_release_lists_all_recorded_roots_and_changes_only_the_pointer(install):
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    registrations = [
        {"client": client, "scope": "user", "location": f"fixture/{client}", "state_dir": f"state/{index}"}
        for index, client in enumerate(("claude", "codex", "kimi", "dsh"))
    ]
    inventory = install / "registrations.json"
    inventory.write_text(json.dumps(registrations))
    before = inventory.read_bytes()
    paths = sorted(map(str, install.rglob("*")))

    preview = json.loads(run(install, "release", "use", "v0.2.6", "--dry-run").stdout)
    assert preview == {
        "from": "releases/v0.2.5", "to": "releases/v0.2.6", "dry_run": True,
        "inventory_status": "recorded", "affected_registrations": registrations,
    }
    assert current.readlink() == Path("releases/v0.2.5")

    with subprocess.Popen([install / "bin/chancery", "hold"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as running:
        assert running.stdout.readline().strip() == "v0.2.5"
        switched = json.loads(run(install, "release", "use", "v0.2.6").stdout)
        assert switched["affected_registrations"] == registrations
        assert run(install, "probe").stdout.strip() == "v0.2.6"
        output, _ = running.communicate("finish\n", timeout=5)
        assert output.strip() == "v0.2.5"
    assert running.returncode == 0

    run(install, "release", "use", "v0.2.5")
    assert run(install, "probe").stdout.strip() == "v0.2.5"
    assert inventory.read_bytes() == before
    assert sorted(map(str, install.rglob("*"))) == paths


@pytest.mark.parametrize("version", ("../outside", "absent"))
def test_release_rejects_bad_targets_without_writing(install, version):
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    result = run(install, "release", "use", version, check=False)
    assert result.returncode and result.stderr
    assert current.readlink() == Path("releases/v0.2.5")
    assert not list(install.glob(".current-*"))


def test_release_preserves_a_malformed_inventory_and_refuses_switch(install):
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    inventory = install / "registrations.json"
    inventory.write_text('[{"unexpected": "fixture-secret"}]')
    result = run(install, "release", "use", "v0.2.6", check=False)
    assert result.returncode and "fixture-secret" not in result.stderr
    assert current.readlink() == Path("releases/v0.2.5")
    assert inventory.read_text() == '[{"unexpected": "fixture-secret"}]'


@pytest.mark.parametrize("change", ("pointer", "registration", "target"))
def test_release_pointer_rejects_a_stale_plan(install, change):
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    plan = plan_use(install, "v0.2.6")
    before = current.readlink()
    if change == "pointer":
        before = Path("releases/v0.2.6")
        current.unlink()
        current.symlink_to(before)
    elif change == "registration":
        (install / "registrations.json").write_text("[]")
    else:
        with (install / "releases/v0.2.6/bin/chancery").open("a") as stream:
            stream.write("# changed after preview\n")
    with pytest.raises(ValueError, match="release plan changed"):
        apply_use(plan)
    assert current.readlink() == before


def test_release_pointer_api_confirms_snapshot_and_current(install):
    plan = plan_use(install, "v0.2.6")
    assert plan["from"] is None
    assert json.loads(json.dumps(plan)) == plan
    receipt = apply_use(plan)
    assert receipt["snapshot_sha256"] == plan["snapshot_sha256"]
    assert receipt["current"] == "releases/v0.2.6" and receipt["changed"]
    assert not apply_use(plan_use(install, "v0.2.6"))["changed"]


@pytest.mark.parametrize("client", ("codex", "claude", "kimi", "dsh"))
def test_registration_preview_keeps_manual_environment_and_uses_explicit_root(client):
    args = ["serve", "--state-dir", "/private/state", "--caller-family", client]
    existing = {"command": "/old/bin/chancery", "args": args, "env": {"TOKEN": "fixture-secret", "PATH": "/keep"}}
    desired = {"command": "/install/bin/chancery", "args": args, "env": {"PATH": "/new"}}
    assert registration_preview(existing, desired) == {
        "status": "planned",
        "fields": [{"field": "command", "before": "/old/bin/chancery", "after": "/install/bin/chancery"}],
    }
    assert registration_preview(existing, {**desired, "command": existing["command"]}) == {
        "status": "unchanged", "fields": [],
    }
    existing["args"] = ["serve", "--token", "fixture-secret"]
    rejected = registration_preview(existing, desired)
    assert rejected["status"] == "needs_review" and "fixture-secret" not in json.dumps(rejected)


def test_dry_run_displays_project_registration_written_by_setup(lab, programs):
    preview = setup(lab, programs, "--dry-run", "--cc-switch", "no")
    assert preview.returncode == 0, preview.stderr
    planned = report(preview)["mcp_registration"]
    assert planned["status"] == "planned" and planned["file"] == ".mcp.json"
    assert not lab.root.exists() and not (lab.workspace / ".mcp.json").exists()
    applied = setup(lab, programs, "--cc-switch", "no")
    assert applied.returncode == 0, applied.stderr
    proof = report(applied)["checks"]["local_self_check"]
    assert proof["status"] == "passed"
    assert proof["entrypoint_sha256"] == sha256((REPO / "src/chancery/cli.py").read_bytes()).hexdigest()
    entry = json.loads((lab.workspace / ".mcp.json").read_bytes())["mcpServers"]["agent_chancery"]
    compared = {**entry, "env.PATH": entry["env"]["PATH"]}
    assert all(compared[item["field"]] == item["after"] for item in planned["fields"])


def test_managed_watch_receipt_uses_the_installed_stable_entry(lab, tmp_path):
    from tests.fixtures.state_programs import use_command
    from fixtures.hosts.interaction_wire import prefix, terminal_steps

    install = tmp_path / "stable watch"
    staged = install / "releases/fixture/bin"
    staged.mkdir(parents=True)
    (staged / "chancery").symlink_to(lab.command)
    (install / "current").symlink_to("releases/fixture")
    stable = install / "bin/chancery"
    stable.parent.mkdir()
    shutil.copy2(REPO / "bin/chancery", stable)
    start, session = prefix(lab, "dsh")
    lab.peers.plan("dsh", [*start, {"gate": "finish"}, *terminal_steps(session, "done")])
    with use_command(lab, stable):
        mcp = lab.serve(client_name="kimi-code")
    receipt = mcp.call("dispatch", provider="dsh", workspace=str(lab.workspace), instruction="Watch fixture",
                       request_key="stable-watch")
    lab.peers.wait_gate("dsh", "finish")
    watch = receipt["notification"]
    try:
        assert watch["mode"] == "event_wake"
        assert shlex.split(watch["host_action"]["arguments"]["command"]) == [
            str(stable), "hook", "watch", "--state-dir", str(lab.root), "--ticket", watch["ticket"],
        ]
    finally:
        lab.peers.release("dsh", "finish")


def test_bundled_high_level_and_detailed_guidance_agree_with_policy_and_permission_reads():
    operations = (packaged_skill().parent / "references/operation-details.md").read_text()
    usage = (REPO / "docs/usage.md").read_text()
    for instructions in (usage, operations):
        assert 'info(section="policy")' in instructions
        assert "内联权限" not in instructions
    assert 'permissions={"mode":' in usage
    assert "最近一次确认" in usage
    for term in ('request_id', 'section="actions"', 'permission-transport.md', '## Codex 回调答复'):
        assert term in operations
    assert "Kimi 或 DSH 使用非空权限组合时报" not in usage
    assert "权限始终" not in operations


def test_pointer_impact_reads_actual_user_and_explicit_pinned_project_registrations(install, tmp_path):
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    home = Path.home()
    user = home / ".claude.json"
    project = tmp_path / "legacy project"
    project.mkdir()
    local = project / ".mcp.json"
    live_root = tmp_path / "live-root"
    fixed_root = tmp_path / "fixed-root"
    for path, command, root in (
        (user, install / "bin/chancery", live_root),
        (local, install / "releases/v0.2.5/bin/chancery", fixed_root),
    ):
        path.write_text(json.dumps({"mcpServers": {"agent_chancery": {
            "command": str(command), "args": ["serve", "--state-dir", str(root)],
            "env": {"TOKEN": "fixture-never-report"},
        }}}))
    dry = run(install, "release", "use", "v0.2.6", "--project", project, "--dry-run")
    assert "fixture-never-report" not in dry.stdout + dry.stderr
    preview = json.loads(dry.stdout)
    assert preview["inventory_status"] == "missing"
    assert [item["location"] for item in preview["affected_registrations"]] == [str(user)]
    assert {item["location"]: item["launch"] for item in preview["registrations"]} == {
        str(user): "stable", str(local): "fixed",
    }
    before = (user.read_bytes(), local.read_bytes())
    executed = json.loads(run(install, "release", "use", "v0.2.6", "--project", project).stdout)
    assert executed["current"] == "releases/v0.2.6" and executed["snapshot_sha256"]
    assert current.readlink() == Path("releases/v0.2.6")
    assert before == (user.read_bytes(), local.read_bytes())


def test_project_setup_previews_four_permission_dimensions_for_the_actual_root_and_route(lab, programs):
    from fixtures.modeb_policy import publish_fixture_policy

    publish_fixture_policy(lab.root, b'''schema = 1
[permissions.codex]
allowed = ["native/native", "workspace-write/never", "read-only/on-request"]
default = "workspace-write/never"

[routes.selected.permissions.codex]
allowed = ["native/native", "read-only/on-request"]
default = "read-only/on-request"

[routes.other.permissions.codex]
allowed = ["native/native", "workspace-write/never"]
default = "workspace-write/never"
''')
    config = lab.workspace / ".codex/config.toml"
    config.parent.mkdir()
    argv = ["serve", "--state-dir", str(lab.root), "--caller-family", "codex", "--route-id", "selected"]
    config.write_text(f"[mcp_servers.agent_chancery]\ncommand = {json.dumps(str(lab.command))}\n"
                      f"args = {json.dumps(argv)}\n")
    before = {p: p.read_bytes() for p in (lab.root / "policy.toml", config)}
    before_tree = sorted(p.relative_to(lab.root) for p in lab.root.rglob("*"))
    planned = setup(lab, programs, "--dry-run", "--cc-switch", "no", client="codex")
    assert planned.returncode == 0, planned.stderr
    preview = report(planned)
    assert preview["files_changed"] == []
    assert before == {p: p.read_bytes() for p in before}
    assert before_tree == sorted(p.relative_to(lab.root) for p in lab.root.rglob("*"))

    permission = preview["permission_preflight"]
    assert permission["status"] == "observed" and permission["state_root"] == str(lab.root)
    assert permission["route_id"] == "selected"
    codex = permission["permissions"]["codex"]
    assert codex["effective"] == {"allowed": ["native/native", "read-only/on-request"],
                                  "default": "read-only/on-request", "source": "route_default"}
    dimensions = {"file_writes", "network", "approval_callbacks", "per_request_elevation"}
    assert all(set(sample) == dimensions for provider in permission["permissions"].values()
               for sample in provider["options"].values())
    assert codex["options"]["read-only/on-request"]["per_request_elevation"]["source"]
    assert all(field == {"description": "unknown", "source": None}
               for field in permission["permissions"]["dsh"]["options"]["reject"].values())
    cli = json.loads(cli_ok(lab, "policy", "show", "--state-dir", lab.root, "--route-id", "selected").stdout)
    service = lab.serve("--route-id", "selected", client_name="codex-mcp-client")
    mcp = service.call("info", section="policy")
    assert permission["state_root_id"] == mcp["state_root_id"]
    assert permission["revision"] == cli["revision"] == mcp["revision"]
    assert permission["permissions"] == cli["permissions"] == mcp["permissions"]
    assert service.close() == 0


def test_project_permission_preview_reports_an_unreadable_policy_without_inventing_a_default(lab, programs):
    from chancery.state.generation import open_state

    open_state(lab.root).close()
    policy = lab.root / "policy.toml"
    policy.write_bytes(b"not a valid TOML document")
    done = setup(lab, programs, "--dry-run", "--cc-switch", "no", client="codex")
    assert done.returncode == 0, done.stderr
    preview = report(done)
    assert preview["files_changed"] == [] and policy.read_bytes() == b"not a valid TOML document"
    permission = preview["permission_preflight"]
    assert permission["status"] == "unknown" and permission["reason"] == "policy_revision_mismatch"
    codex = permission["permissions"]["codex"]
    assert codex["default"] is None and codex["effective"] == {"reason": "policy_revision_mismatch"}
    assert set(codex["options"]["native/native"]) == {
        "file_writes", "network", "approval_callbacks", "per_request_elevation",
    }


@pytest.fixture
def unreadable_dsh_impact(install):
    from venv import EnvBuilder

    old = install / "releases/v0.2.5"
    (old / "bin/python").unlink()
    EnvBuilder(with_pip=False, symlinks=True).create(old)
    subprocess.run([old / "bin/python", "-I", "-c",
                    "import importlib.util; assert importlib.util.find_spec('ruamel') is None"],
                   check=True, capture_output=True, timeout=10)
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    profile = Path.home() / ".dsh/profiles/web/cordis.patch.yml"
    profile.parent.mkdir(parents=True)
    profile.write_text(json.dumps([{"insert": [{
        "id": "agent-chancery", "name": "@deepseek-ai/dsh-mcp-client",
        "config": {"serverName": "agent_chancery", "transport": "stdio",
                   "command": str(install / "bin/chancery"),
                   "args": ["serve", "--state-dir", str(install / "fixture-state")],
                   "env": {"TOKEN": "fixture-never-report"}},
    }]}]))
    return current, profile


def test_release_unknown_dsh_impact_blocks_switch_and_names_fixed_entry(install, unreadable_dsh_impact):
    current, profile = unreadable_dsh_impact
    dry = run(install, "release", "use", "v0.2.6", "--dry-run")
    actual = run(install, "release", "use", "v0.2.6", check=False)
    assert (actual.returncode, current.readlink()) == (1, Path("releases/v0.2.5")), actual
    preview = json.loads(dry.stdout)
    assert preview["impact_status"] == "unverified" and preview["affected_registrations"] is None
    [unknown] = preview["unverified_registrations"]
    assert unknown["client"] == "dsh" and unknown["location"] == str(profile)
    assert unknown["reason"] == "dsh_yaml_unavailable"
    assert "ruamel.yaml" in actual.stderr and "bin/chancery" in actual.stderr
    assert "fixture-never-report" not in dry.stdout + actual.stderr

    fixed = Path(sys.executable).with_name("chancery")
    commands = [fixed, "release", "use", "v0.2.6", "--install-dir", install]
    checked = subprocess.run([*commands, "--dry-run"], check=True, capture_output=True, text=True, timeout=10)
    [found] = json.loads(checked.stdout)["affected_registrations"]
    assert found["location"] == str(profile)
    switched = subprocess.run(commands, check=True, capture_output=True, text=True, timeout=10)
    assert json.loads(switched.stdout)["current"] == "releases/v0.2.6"
    assert current.readlink() == Path("releases/v0.2.6")


def test_release_unverified_approval_names_and_binds_the_reviewed_scope(install, unreadable_dsh_impact):
    current, profile = unreadable_dsh_impact
    args = ("release", "use", "v0.2.6")
    first = json.loads(run(install, *args, "--dry-run").stdout)
    other = Path.home() / ".kimi-code/mcp.json"
    other.parent.mkdir()
    other.write_text("{ malformed fixture")
    stale = run(install, *args, "--approve-unverified", first["snapshot_sha256"], check=False)
    assert stale.returncode == 1 and current.readlink() == Path("releases/v0.2.5")
    assert "snapshot_sha256" in stale.stderr

    second = json.loads(run(install, *args, "--dry-run").stdout)
    assert second["snapshot_sha256"] != first["snapshot_sha256"]
    assert {item["location"] for item in second["unverified_registrations"]} == {str(other), str(profile)}
    final = json.loads(run(install, *args, "--approve-unverified", second["snapshot_sha256"]).stdout)
    assert final["unverified_approval"] == {
        "snapshot_sha256": second["snapshot_sha256"], "scope": second["unverified_registrations"],
    }
    assert final["affected_registrations"] is None
    assert current.readlink() == Path("releases/v0.2.6")


def test_stable_release_controller_switches_agy_registration_at_current_only(install, tmp_path):
    home = tmp_path / "home"
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    config = home / ".gemini/config/mcp_config.json"
    config.parent.mkdir(parents=True)
    skill = config.parent / "skills/agent-chancery"
    review_skill = skill.with_name("chancery-review")
    skill.parent.mkdir()
    root = tmp_path / "agy-state"
    entry = {"command": str(install / "bin/chancery"),
             "args": ["serve", "--state-dir", str(root), "--caller-family", "agy"]}
    config.write_text(json.dumps({"mcpServers": {"agent_chancery": entry}}))
    skill.symlink_to(install / "current/share/skills/agent-chancery")
    review_skill.symlink_to(install / "current/share/skills/chancery-review")
    for version in ("v0.2.5", "v0.2.6"):
        bundled = install / "releases" / version / "share/skills/agent-chancery"
        bundled.mkdir(parents=True)
        (bundled / "SKILL.md").write_text(version)
        review_bundle = bundled.with_name("chancery-review")
        review_bundle.mkdir()
        (review_bundle / "SKILL.md").write_text(f"review {version}")
    inventory = install / "registrations.json"
    inventory.write_text(json.dumps([{"client": "agy", "scope": "user", "location": str(config),
                                     "state_dir": str(root)}]))
    before = config.read_bytes(), inventory.read_bytes(), skill.readlink(), review_skill.readlink()
    preview = json.loads(run(install, "release", "use", "v0.2.6", "--dry-run").stdout)
    [registrations] = preview["registrations"]
    assert registrations["client"] == "agy" and registrations["launch"] == "stable"
    [affected] = preview["affected_registrations"]
    assert affected["location"] == str(config) and affected["state_dir"] == str(root)
    assert (skill / "SKILL.md").read_text() == "v0.2.5"
    assert (review_skill / "SKILL.md").read_text() == "review v0.2.5"
    applied = json.loads(run(install, "release", "use", "v0.2.6").stdout)
    assert applied["current"] == "releases/v0.2.6"
    assert (skill / "SKILL.md").read_text() == "v0.2.6"
    assert (review_skill / "SKILL.md").read_text() == "review v0.2.6"
    rolled_back = json.loads(run(install, "release", "use", "v0.2.5").stdout)
    assert rolled_back["current"] == "releases/v0.2.5"
    assert (skill / "SKILL.md").read_text() == "v0.2.5"
    assert (review_skill / "SKILL.md").read_text() == "review v0.2.5"
    assert before == (config.read_bytes(), inventory.read_bytes(), skill.readlink(), review_skill.readlink())
    assert not root.exists()


def test_release_use_treats_empty_agy_mcp_config_as_unregistered(install, tmp_path):
    current = install / "current"
    current.symlink_to("releases/v0.2.5")
    config = Path.home() / ".gemini/config/mcp_config.json"
    config.parent.mkdir(parents=True)
    config.write_bytes(b"")
    preview = json.loads(run(install, "release", "use", "v0.2.6", "--dry-run").stdout)
    assert "impact_status" not in preview
    assert "unverified_registrations" not in preview
    assert preview.get("registrations", []) == []
    assert preview["affected_registrations"] == []
    applied = json.loads(run(install, "release", "use", "v0.2.6").stdout)
    assert applied["current"] == "releases/v0.2.6"
    assert config.read_bytes() == b""

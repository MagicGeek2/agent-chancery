"""Configure a project, then prove its local MCP command and state identity."""

from contextlib import closing, nullcontext
from dataclasses import replace as replace_route
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import shlex
import shutil
import subprocess
import sys
from time import monotonic

from chancery import __file__ as package_file
from chancery.agents.cc_switch import CONSENT_TEXT_V2
from chancery.agents.installation import (PROJECT_HOOK_FILES, SKILL_DIRS, hook_definition, install_hooks, install_skill,
                                          managed_project_skill, plan_hooks, registration_preview, user_hook_files,
                                          external_skill, write_skill_link)
from chancery.agents.probe import gather, refresh_inventory
from chancery.agents.project import (PERMISSION_CHOICES, PROJECT_FILES, ProjectError, ProjectPending, _read_file,
                                     atomic_write, install_entry, project_environment, project_file,
                                     serve_binding, serve_settings)
from chancery.agents.routes import DISPLAY_NAMES, path_failure, resolve_routes
from chancery.agents.setup_programs import SYSTEM_PATH, setup_program
from chancery.api.identity import CALLER_FAMILIES, CLIENT_FAMILIES
from chancery.common import ToolError, dumps, fingerprint
from chancery.native.env import clean_child_env
from chancery.release import _registration_inventory, install_lock, stable_entry
from chancery.state import StateError
from chancery.state.classify import MODEB_FORMAT, classify_root
from chancery.state.generation import open_state
from chancery.state.modeb_schema import read_meta
from chancery.state.readonly import read_snapshot


PACKAGE = Path(package_file).resolve().parent
CC_SWITCH_NEXT = (
    "请先把这个问题交给用户。用户尚未就是否读取 CC Switch 明确作答时，停下等待。如果其他限制看似隐含了答案，"
    "请在提问时说明推断并请用户确认。只有得到明确答复后才带 --cc-switch yes 或 --cc-switch no 继续。"
)
USER_HOOK_SCAN_SKIPPED = "用户级未检查，可能与项目 hook 重复触发。"


def _interpreter(program, terminal_path):
    try:
        with open(program, "rb") as stream:
            first = stream.read(256).split(b"\n", 1)[0]
        if not first.startswith(b"#!"):
            return None
        argv = shlex.split(first[2:].decode())
    except (OSError, ValueError):
        return None
    if not argv:
        return None
    shell = argv[0]
    if Path(shell).name == "env":
        args = argv[1:]
        if args[:1] == ["-S"]:
            args = args[1:]
        if not args:
            return None
        located = shutil.which(args[0], path=terminal_path)
        return setup_program("node", located) if args[0] == "node" else located
    return shell if os.path.isabs(shell) else None


def _prepare_routes(project, root):
    terminal = os.environ.copy()
    found = resolve_routes({}, source="cli_env", env=terminal, cwd=project, include_agy=True)
    interpreters = {}
    paths = []
    for family, route in found.items():
        program = setup_program(family, route.path)
        if program != route.path:
            found[family] = route = replace_route(route, path=program)
        if route.path is not None:
            interpreter = _interpreter(route.path, terminal.get("PATH"))
            interpreters[family] = interpreter
            if interpreter:
                paths.append(str(Path(interpreter).absolute().parent))
        else:
            # A discovered absence must also be pinned. The placeholder is
            # inside the validated private root and is never created.
            found[family] = replace_route(route, path=str(root / ".missing-programs" / family))
    zstd = shutil.which("zstd", path=terminal.get("PATH"))
    if zstd:
        paths.append(str(Path(zstd).absolute().parent))
    paths.extend(SYSTEM_PATH)
    return found, interpreters, zstd, os.pathsep.join(dict.fromkeys(paths))


def _user_steps(client, cc_switch, hooks):
    if client == "claude":
        steps = [
            {"where": "Claude Code 交互窗口", "when": "首次打开这个项目",
             "why": "由你确认可以运行项目配置中的命令。", "next": "信任目录后重开项目。"},
            {"where": "Claude Code · New MCP server", "when": "重新加载项目后",
             "why": "由你审阅本次 MCP 启动命令。", "next": "批准后 Agent 调用 info() 核对来源和状态根。"},
            {"where": "Claude Code · Tool use", "when": "策略要求审批时",
             "why": "由你确认具体工具和参数。", "next": "批准后 Agent 继续首轮委派。"},
        ]
    else:
        steps = [
            {"where": "Codex CLI · Trust and continue", "when": "首次打开这个项目",
             "why": "项目受信后会加载项目配置，选择由宿主持久保存。", "next": "受信后重新连接并调用 info()。"},
            {"where": "Codex App · 信任此文件夹吗？", "when": "用 codex app <项目目录> 或在 App 中打开未受信目录时",
             "why": "项目要在 App 中使用，必须点“信任文件夹”。点“取消”时 App 不登记项目，侧栏也不会显示它。",
             "next": "信任后从该项目新会话调用 info() 核对连接。"},
        ]
        if hooks:
            steps.append({"where": "Codex CLI /hooks，或 App 的 Review hooks / Settings > Hooks", "when": "项目受信后",
                          "why": "审阅即将运行的 hook 命令。App 在受信后怎样提示审阅还没核实。",
                          "next": "审阅完成前用 wait 和 result 手动读回。"})
    if cc_switch == "ask":
        steps.insert(0, {"where": "当前配置对话", "when": "决定是否读卡片时", "why": CONSENT_TEXT_V2,
                         "next": CC_SWITCH_NEXT})
    return steps


def _launch_command():
    script = Path(sys.executable).absolute().with_name("chancery")
    if path_failure(str(script)) is None:
        return str(script)
    raise ProjectError("Install the checkout before setup so its chancery command remains available to the host")


def _arguments(client, root, routes, permissions, old, hooks):
    argv = ["serve", "--state-dir", str(root), "--caller-family", client]
    if "route_id" in old:
        argv.extend(["--route-id", old["route_id"]])
    for family, route in routes.items():
        argv.extend([f"--{family}-binary", route.path])
    argv.extend(["--codex-home", routes["codex"].home, "--dsh-home", routes["dsh"].home])
    if "grok" in routes:
        argv.extend(["--grok-home", routes["grok"].home])
    for key in ("kimi_permission_mode", "dsh_permission_policy"):
        if key in old:
            argv.extend(["--" + key.replace("_", "-"), old[key]])
    if hooks:
        if client == "claude":
            argv.append("--claude-hook-wake")
        else:
            argv.extend(["--codex-desktop-notify", "--codex-queue-binary", routes["codex"].path])
    for value in dict.fromkeys(permissions):
        argv.extend(["--codex-allow-permission", value])
    return argv


def _request(request_id, method, params):
    return {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}


def _tool_call(request_id, **arguments):
    return _request(request_id, "tools/call", {"name": "info", "arguments": arguments})


def _receive_replies(stdout, timeout, expected):
    deadline = monotonic() + timeout
    pending, replies = b"", {}
    while not expected <= replies.keys():
        remaining = deadline - monotonic()
        if remaining <= 0 or not select.select([stdout], [], [], remaining)[0]:
            raise ProjectError("The local MCP start or self-check timed out")
        data = os.read(stdout.fileno(), 8192)
        if not data:
            raise ProjectError("The configured MCP command exited before completing self-check")
        pending += data
        if len(pending) > 4 * 1024 * 1024:
            raise ProjectError("The local MCP reply exceeded the self-check limit")
        while b"\n" in pending:
            line, pending = pending.split(b"\n", 1)
            response = json.loads(line)
            if response.get("id") in expected:
                replies[response["id"]] = response
    return replies


def _tool_result(replies, key):
    result = replies[key].get("result", {})
    if result.get("isError") is not False:
        raise ProjectError("The local MCP service rejected a self-check request")
    return json.loads(result["content"][0]["text"])


def self_check(entry, project, client, root_id, *, expected_release=None, read_policy=False):
    client_names = {family: name for name, family in CLIENT_FAMILIES.items()}
    frames = [
        _request(1, "initialize", {"protocolVersion": "2024-11-05",
                                  "clientInfo": {"name": client_names[client]}}),
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        _tool_call(2),
        _tool_call(3, section="agents"),
        _tool_call(4, section="source"),
    ]
    if read_policy:
        frames.append(_tool_call(5, section="policy"))
    response_ids = {frame["id"] for frame in frames if "id" in frame}
    argv = [entry["command"], *entry["args"]]
    try:
        with subprocess.Popen(argv, cwd=project, env=project_environment(entry, complete=True), stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as process:
            try:
                process.stdin.write("\n".join(map(dumps, frames)).encode() + b"\n")
                process.stdin.flush()
                replies = _receive_replies(process.stdout, timeout=15, expected=response_ids)
            finally:
                process.stdin.close()
                try:
                    process.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    try:
                        process.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        process.kill()
            if process.returncode != 0:
                raise ProjectError("The configured MCP command did not close cleanly after self-check")
        if replies[1].get("result", {}).get("serverInfo", {}).get("name") != "agent-chancery":
            raise ProjectError("The configured MCP command did not identify as Chancery")
        info, agents, source = (_tool_result(replies, key) for key in (2, 3, 4))
        if root_id is None:
            root_id = info.get("state_root_id")
            if not isinstance(root_id, str) or not root_id:
                raise ProjectError("The local service did not identify its state root")
        if info.get("state_root_id") != root_id or agents.get("state_root_id") != root_id:
            raise ProjectError("The local service loaded a different state root")
        module = next(row for row in source["modules"] if row["module"] == "chancery.cli")
        loaded = Path(module["path"]).resolve()
        if expected_release is None:
            identified = loaded == PACKAGE / "cli.py"
        else:
            identified = all(Path(row["path"]).resolve().is_relative_to(expected_release) for row in source["modules"])
        if not identified or module["sha256"] != sha256(loaded.read_bytes()).hexdigest():
            raise ProjectError("The local service loaded a different Chancery installation")
        proof = {"source_sha256": source["source_set_sha256"], "entrypoint_sha256": module["sha256"]}
        if read_policy:
            proof["policy_readback"] = {"status": "unknown"}
            if replies[5].get("result", {}).get("isError") is False:
                policy = _tool_result(replies, 5)
                if policy.get("state_root_id") == root_id and isinstance(policy.get("permissions"), dict):
                    proof["policy_readback"] = {
                        "status": "observed", "revision": policy.get("revision"), "permissions": policy["permissions"],
                    }
        return info, agents, proof
    except (OSError, ValueError, KeyError, TypeError, AttributeError, StopIteration) as exc:
        raise ProjectError("The configured local MCP command could not complete self-check") from exc


def _steps():
    return {
        "local_self_check": {"status": "pending"},
        "host_loaded": {"status": "pending", "next": "从重新打开的宿主调用 info() 和 info(section='source')，比对根标识和来源。"},
        "available_candidates": {"status": "pending", "next": "在宿主重新查询 info()，零候选时查 info(section='agents') 的原因。"},
        "first_delegation": {"status": "pending", "next": "在已连接的宿主选一个候选，真派一个小任务，经 wait 和 result 读完整原轮。"},
    }


def _probe_report(routes, probes, interpreters):
    return {family: {"path": route.path if probe.probe != "missing" else None,
                     "interpreter": interpreters.get(family), "version": probe.version, "probe": probe.probe,
                     **({"auth_probe_timed_out": True} if probe.auth_timed_out else {})}
            for family, route in routes.items() if (probe := probes.get(family)) is not None}


def _hook_report(client, changes, pending, counts, definition, *, status, skip_user_hook_scan):
    result = {"status": status, "changes": []}
    for change in changes:
        details = {"file": change.file, "remove": change.removed, "install": change.added}
        if change.replaced:
            details["replace"] = change.replaced
        result["changes"].append(details)
    if pending or definition is None or skip_user_hook_scan:
        result["status"] = "pending"
        result["pending"] = pending
        reasons = []
        if skip_user_hook_scan:
            result["user_scan"] = "skipped"
            reasons.append(USER_HOOK_SCAN_SKIPPED)
        reasons.extend(f'{item["file"]} {item["location"]}：{item["reason"]}' for item in pending)
        if definition is None:
            reasons.append("当前环境没有可安装的 hook 定义。")
        if not skip_user_hook_scan:
            result["possible_triggers"] = {f"{event}/{mode}": count for (event, mode), count in sorted(counts.items())}
            if client == "claude" and counts["PostToolUse", "watch"]:
                reasons.append(f"盘点时识别到 {counts['PostToolUse', 'watch']} 条 watcher 可能在一次派发时触发。")
            elif counts:
                summary = "，".join(f"{event} {count} 条" for (event, _), count in sorted(counts.items()))
                reasons.append(f"盘点时各事件可能触发的同服务 hook 数量为 {summary}。")
        if pending or not skip_user_hook_scan:
            reasons.append("请核对列出的 hook 后重跑 setup。")
        result["message"] = f"{DISPLAY_NAMES[client]} hook 待处理。" + " ".join(reasons)
    return result


def _set_message(args, report, message):
    if args.cc_switch == "ask":
        message = CC_SWITCH_NEXT + " " + message
    hooks = report.get("hook_installation", {})
    if hooks.get("status") == "pending":
        message += " " + hooks["message"]
    report["message"] = message


def _setup_environment(existing, path, key, managed_paths):
    env = project_environment(existing)
    old_path = existing.get("env", {}).get("PATH")
    manage_path = old_path is not None and managed_paths.get(key) == old_path
    if old_path is None or manage_path:
        env["PATH"] = path
    return env, manage_path


def _project_registration(args, project, root, command, routes, path, existing, old_settings, env, hooks):
    resolved = resolve_routes(
        {f"{family}_binary": route.path for family, route in routes.items()}
        | {key: old_settings[key] for key in ("codex_home", "dsh_home", "agy_binary", "grok_home", "grok_binary")
           if key in old_settings},
        source="setup", env=env, cwd=project, include_agy="agy" in routes,
    )
    permissions = args.allow_permission
    desired = {"command": str(command),
               "args": _arguments(args.client, root, resolved, permissions, old_settings, hooks),
               "env": {"PATH": path}}
    if args.client == "claude":
        desired["type"] = "stdio"
    else:
        desired["cwd"] = str(project)
        for option, value in {"startup_timeout_sec": 15, "tool_timeout_sec": 45,
                              "supports_parallel_tool_calls": True}.items():
            if option not in existing:
                desired[option] = value
    return resolved, desired


def _project_permission_preview(classification, entry=None):
    from chancery.policy.config import parse_policy
    from chancery.policy.presentation import policy_report
    from chancery.policy.store import PolicySnapshot, inspect_policy
    from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY

    root = classification.root
    binding = serve_binding(entry) if entry is not None else None
    initial = parse_policy(INITIAL_POLICY_WITH_AGY)
    snapshot = None
    reason = None
    if classification.kind == MODEB_FORMAT:
        try:
            # A single atomic file read is enough to compare the revision.
            # Dry-run must never create a policy lock or update SQLite.
            snapshot = inspect_policy(root)[1]
        except ToolError as exc:
            reason = exc.details["reason"]
        except (OSError, StateError):
            reason = "state_root_unverified"
    elif classification.kind == "empty":
        snapshot = PolicySnapshot(initial, sha256(INITIAL_POLICY_WITH_AGY).hexdigest(), "", "initial")
    else:
        reason = "state_root_unverified"

    if binding is None and reason is None:
        reason = "registration_unverified"
    status = "planned" if classification.kind == "empty" else "observed"
    if reason:
        status = "unknown"
    template = snapshot or PolicySnapshot(initial, "", "", "unverified")
    view = policy_report(template, binding=binding)
    permissions = view["permissions"]
    for permission in permissions.values():
        if snapshot is None:
            permission.update(default=None, allowed=None, source="unknown")
        if reason:
            permission["effective"] = {"reason": reason}
    return {"status": status, "reason": reason, "state_root": str(root), "state_root_id": classification.state_root_id,
            "route_id": binding.route_id if binding else None,
            "revision": snapshot.revision if snapshot and status == "observed" else None, "permissions": permissions,
            **({"diagnostics": view["diagnostics"]} if "diagnostics" in view else {})}


def _inventory_config(db):
    saved = read_meta(db, "inventory", "config/settings") or {"v": 1, "observed_us": 0}
    defaults = {"cc_switch_consent": "unset", "consent_at": None, "managed_paths": {}, "cc_switch_versions": []}
    return saved | {"settings": defaults | saved.get("settings", {})}


def _managed_paths(db):
    return _inventory_config(db)["settings"]["managed_paths"]


def _set_managed_path(state, key, path):
    with state.write() as changes:
        saved = _inventory_config(changes._db)
        saved["settings"]["managed_paths"][key] = path
        changes.put_meta("inventory", "config/settings", saved)


def _configure(args, classification, project, report, stable):
    root = classification.root
    hook_files = PROJECT_HOOK_FILES[args.client]
    if any((project / file).is_relative_to(root) for file in hook_files):
        raise ProjectError("Choose a state root outside the project hook paths")
    routes, interpreters, zstd, path = _prepare_routes(project, root)
    home = Path(routes[args.client].home)
    targets = {*hook_files, PROJECT_FILES[args.client][0]}
    try:
        user_files = {file.resolve() for file in user_hook_files(args.client, home)}
        project_files = {(project / file).resolve() for file in targets}
        overlaps = bool(project_files & user_files) or any(
            target.samefile(user_file) for target in project_files if target.exists()
            for user_file in user_files if user_file.exists()
        )
    except RuntimeError as exc:
        raise ProjectPending("无法解析项目或用户级 hook 的路径，请核对软链接后重跑 setup。") from exc
    if overlaps:
        raise ProjectError("请选择独立的项目目录，当前项目配置位置与用户级设置重合。")
    report["zstd"] = zstd
    report["planned_files"] = [PROJECT_FILES[args.client][0]]
    install = stable.parent.parent if stable else None
    bypass = ({"status": "skipped", "reason": "skip_skills_requested"} if getattr(args, "skip_skills", False)
              else external_skill(project / SKILL_DIRS[args.client], install))
    if bypass:
        report["skill_installation"] = bypass
    else:
        report["planned_files"].append(SKILL_DIRS[args.client].as_posix())
    expected_release = None
    skill_plan = None
    if stable:
        if path_failure(str(stable)):
            raise ProjectError("Stage the stable bin/chancery entry before project setup")
        if not bypass:
            skill_plan = managed_project_skill(project, args.client, install)
            report["skill_installation"] = {"status": "planned", "path": SKILL_DIRS[args.client].as_posix(),
                                            "target": str(skill_plan[1])}
        expected_release = (install / "current").resolve(strict=True)
    command = stable or (_launch_command() if not args.dry_run else Path(sys.executable).absolute().with_name("chancery"))
    definition = hook_definition(args.client, str(command), root) if args.client == "claude" or sys.platform == "darwin" else None
    file = project_file(project, args.client)
    existing = file.entry or {}
    path_key = fingerprint([str(project), args.client])
    if args.dry_run:
        changes, pending, counts = plan_hooks(project, root, args.client, home, definition,
                                              skip_user_hook_scan=args.skip_user_hook_scan)
        report["planned_files"].extend(change.file for change in changes if change.file not in report["planned_files"])
        if args.client == "claude" or definition or pending or args.skip_user_hook_scan:
            report["hook_installation"] = _hook_report(args.client, changes, pending, counts, definition,
                                                       status="planned", skip_user_hook_scan=args.skip_user_hook_scan)
        managed = (read_snapshot(root, _managed_paths, private=True, require_wal=True)
                   if classification.kind == MODEB_FORMAT else {})
        env, manage_path = _setup_environment(existing, path, path_key, managed)
        desired = None
        resolved = routes
        try:
            old_settings = serve_settings(existing) if existing else {}
        except ProjectError as exc:
            preview = {"status": "needs_review", "reason": str(exc)}
        else:
            resolved, desired = _project_registration(args, project, root, command, routes, path, existing, old_settings,
                                                      env, bool(definition))
            preview = registration_preview(existing, desired, manage_path=manage_path)
        report["mcp_registration"] = {"file": file.path.relative_to(project).as_posix(), **preview}
        report["permission_preflight"] = _project_permission_preview(classification, desired)
        _, probes, _ = gather(resolved, env=clean_child_env(env), mode="dry_run", cwd=project)
        report["programs"] = _probe_report(resolved, probes, interpreters)
        report["authentication"] = {family: probe.auth for family, probe in probes.items() if probe.auth is not None}
        _set_message(args, report, "已检查状态根和程序。计划的项目改动列在 planned_files。")
        return

    if file.path.is_relative_to(root) or (project / SKILL_DIRS[args.client]).is_relative_to(root):
        raise ProjectError("Choose a state root outside the project configuration and skill paths")
    try:
        old_settings = serve_settings(existing) if existing else {}
    except ProjectError as exc:
        raise ProjectPending(str(exc)) from exc
    for key in ("kimi_permission_mode", "dsh_permission_policy"):
        report["permissions"][key] = old_settings.get(key, report["permissions"][key])
    report["needs_user"] = _user_steps(args.client, args.cc_switch, bool(definition))
    with closing(open_state(root)) as state:
        root_id = state.generation.state_root_id
        if classification.state_root_id is not None and root_id != classification.state_root_id:
            raise ProjectError("The state root changed after preflight. Recheck it and retry.")
        with state.read() as db:
            managed = _managed_paths(db)
        env, manage_path = _setup_environment(existing, path, path_key, managed)
        resolved, desired = _project_registration(args, project, root, command, routes, path, existing, old_settings,
                                                   env, bool(definition))
        probes, cards = refresh_inventory(state, resolved, choice=args.cc_switch, source="setup", env=clean_child_env(env))
        report["programs"] = _probe_report(resolved, probes, interpreters)
        for family, probe in probes.items():
            if probe.auth and probe.auth["status"] == "logged_out":
                report["needs_user"].append({"where": DISPLAY_NAMES[family], "when": "清单探测明确报告未登录",
                                             "why": "该程序需要由你在原生入口完成登录。",
                                             "next": "登录后让 Agent 运行 agents probe 并重新查询 info。"})
        if cards is not None:
            report["cc_switch"] = cards
        backup, managed_path_changed = install_entry(
            project, root, file, desired, claude_binary=routes["claude"].path,
            replace=args.replace, manage_path=manage_path,
        )
        if backup:
            report["files_changed"].extend([file.path.relative_to(project).as_posix(),
                                             backup.relative_to(project).as_posix()])
        if managed_path_changed:
            _set_managed_path(state, path_key, path)
        report["state_root_id"] = root_id

    if install is not None:
        _record_project_registration(install, args.client, file.path, root, lock_held=True)
    changes, pending, counts = plan_hooks(project, root, args.client, home, definition,
                                          skip_user_hook_scan=args.skip_user_hook_scan)
    if args.client == "claude" or definition or pending or args.skip_user_hook_scan:
        if changes:
            pending = install_hooks(project, root, changes, report["files_changed"])
        report["hook_installation"] = _hook_report(args.client, changes, pending, counts, definition,
                                                   status="installed", skip_user_hook_scan=args.skip_user_hook_scan)
    if not bypass and skill_plan is None:
        skill_status, skill_files = install_skill(project, args.client, PACKAGE.parents[1])
        report["skill_installation"] = {"status": skill_status, "path": SKILL_DIRS[args.client].as_posix()}
        report["files_changed"].extend(skill_files)
    elif skill_plan is not None:
        skill, target, before = skill_plan
        if before is None:
            write_skill_link(skill, target, expected=None)
            report["files_changed"].append(skill.relative_to(project).as_posix())
        report["skill_installation"]["status"] = "linked"
    checked = project_file(project, args.client).entry
    info, agents, source = self_check(checked, project, args.client, root_id, expected_release=expected_release)
    report["checks"]["local_self_check"] = {"status": "passed", "state_root_id": root_id, **source}
    report["checks"]["available_candidates"].update(
        observed_in_local_self_check=info["candidates"],
        limits={item["family"]: item["reason"] for item in agents["entries"] if "reason" in item},
    )
    _set_message(args, report, "本地 MCP 自检通过。按需要你本人确认的步骤重开宿主，随后核对加载、可用候选及首轮委派。")


def _record_project_registration(install, client, location, root, *, lock_held=False):
    # Project setup already holds the installation lock across the full configuration.
    with nullcontext() if lock_held else install_lock(install):
        inventory = install / "registrations.json"
        before = _read_file(inventory)
        records = {row["location"]: row for row in _registration_inventory(install)["registrations"]}
        row = {"client": client, "scope": "project", "location": str(location), "state_dir": str(root)}
        if records.get(str(location)) != row:
            records[str(location)] = row
            atomic_write(inventory, (dumps(list(records.values())) + "\n").encode(), expected=before)


def run_setup(args):
    classification = classify_root(args.state_dir)
    if args.scope == "user":
        from chancery.agents.user_setup import run_user_setup

        return run_user_setup(args, classification=classification)
    if args.backup_legacy_skill:
        print("chancery: --backup-legacy-skill requires --scope user", file=sys.stderr)
        return 2
    if len(args.client or []) != 1 or args.client[0] not in PROJECT_FILES:
        print("chancery: project setup needs one --client claude or --client codex", file=sys.stderr)
        return 2
    args.client = args.client[0]
    hooks_enabled = args.client == "codex" and sys.platform == "darwin"
    report = {"client": args.client, "root_classification": classification.kind, "dry_run": args.dry_run,
              "checks": _steps(), "files_changed": [], "failures": [], "needs_user": _user_steps(args.client, args.cc_switch, hooks_enabled),
              "permissions": {"codex_allowed": list(dict.fromkeys(args.allow_permission)),
                              "kimi_permission_mode": "yolo", "dsh_permission_policy": "auto-approve"}}
    if classification.kind in ("empty", MODEB_FORMAT):
        report.update(generation_format=MODEB_FORMAT, state_root_id=classification.state_root_id)
    if classification.reason:
        reason = classification.reason
        report["checks"]["local_self_check"]["status"] = "blocked"
        report["failures"].append({"step": "state_root", "reason": reason})
        report["message"] = reason
    else:
        try:
            project = Path(args.project).expanduser().resolve(strict=True)
            if not project.is_dir():
                raise ProjectError("The project is not a directory")
            fd = os.open(project, os.O_RDONLY | os.O_DIRECTORY)
            try:
                if not args.dry_run:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                stable = stable_entry(args.install_dir)
                installation = install_lock(stable.parent.parent, exclusive=not args.dry_run) if stable else nullcontext()
                with installation:
                    _configure(args, classification, project, report, stable)
            finally:
                os.close(fd)
        except (StateError, ProjectError, OSError) as exc:
            reason = str(exc) if isinstance(exc, (StateError, ProjectError)) else "项目文件无法读取、写入或正由另一配置进程使用。"
            report["checks"]["local_self_check"]["status"] = "pending" if isinstance(exc, ProjectPending) else "failed"
            report["failures"].append({"step": "project_setup", "reason": reason})
            report["message"] = reason
    if args.dry_run and "permission_preflight" not in report:
        report["permission_preflight"] = _project_permission_preview(classification)
    report["files_changed"] = list(dict.fromkeys(report["files_changed"]))
    print(dumps(report))
    return int(bool(report["failures"]))


def register(subparsers):
    setup = subparsers.add_parser("setup", help="configure Chancery for the user or a project")
    setup.add_argument("--scope", choices=("project", "user"), default="project")
    setup.add_argument("--skip-skills", action="store_true", help="leave skill installation to an external manager")
    setup.add_argument("--client", action="append", choices=CALLER_FAMILIES)
    setup.add_argument("--project", default=".")
    setup.add_argument("--state-dir", default="~/.agent-chancery")
    setup.add_argument("--cc-switch", choices=("yes", "no", "ask"), default="ask")
    setup.add_argument("--skip-user-hook-scan", action="store_true",
                       help="skip reading user-level settings for hooks and still configure project hooks")
    setup.add_argument("--allow-permission", action="append", choices=PERMISSION_CHOICES, default=[])
    setup.add_argument("--dry-run", action="store_true")
    setup.add_argument("--replace", action="store_true", help="replace a differing Claude entry after user approval")
    setup.add_argument("--install-dir", help="managed installation to use for setup")
    setup.add_argument("--dsh-profile", default="web", help="DSH user profile to configure")
    setup.add_argument("--backup-legacy-skill", action="append", default=[], metavar="PATH",
                       help="back up this verified old discovery entry during user setup (repeatable)")
    setup.set_defaults(handler=run_setup)

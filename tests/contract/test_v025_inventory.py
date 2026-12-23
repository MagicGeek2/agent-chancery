"""§2–3 through the inventory CLI and stdio's service-scoped view."""

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sys

import pytest

from chancery.agents.probe import consent_snapshot
from chancery.common import utc_now
from chancery.state.generation import open_state
from tests.contract.mcp_cases import accepted, db_read, eventually, native_result, pages, prompt, refused, settled
from tests.contract.v024_cases import plan_acp
from tests.contract.v024_codex_cases import opening, successful_plan
from tests.contract.v025_cases import cli_json, cli_ok, discover
from chancery.agents import _modeb_user_field, _set_modeb_user_field
from chancery.state.modeb_schema import read_meta
from tests.fixtures.platform import require_loopback
from tests.fixtures.v025_program import SENTINEL
from tests.peers.codex_frames import turn_steps
from tests.peers.control import startup_steps


class Programs:
    def __init__(self, lab):
        self.directory = lab.directory / "programs"
        self.directory.mkdir()
        self.log = lab.directory / "probe-argv.jsonl"
        source = Path(__file__).resolve().parents[1] / "fixtures/v025_program.py"
        self.peers = source.parents[1] / "peers"
        self.paths = {}
        for family in ("claude", "codex", "dsh", "kimi", "zstd"):
            path = self.directory / family
            path.write_text(f"#!{sys.executable}\n" + source.read_text(encoding="utf-8"))
            path.chmod(0o700)
            self.paths[family] = path
        self.original_home = lab.home / "kimi-home-one"
        self.original_home.mkdir()
        self.env = {
            "PATH": os.pathsep.join((str(self.directory), lab.env["PATH"])),
            "CHANCERY_V025_PROBE_LOG": str(self.log),
            "CHANCERY_V025_PEERS": str(self.peers),
            "KIMI_CODE_HOME": str(self.original_home),
        }

    @property
    def flags(self):
        return tuple(argument for family in ("claude", "codex", "dsh", "kimi")
                     for argument in (f"--{family}-binary", self.paths[family]))

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    def probe(self, lab, *args, overrides=None):
        return cli_ok(lab, "agents", "probe", "--state-dir", lab.root, *self.flags, *args,
                      env=self.env | (overrides or {}))

    def service(self, lab, *args, caller="claude", overrides=None):
        assert "--claude-binary" in lab.cli("serve", "--help").stdout, "serve lacks the v0.2.5 Claude route"
        return lab.serve("--caller-family", caller, "--agy-binary", self.directory / "absent-agy",
                         *self.flags, *args, env=self.env | (overrides or {}))


@pytest.fixture
def programs(lab):
    return Programs(lab)


def inventory(mcp):
    discover(mcp, "info", section="agents")
    value = mcp.call("info", section="agents")
    assert "code" not in value, value
    return value


def entry(report, family):
    [value] = [item for item in report["entries"] if item["family"] == family]
    return value


def available(mcp):
    return {row["family"] for row in mcp.call("info")["candidates"]}


def assert_no_sensitive_output(value, *sentinels):
    for marker in (SENTINEL, "offline@example.invalid", *sentinels):
        assert marker not in json.dumps(value, ensure_ascii=False), marker


def assert_unbound_auth(auth):
    assert auth == {"status": "unknown", "source": "bound_native", "observed_at": None,
                    "stale": False, "expired": False}


def test_inventory_is_explicit_and_default_info_obeys_public_scope(lab, programs):
    require_loopback()
    service = programs.service(lab, caller="codex")
    before = inventory(service)
    assert before["inventory_present"] and before["cc_switch"]["consent"] == "unset"
    assert all(item["auth"]["status"] == "unknown" for item in before["entries"] if item["family"] != "claude")
    assert before["state_root_id"] == service.call("info")["state_root_id"]
    assert all(row["argv"] == ["--version"] for row in programs.calls())

    result = programs.probe(lab, "--cc-switch", "no")
    assert_no_sensitive_output(result.stdout + result.stderr)
    agent_view = inventory(service)
    assert agent_view["inventory_present"] and agent_view["state_root_id"] == before["state_root_id"]
    assert agent_view["cc_switch"]["consent"] == "no"
    assert entry(agent_view, "claude")["reason"] == "caller_only"
    assert entry(agent_view, "codex")["reason"] == "same_family"
    for family in ("codex", "kimi", "dsh"):
        assert_unbound_auth(entry(agent_view, family)["auth"])
    local = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    assert entry(local, "codex")["auth"]["status"] == "configured"
    auth = entry(local, "kimi")["auth"]
    assert (auth["status"], auth["method"], auth["source"]) == ("logged_in", "managed_oauth", "terminal")
    assert auth["observed_at"]
    assert available(service) == {"kimi", "dsh"}
    for row in agent_view["entries"]:
        assert row["model_preferences"] is None and row["observed_at"] and row["source"]
        for observation in row["programs"]:
            assert observation["source"] in {"service_start", "cli_probe", "setup"}
            assert observation["observed_at"] and "path" not in observation
    assert_no_sensitive_output(agent_view, str(programs.original_home), str(programs.directory))
    for state_file in (lab.root / "store").glob("state.sqlite3*"):
        assert SENTINEL.encode() not in state_file.read_bytes()
        assert b"offline@example.invalid" not in state_file.read_bytes()
    commands = [(row["program"], row["argv"]) for row in programs.calls()]
    assert ("codex", ["login", "status"]) in commands
    assert ("claude", ["auth", "status", "--json"]) in commands
    assert ("kimi-http", ["/api/v1/auth"]) in commands
    assert all(args == ["--version"] for family, args in commands if family == "dsh")
    assert not [args for family, args in commands if family == "codex" and args[:1] == ["app-server"]]
    start = next(row for row in programs.calls() if row["program"] == "kimi" and row["argv"][:1] == ["web"])
    eventually(lambda: pid_running(start["pid"]), lambda live: not live)
    count = len(programs.calls())
    refused(service.call("info", section="agents", refresh=True), "invalid_params")
    assert inventory(service) == agent_view
    assert len(programs.calls()) == count


def pid_running(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_two_same_root_homes_stay_separate_and_same_home_stays_stable(lab, programs):
    programs.probe(lab)
    first = programs.service(lab)
    kimione = entry(inventory(first), "kimi")
    other_home = lab.home / "second-kimi-home"
    other_home.mkdir()
    overrides = {"KIMI_CODE_HOME": str(other_home), "CHANCERY_V025_KIMI_STATUS": "revoked"}
    programs.probe(lab, overrides=overrides)
    second = programs.service(lab, overrides=overrides)
    kimitwo = entry(inventory(second), "kimi")
    assert first.call("info")["state_root_id"] == second.call("info")["state_root_id"]
    assert kimione["entry_id"] != kimitwo["entry_id"]
    assert entry(inventory(first), "kimi")["entry_id"] == kimione["entry_id"]
    assert_unbound_auth(kimitwo["auth"])
    assert "kimi" in available(second)
    local = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    kimis = [row for row in local["entries"] if row["family"] == "kimi"]
    assert {row["entry_id"] for row in kimis} == {kimione["entry_id"], kimitwo["entry_id"]}
    assert {row["home"] for row in kimis} == {str(programs.original_home), str(other_home)}

    identity = kimione["entry_id"]
    alias = "Synthetic alias that stays in the CLI"
    note = "本" * 200
    cli_ok(lab, "agents", "alias", "--state-dir", lab.root, "--entry", identity, "--set", alias)
    cli_ok(lab, "agents", "note", "--state-dir", lab.root, "--entry", identity, "--set", note)
    too_long = lab.cli("agents", "note", "--state-dir", lab.root, "--entry", identity, "--set", note + "外")
    assert too_long.returncode != 0
    cli_ok(lab, "agents", "alias", "--state-dir", lab.root, "--entry", identity, "--stale")
    actual = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    selected = next(row for row in actual["entries"] if row["entry_id"] == identity)
    assert selected["alias"]["value"] == alias and selected["alias"]["stale"] is True
    assert_no_sensitive_output(inventory(first), alias, str(other_home))
    assert entry(inventory(first), "kimi")["note"]["value"] == note
    assert entry(inventory(second), "kimi").get("note") != selected["note"]
    for field in ("alias", "note"):
        cli_ok(lab, "agents", field, "--state-dir", lab.root, "--entry", identity, "--clear")
    assert entry(inventory(first), "kimi")["note"] is None

    require_loopback()
    revoked = next(row["auth"] for row in kimis if row["entry_id"] == kimitwo["entry_id"])
    assert revoked["status"] == "unknown" and revoked["native_status"] == "revoked"


NOTE_CARD = {
    "app_type": "kimi", "card_id": "synthetic-private-card-493", "name": "Synthetic Private Card Name",
    "category": "fixture", "db_is_current": False,
}
NOTE_ALIAS = "Synthetic Private Agent Alias"
NOTE_CASES = [
    pytest.param("card name", NOTE_CARD["name"], id="card-name"),
    pytest.param("card ID", NOTE_CARD["card_id"], id="card-id"),
    pytest.param("alias", NOTE_ALIAS, id="other-entry-alias"),
    pytest.param("account", "synthetic-account@fixture.invalid", id="email"),
    pytest.param("program path", None, id="recorded-program-path"),
]


def _inventory_meta(db, kind, entry_id):
    return db.execute("SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ? "
                      "AND json_extract(value,'$.entry_id')=?", (f"{kind}/*", entry_id)).fetchone()[0]


def _seed_note_card(lab, **card_fields):
    # Feed a synthetic reader response to the CLI and MCP processes. The OS guard itself
    # has a separate integration suite. Inventory must never store these identifiers.
    data = lab.home / ".cc-switch"
    data.mkdir(exist_ok=True)
    (data / "cc-switch.db").touch()
    (data / "cards.json").write_text(json.dumps([NOTE_CARD | card_fields]), encoding="utf-8")
    with open_state(lab.root) as state:
        consent_snapshot(state, "yes")


def _seed_stored_note(lab, entry_id, value):
    note = {"value": value, "source": "user", "observed_at": utc_now()}
    with open_state(lab.root) as state, state.write() as tx:
        key = _inventory_meta(tx._db, "entry", entry_id)
        row = read_meta(tx._db, "inventory", key)
        _set_modeb_user_field(row["settings"], "note", value, note["observed_at"])
        tx.put_meta("inventory", key, row)
    return note


def test_unavailable_card_reader_defers_cli_note_and_suppresses_saved_note(lab, programs):
    local = json.loads(programs.probe(lab, "--cc-switch", "no").stdout)
    identity = entry(local, "kimi")["entry_id"]
    with open_state(lab.root) as state:
        consent_snapshot(state, "yes")
    _seed_stored_note(lab, identity, NOTE_CARD["name"])
    result = lab.cli("agents", "note", "--state-dir", lab.root, "--entry", identity,
                     "--set", "New " + NOTE_CARD["name"])
    assert result.returncode == 1 and "cc_switch_labels_unverifiable" in result.stderr
    assert NOTE_CARD["name"] not in result.stdout + result.stderr
    listed = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    assert entry(listed, "kimi")["note"] is None


@pytest.fixture
def entry_with_private_identifiers(lab, programs):
    fixture = lab.directory / "inventory-reader"
    fixture.mkdir()
    (fixture / "sitecustomize.py").write_text("""
import json
from chancery.agents import provider_bindings

def read_fixture(*, db, **kwargs):
    return {"status": "ok", "cards": json.loads(db.with_name("cards.json").read_text(encoding="utf-8"))}

provider_bindings.read_cards = read_fixture
""", encoding="utf-8")
    lab.env["PYTHONPATH"] = os.pathsep.join(map(str, (fixture, Path(__file__).resolve().parents[2] / "src")))
    local = json.loads(programs.probe(lab, "--cc-switch", "no").stdout)
    kimi = entry(local, "kimi")["entry_id"]
    _seed_note_card(lab)
    cli_ok(lab, "agents", "alias", "--state-dir", lab.root, "--entry", entry(local, "dsh")["entry_id"],
           "--set", NOTE_ALIAS)
    return kimi


def _note_exports(mcp):
    return {
        "initialize": mcp.greeting["instructions"],
        "info.candidates": mcp.call("info")["candidates"],
        "info.agents": inventory(mcp),
    }


def _assert_public_note(outputs, note):
    # The greeting may truncate capabilities. Both info views keep the full note.
    [candidate] = [row for row in outputs["info.candidates"] if row["family"] == "kimi"]
    assert {"text": note, "source": "user"} in candidate["capability_summary"]
    assert entry(outputs["info.agents"], "kimi")["note"]["value"] == note
    assert f'{candidate["display_name"]}（kimi）' in outputs["initialize"][:512]


@pytest.mark.parametrize(("category", "marker"), NOTE_CASES)
def test_agent_note_refuses_private_identifiers_without_echoing_them(
        lab, programs, entry_with_private_identifiers, category, marker):
    marker = marker if marker is not None else str(programs.paths["kimi"])
    args = ("agents", "note", "--state-dir", lab.root, "--entry", entry_with_private_identifiers, "--set")
    ordinary = "Summarizes technical reviews."
    cli_ok(lab, *args, ordinary)
    rejected = lab.cli(*args, f"Summarizes reviews for {marker}.")
    assert rejected.returncode == 1
    assert category.lower() in rejected.stderr.lower()
    assert marker not in rejected.stdout + rejected.stderr
    outputs = _note_exports(programs.service(lab))
    _assert_public_note(outputs, ordinary)
    for name, output in outputs.items():
        assert marker not in json.dumps(output, ensure_ascii=False), name


@pytest.mark.parametrize(("category", "marker"), NOTE_CASES)
def test_preexisting_private_note_is_omitted_from_all_three_mcp_outlets(
        lab, programs, entry_with_private_identifiers, category, marker):
    marker = marker if marker is not None else str(programs.paths["kimi"])
    legacy_note = _seed_stored_note(lab, entry_with_private_identifiers, f"Summarizes reviews for {marker}.")

    outputs = _note_exports(programs.service(lab))
    assert [name for name, output in outputs.items() if marker in json.dumps(output, ensure_ascii=False)] == [], category
    assert entry(outputs["info.agents"], "kimi")["note"] is None
    candidate, = [row for row in outputs["info.candidates"] if row["family"] == "kimi"]
    assert [capability["source"] for capability in candidate["capability_summary"]] == ["adapter"]
    args = ("agents", "list", "--state-dir", lab.root)
    local = cli_json(lab, *args, "--json")
    local_entry = entry(local, "kimi")
    text = cli_ok(lab, *args).stdout
    notices = [line for line in text.splitlines() if line.startswith("  Note withheld from MCP: contains a private ")]
    assert (local_entry["note"], len(notices)) == (None, 1)
    assert category.lower() in local_entry["note_omitted_reason"].lower()
    [notice] = notices
    assert category.lower() in notice.lower() and marker not in notice
    assert legacy_note["value"] not in text
    assert legacy_note["value"] not in json.dumps(local, ensure_ascii=False)
    with open_state(lab.root) as state, state.read() as db:
        key = _inventory_meta(db, "entry", entry_with_private_identifiers)
        row = read_meta(db, "inventory", key)
        assert _modeb_user_field(row["settings"], "note") == legacy_note

@pytest.mark.parametrize(("field", "label", "ordinary"), [
    pytest.param("name", "Kimi Code", "Kimi Code 擅长长文。", id="display-name"),
    pytest.param("name", "DeepSeek", "DeepSeek 擅长长文。", id="short-provider-name"),
    pytest.param("name", "DeepSeek Harness ACP", "DeepSeek Harness ACP 擅长长文。", id="public-protocol"),
    pytest.param("name", "默认", "适合默认的评审流程。", id="generic-card-name"),
    pytest.param("name", "Ｋｉｍｉ · 默认配置", "Kimi · 默认配置擅长长文。", id="public-and-generic-label"),
    pytest.param("alias", "kimi", "Kimi 擅长长文。", id="family-alias"),
    pytest.param("alias", "general", "General review and editing.", id="generic-alias"),
    pytest.param("card_id", "rev", "Rev plans and reviews.", id="short-card-id"),
    pytest.param("alias", "marin", "Mariner migration review.", id="substring-of-a-word"),
])
def test_public_generic_or_incidental_labels_allow_agent_notes(
        lab, programs, entry_with_private_identifiers, field, label, ordinary):
    identity = entry_with_private_identifiers
    if field == "alias":
        cli_ok(lab, "agents", "alias", "--state-dir", lab.root, "--entry", identity, "--set", label)
    else:
        _seed_note_card(lab, **{field: label})

    _seed_stored_note(lab, identity, ordinary)
    existing = _note_exports(programs.service(lab))
    _assert_public_note(existing, ordinary)
    result = lab.cli("agents", "note", "--state-dir", lab.root, "--entry", identity, "--set", ordinary)
    assert result.returncode == 0
    current = _note_exports(programs.service(lab))
    _assert_public_note(current, ordinary)
    local = entry(cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json"), "kimi")
    assert local["note"]["value"] == ordinary and "note_omitted_reason" not in local


@pytest.mark.parametrize(("label", "category"), [
    pytest.param("Kimi test-card-owner@fixture.invalid", "account email address", id="account-email"),
    pytest.param("Kimi 示例林禾247", "CC Switch card name", id="name-and-number"),
    pytest.param("示禾7", "CC Switch card name", id="short-name-and-number"),
])
def test_card_names_with_account_details_remain_private(lab, programs, entry_with_private_identifiers, label, category):
    identity = entry_with_private_identifiers
    _seed_note_card(lab, name=label)
    args = ("agents", "note", "--state-dir", lab.root, "--entry", identity, "--set")
    cli_ok(lab, *args, "Kimi 擅长长文。")
    private_value = f"擅长为{label}评审。"
    rejected = lab.cli(*args, private_value)
    assert rejected.returncode == 1 and category in rejected.stderr
    assert label not in rejected.stdout + rejected.stderr

    _seed_stored_note(lab, identity, private_value)
    outputs = _note_exports(programs.service(lab))
    assert all(label not in json.dumps(output, ensure_ascii=False) for output in outputs.values())
    assert entry(outputs["info.agents"], "kimi")["note"] is None


@pytest.mark.parametrize(("previous_status", "expired", "dispatchable"), [
    ("logged_out", False, False), ("logged_in", False, True), ("logged_out", True, True),
])
def test_auth_timeout_keeps_its_conclusion_and_age_at_all_entries(lab, programs, previous_status, expired, dispatchable):
    programs.probe(lab, overrides={"CHANCERY_V025_CODEX_AUTH": previous_status})
    mcp = programs.service(lab)
    before = entry(cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json"), "codex")
    observed_at = before["auth"]["observed_at"]
    if expired:
        observed_at = "2000-01-01T00:00:00.000000Z"
        with open_state(lab.root) as state, state.write() as tx:
            key = _inventory_meta(tx._db, "program", before["entry_id"])
            program = read_meta(tx._db, "inventory", key)
            program["settings"]["auth"]["observed_at"] = observed_at
            tx.put_meta("inventory", key, program)
        stale = entry(cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json"), "codex")["auth"]
        assert stale["expired"] and stale["stale"] and not stale.get("probe_timed_out")

    probe = programs.probe(lab, overrides={"CHANCERY_V025_CODEX_AUTH": "timeout"})
    assert json.loads(probe.stdout)["auth_probe_timeouts"] == ["codex"]
    local = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    text = cli_ok(lab, "agents", "list", "--state-dir", lab.root).stdout
    [version_line] = [line for line in text.splitlines() if str(programs.paths["codex"]) in line]
    assert "(auth probe timed out)" in version_line and "(version probe timed out)" not in version_line
    assert ("(observation expired)" in version_line) is expired
    observed = entry(local, "codex")
    assert local["scope"] == "inventory_only" and "dispatchable" not in observed
    assert observed.get("reason") == (None if dispatchable else "logged_out")
    auth = observed["auth"]
    assert auth["status"] == previous_status and auth["observed_at"] == observed_at
    assert auth["stale"] and auth["probe_timed_out"] and auth["expired"] is expired
    version, = observed["programs"]
    assert not version.get("version_probe_timed_out")

    live = entry(inventory(mcp), "codex")
    assert live["dispatchable"]
    assert_unbound_auth(live["auth"])
    [candidate] = [row for row in mcp.call("info")["candidates"] if row["family"] == "codex"]
    assert candidate["auth"] == {"status": "unknown", "stale": False}
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    accepted(mcp.dispatch("codex"), "codex")


def test_same_home_keeps_program_observations_separate_and_times_out_safely(lab, programs):
    programs.probe(lab)
    mcp = programs.service(lab)
    first = entry(inventory(mcp), "kimi")
    copy_dir = lab.directory / "another-program"
    copy_dir.mkdir()
    second_path = copy_dir / "kimi"
    shutil.copy2(programs.paths["kimi"], second_path)
    script = second_path.read_text()
    second_path.write_text(script[:script.index("\n") + 1] +
                           "import os, signal, sys\n"
                           "if sys.argv[1:] == ['--version'] and os.getenv('FIXTURE_KIMI_SLOW'):\n"
                           "    signal.pause()\n" + script[script.index("\n") + 1:])
    programs.probe(lab, "--kimi-binary", second_path)
    local = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    observed = entry(local, "kimi")
    assert observed["entry_id"] == first["entry_id"]
    assert {row["path"] for row in observed["programs"]} == {str(programs.paths["kimi"]), str(second_path)}
    assert len(entry(inventory(mcp), "kimi")["programs"]) == 1
    stored = next(row for row in observed["programs"] if row["path"] == str(second_path))
    programs.probe(lab, "--kimi-binary", second_path, overrides={"FIXTURE_KIMI_SLOW": "1"})
    latest = entry(cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json"), "kimi")
    current = next(row for row in latest["programs"] if row["path"] == str(second_path))
    assert current["stale"] and current["version"] == stored["version"]
    assert current["observed_at"] == stored["observed_at"]


@pytest.mark.parametrize("defect", ("missing", "not_executable"))
def test_fixed_program_failure_is_diagnosed_without_path_fallback(lab, programs, defect):
    programs.probe(lab)
    real = programs.paths["kimi"]
    shadow_dir = lab.directory / "decoy"
    shadow_dir.mkdir()
    shutil.copy2(real, shadow_dir / "kimi")
    if defect == "missing":
        real.unlink()
    else:
        real.chmod(0o600)
    mcp = programs.service(lab, overrides={"PATH": str(shadow_dir) + os.pathsep + programs.env["PATH"]})
    observed = entry(inventory(mcp), "kimi")
    assert observed["reason"] == ("program_missing" if defect == "missing" else defect)
    assert "kimi" not in available(mcp)
    assert "setup" in json.dumps(mcp.call("info"))


def test_inventory_admission_refuses_missing_program_and_does_not_take_new_key(lab, programs):
    programs.probe(lab)
    real = programs.paths["kimi"]
    shadow_dir = lab.directory / "decoy"
    shadow_dir.mkdir()
    shutil.copy2(real, shadow_dir / "kimi")
    real.rename(real.with_suffix(".retired"))
    mcp = programs.service(lab, overrides={"PATH": str(shadow_dir) + os.pathsep + programs.env["PATH"]})
    assert entry(inventory(mcp), "kimi")["reason"] == "program_missing"
    error = mcp.dispatch("kimi", key="must-not-reserve")
    assert error.get("code") and error["this_call_may_have_sent"] is False, error
    assert not mcp.call("tasks")["tasks"] and not lab.peers.events("kimi")
    assert not [row for row in programs.calls() if row["program"] == "kimi" and "acp" in row["argv"]]
    real.with_suffix(".retired").rename(real)
    programs.probe(lab)
    follow = programs.service(lab)
    plan_acp(lab, "kimi", "offline prompt")
    allowed = accepted(follow.dispatch("kimi", key="must-not-reserve"), "kimi")
    settled(follow, allowed["task_id"])


def test_refresh_missing_program_updates_the_original_connection_without_taking_a_key(lab, programs):
    programs.probe(lab, "--cc-switch", "no")
    mcp = programs.service(lab)
    greeting = mcp.greeting["instructions"]
    [startup] = entry(inventory(mcp), "kimi")["programs"]
    assert (startup["source"], startup["probe"]) == ("service_start", "ok")
    assert "Kimi Code（kimi）" in greeting and "kimi" in available(mcp)
    plan_acp(lab, "kimi", "offline prompt")
    first = accepted(mcp.dispatch("kimi", key="original"), "kimi")
    terminal = settled(mcp, first["task_id"])

    program = programs.paths["kimi"]
    retired = program.rename(program.with_suffix(".retired"))
    local = entry(json.loads(programs.probe(lab).stdout), "kimi")
    assert local["reason"] == "program_missing"
    observed = entry(inventory(mcp), "kimi")
    candidates = available(mcp)
    replay = mcp.dispatch("kimi", key="original")
    assert replay["replayed"] and replay["operation_id"] == first["operation_id"]
    assert replay["task_id"] == first["task_id"] and replay["turn_id"] == terminal["turn_id"]
    assert mcp.request("initialize")["result"]["instructions"] == greeting

    new = mcp.dispatch("kimi", key="after-removal")
    assert {
        "candidate": "kimi" in candidates,
        "dispatchable": observed["dispatchable"],
        "inventory_reason": observed.get("reason"),
        "preflight": (new.get("code"), new.get("reason"), new.get("this_call_may_have_sent")),
        "new_key": db_read(lab, "SELECT request_key FROM operation WHERE request_key='after-removal'"),
    } == {
        "candidate": False,
        "dispatchable": False,
        "inventory_reason": "program_missing",
        "preflight": ("provider_unavailable", "program_missing", False),
        "new_key": [],
    }
    [missing] = observed["programs"]
    [refreshed] = local["programs"]
    assert missing["probe"] == refreshed["probe"] == "missing"
    assert missing["version"] is refreshed["version"] is None
    assert missing["observed_at"] >= refreshed["observed_at"]
    assert missing["source"] in {"cli_probe", "version_refresh"}
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert not lab.peers.events("kimi", connection=2)

    retired.rename(program)
    programs.probe(lab)
    assert "kimi" in available(mcp) and entry(inventory(mcp), "kimi")["dispatchable"]
    plan_acp(lab, "kimi", "offline prompt", connection=2)
    recovered = accepted(mcp.dispatch("kimi", key="after-removal"), "kimi")
    settled(mcp, recovered["task_id"])


def test_last_success_uses_only_the_service_route(lab, programs):
    programs.probe(lab)
    first = programs.service(lab)
    steps = successful_plan(lab, text="ready")
    steps[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    lab.peers.plan("codex", steps)
    args = {"provider": "codex", "workspace": str(lab.workspace), "instruction": "Catalog proof fixture",
            "request_key": "inventory-proof"}
    receipt = accepted(first.call("dispatch", **args), "codex")
    eventually(lambda: first.call("status", task_id=receipt["task_id"]),
               lambda view: view.get("final") and view.get("business_outcome") == "succeeded")
    first_entry = entry(inventory(first), "codex")
    good = first_entry["last_success_at"]
    assert good["value"] == good["observed_at"] and good["source"] == "bound_native"
    assert good["observed_at"]

    same_route = programs.service(lab)
    assert same_route.call("dispatch", **args)["replayed"]
    other_entry = entry(inventory(same_route), "codex")
    assert other_entry["entry_id"] == first_entry["entry_id"]
    assert other_entry["last_success_at"]["value"] == "unknown"
    assert same_route.close() == 0
    home = lab.home / "other-codex"
    home.mkdir()
    overrides = {"CODEX_HOME": str(home)}
    programs.probe(lab, overrides=overrides)
    second = programs.service(lab, overrides=overrides)
    assert entry(inventory(second), "codex")["last_success_at"]["value"] == "unknown"
    assert entry(inventory(first), "codex")["last_success_at"] == good


def test_unseparated_text_does_not_count_as_route_success(lab, programs):
    programs.probe(lab)
    first = programs.service(lab)
    session = "kimi-completion-without-final-message"
    lab.peers.plan("kimi", [*startup_steps("kimi", lab.workspace, session_id=session),
                           prompt(session, "answerless"), native_result("answerless", stopReason="end_turn")])
    receipt = accepted(first.dispatch("kimi", instruction="offline reply"), "kimi")
    head = settled(first, receipt["task_id"])
    assert head["business_outcome"] != "succeeded"
    assert entry(inventory(first), "kimi")["last_success_at"]["value"] == "unknown"

    with open_state(lab.root) as state, state.write() as tx:
        tx._db.execute("UPDATE operation SET business='succeeded' WHERE operation_id=?", (receipt["operation_id"],))
    assert entry(inventory(first), "kimi")["last_success_at"]["value"] == "unknown"
    local = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    assert entry(local, "kimi")["last_success_at"]["value"] == "unknown"


def test_kimi_home_is_not_taken_from_legacy_environment(lab, programs):
    obsolete = lab.home / "obsolete-kimi-home"
    overrides = {"KIMI_HOME": str(obsolete), "KIMI_CODE_HOME": ""}
    programs.probe(lab, overrides=overrides)
    mcp = programs.service(lab, overrides=overrides)
    assert "KIMI_HOME" in json.dumps(mcp.call("info"))
    local = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    assert entry(local, "kimi")["home"] == str(lab.home / ".kimi-code")
    assert str(obsolete) not in json.dumps(inventory(mcp)["entries"])


def test_kimi_task_keeps_saved_home_after_cold_followup(lab, programs):
    original_home = programs.original_home
    first_mcp = programs.service(lab)
    session = plan_acp(lab, "kimi", "original home input", answer="original home answer")
    first = accepted(first_mcp.dispatch("kimi", instruction="original home input"), "kimi")
    original = settled(first_mcp, first["task_id"])
    assert first_mcp.close() == 0

    changed_home = lab.home / "other-kimi-home"
    changed_home.mkdir()
    candidate = programs.service(lab, overrides={"KIMI_CODE_HOME": str(changed_home)})
    assert pages(candidate, "result", task_id=first["task_id"], turn_id=original["turn_id"])[1] == "original home answer"
    plan_acp(lab, "kimi", "new input on original home", answer="continued", connection=2,
             session=session, resume=True)
    follow = accepted(candidate.call("followup", task_id=first["task_id"], request_key="keep-home",
                                     instruction="new input on original home"), "kimi")
    latest = settled(candidate, first["task_id"])
    assert latest["operation_id"] == follow["operation_id"]
    assert pages(candidate, "result", task_id=first["task_id"], turn_id=latest["turn_id"])[1] == "continued"
    spawned = [row for row in programs.calls() if row["program"] == "kimi" and row["argv"] == ["acp"]]
    assert len(spawned) == 2 and spawned[-1]["fixture_home"] == str(original_home)

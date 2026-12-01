"""Exercise the collector and maintenance through the installed command."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
import tarfile

import pytest

from contract.mcp_cases import accepted, chunk, details, native_result, native_session, prompt, settled
from contract.test_maintenance import new_backup, success
from contract.test_usage import claude_reply, dsh_wire, jsonl, usage_rows, wait_for_native_usage
from peers.control import startup_steps


def _settled_dsh(lab, *, version=4, collect_after_retirement=False):
    session = native_session("dsh")
    instruction = "Produce one isolated settlement."
    workspace = lab.workspace.resolve()
    home = Path(lab.env["DSH_HOME"])
    ledger = home / "sessions" / ("-" + str(workspace).replace("/", "-") + "--") / session / "session.v4.jsonl"
    payload = lab.directory / "native-settlement.jsonl"
    records = dsh_wire(session=session, prompt=instruction)
    records[0]["version"] = version
    payload.write_bytes(jsonl(records))
    peer_dir = Path(__file__).resolve().parents[1] / "peers"
    binary = lab.directory / "dsh-with-settlement"
    binary.write_text(f"""#!{sys.executable}
import os
from pathlib import Path
import sys

sys.path.insert(0, os.environ["USAGE_TEST_PEER_DIR"])
import peer

class SettlingPeer(peer.Peer):
    def record(self, event, **fields):
        if event == "mark" and fields["name"] == "write-settlement":
            log = Path(os.environ["USAGE_TEST_OUTPUT"])
            log.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            with log.open("wb") as stream:
                stream.write(Path(os.environ["USAGE_TEST_SOURCE"]).read_bytes())
                stream.flush()
                os.fsync(stream.fileno())
        super().record(event, **fields)

peer.Peer = SettlingPeer
raise SystemExit(peer.main("dsh"))
""", encoding="utf-8")
    binary.chmod(0o700)
    lab.peers.plan("dsh", startup_steps("dsh", workspace, session_id=session) + [
        prompt(session, "observed", instruction),
        {"mark": "write-settlement"},
        chunk("dsh", session, "settled"),
        native_result("observed", stopReason="end_turn"),
    ])
    assert not ledger.exists()
    environment = {
        "USAGE_TEST_PEER_DIR": str(peer_dir),
        "USAGE_TEST_SOURCE": str(payload),
        "USAGE_TEST_OUTPUT": str(ledger),
    }
    if collect_after_retirement:
        hooks = lab.directory / "collect-after-retirement"
        hooks.mkdir()
        (hooks / "sitecustomize.py").write_text("""
from chancery.usage.collector import Collector

scan_once = Collector.scan_once

def scan_retired(self):
    with self.state.read() as db:
        retired = db.execute("SELECT 1 FROM v026_retirement WHERE state='closed'").fetchone()
    if retired:
        scan_once(self)

Collector.scan_once = scan_retired
""", encoding="utf-8")
        environment["PYTHONPATH"] = str(hooks)
    mcp = lab.serve("--dsh-binary", str(binary), env=environment)
    receipt = accepted(mcp.dispatch("dsh", instruction=instruction), "dsh")
    head = settled(mcp, receipt["task_id"])
    assert ledger.read_bytes() == payload.read_bytes()
    row, = wait_for_native_usage(lab, "dsh-v4", 1)
    assert (row["task_id"], row["operation_id"], row["turn_id"], row["state"]) == (
        receipt["task_id"], receipt["operation_id"], head["turn_id"], "settled",
    )
    return mcp, row, ledger


def test_installed_serve_collects_peer_settlement_and_reports_original_turn(lab):
    mcp, receipt, _ = _settled_dsh(lab, version=17)
    reply = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", receipt["task_id"])
    assert reply.returncode == 0, reply.stderr
    report = json.loads(reply.stdout)
    assert report["mode"] == "ledger"
    assert report["totals"]["reported_settled_tokens"] == report["totals"]["total_tokens"] == 5621
    [record] = report["records"]
    assert record["native_format_version"] == 17
    [turn] = details(mcp, receipt["task_id"], "usage", turn_id=receipt["turn_id"])["turns"]
    assert turn["native_format_version"] == 17 and turn["total_tokens"] == 5621
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


def _retained_dsh_references(store, identity):
    database = sqlite3.connect((store / "state.sqlite3").as_uri() + "?mode=ro", uri=True)
    with closing(database) as db:
        (binding,), = db.execute(
            "SELECT evidence_json FROM usage_turn_binding WHERE task_id=? AND operation_id=? AND turn_id=?",
            identity,
        ).fetchall()
        settlements = {
            path: json.loads(locator) | {"sha256": digest}
            for path, locator, digest in db.execute(
                "SELECT file_rel, locator_json, body_sha256 FROM usage_evidence "
                "JOIN usage_record USING(usage_id) WHERE task_id=? AND operation_id=? AND turn_id=?",
                identity,
            )
        }
    return json.loads(binding)["native"], settlements


def test_state_maintenance_preserves_dsh_turn_binding_original_bytes(lab):
    mcp, receipt, ledger = _settled_dsh(lab, collect_after_retirement=True)
    assert mcp.close() == 0
    identity = tuple(receipt[key] for key in ("task_id", "operation_id", "turn_id"))
    store = lab.root / "store"
    binding, settlements = _retained_dsh_references(store, identity)
    bindings = {ref["file_rel"]: ref for ref in binding}
    assert settlements and bindings.keys() - settlements.keys()
    expected = {}
    original = ledger.read_bytes()
    for path, ref in (settlements | bindings).items():
        begin = ref["byte_offset"]
        body = original[begin:begin + ref["byte_length"]]
        assert body and sha256(body).hexdigest() == ref["sha256"]
        assert (store / path).read_bytes() == body
        expected[path] = body
    ledger.unlink()

    compact, compact_archive = new_backup(lab, "compact", lab.directory / "backups")
    assert compact["status"] == "compacted"
    assert _retained_dsh_references(store, identity) == (binding, settlements)
    assert {path: (store / path).read_bytes() for path in expected} == expected
    backup, archive = new_backup(lab, "backup", lab.directory / "backups")
    assert backup["status"] == "backed_up"
    for source in (compact_archive, archive):
        with tarfile.open(source, "r:gz") as contents:
            assert {path: contents.extractfile(path).read() for path in expected} == expected

    restored = lab.directory / "cold-restore"
    reply = lab.cli("state", "restore", "--state-dir", restored, "--backup", archive)
    assert success(reply)["status"] == "restored"
    restored_store = restored / "store"
    assert _retained_dsh_references(restored_store, identity) == (binding, settlements)
    assert {path: (restored_store / path).read_bytes() for path in expected} == expected
    report = success(lab.cli("usage", "report", "--state-dir", restored, "--task-id", identity[0]))
    assert report["totals"]["total_tokens"] == 5621


@pytest.mark.parametrize("command", ("backup", "recover"))
def test_state_maintenance_cleans_interrupted_usage_seal_only_under_exclusive_lock(lab, command):
    source = lab.directory / "caller-log.jsonl"
    source.write_bytes(jsonl([claude_reply("interrupted-seal")]))
    faults = lab.directory / "seal-faults"
    faults.mkdir()
    (faults / "sitecustomize.py").write_text(
        """
import os
from pathlib import Path

link = os.link
def stop_after_publication(source, target, *args, **kwargs):
    link(source, target, *args, **kwargs)
    if Path(source).name.startswith(".usage-"):
        os._exit(93)

os.link = stop_after_publication
""",
        encoding="utf-8",
    )
    interrupted = lab.cli(
        "usage", "import", "--state-dir", lab.root, "--claude-session", source,
        env={"PYTHONPATH": str(faults)},
    )
    assert interrupted.returncode == 93, (interrupted.stdout, interrupted.stderr)
    assert usage_rows(lab, "claude-jsonl") == []
    evidence = lab.root / "store" / "usage" / "evidence"
    pending, = evidence.glob(".usage-*")
    published, = evidence.glob("*.bin")
    assert published.samefile(pending)

    reader = lab.serve()
    blocked = lab.cli("state", command, "--state-dir", lab.root)
    assert blocked.returncode != 0 and "in use" in blocked.stderr
    assert pending.exists()
    assert reader.close() == 0

    if command == "recover":
        assert success(lab.cli("state", command, "--state-dir", lab.root))["status"] == "no_interrupted_maintenance"
        assert not pending.exists()
    _, archive = new_backup(lab, "backup", lab.directory / "backups")
    assert not pending.exists()
    assert published.read_bytes() == source.read_bytes()
    with tarfile.open(archive, "r:gz") as contents:
        assert published.relative_to(lab.root / "store").as_posix() not in contents.getnames()

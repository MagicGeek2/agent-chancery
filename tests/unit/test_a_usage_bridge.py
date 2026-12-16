"""Exercise the collector and maintenance through the installed command."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys

from contract.mcp_cases import accepted, chunk, details, eventually, native_result, native_session, prompt
from contract.test_maintenance import new_backup, success
from contract.test_usage import dsh_wire, jsonl, source_proof, usage_rows, verify_ranges, wait_for_native_usage
from peers.control import startup_steps


def _settled_dsh(lab, *, version=4):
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
    mcp = lab.serve("--dsh-binary", str(binary), env=environment)
    receipt = accepted(mcp.dispatch("dsh", instruction=instruction), "dsh")
    head = eventually(lambda: mcp.call("wait", task_id=receipt["task_id"], seconds=0.1),
                      lambda result: result.get("prompt_terminal") is True)
    assert head["stop_reason"] == "end_turn"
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
    turn = details(mcp, receipt["task_id"], "usage", turn_id=receipt["turn_id"])
    assert turn["parts"]["total_tokens"] == 5621
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


def _source_pointer(root, identity):
    database = (root / "store" / "state.sqlite3").as_uri()
    with closing(sqlite3.connect(database + "?mode=ro", uri=True)) as db:
        (raw,), = db.execute("""
            SELECT b.transcript FROM turn b JOIN operation o ON o.id=b.op JOIN task t ON t.id=o.task
            WHERE t.task_id=? AND o.operation_id=? AND b.turn_id=?
        """, identity).fetchall()
    return json.loads(raw)


def test_state_maintenance_preserves_dsh_turn_source_proof(lab):
    mcp, receipt, ledger = _settled_dsh(lab)
    assert mcp.close() == 0
    identity = tuple(receipt[key] for key in ("task_id", "operation_id", "turn_id"))
    source = _source_pointer(lab.root, identity)
    assert source["source_refs"]
    proof = source_proof(receipt)
    verify_ranges(proof, ledger.read_bytes())

    compact, _ = new_backup(lab, "compact", lab.directory / "backups")
    assert compact["status"] == "compacted"
    assert _source_pointer(lab.root, identity) == source
    assert source_proof(usage_rows(lab, "dsh-v4")[0]) == proof

    backup, archive = new_backup(lab, "backup", lab.directory / "backups")
    assert backup["status"] == "backed_up"
    restored = lab.directory / "cold-restore"
    reply = lab.cli("state", "restore", "--state-dir", restored, "--backup", archive)
    assert success(reply)["status"] == "restored"
    assert _source_pointer(restored, identity) == source
    report = success(lab.cli("usage", "report", "--state-dir", restored, "--task-id", identity[0]))
    assert report["totals"]["total_tokens"] == 5621
    [record] = report["records"]
    assert record["source_refs"] == [proof]

"""Read old and compacted Codex cuts through the same public result surfaces."""

from contextlib import closing
from hashlib import sha256
import json
from signal import SIGKILL
import sqlite3

import pytest

from chancery.common import dumps
from chancery.state import State
from chancery.state.codex_extension import PACKED_VERSION, VERSION, evidence_ref
from chancery.state.codex_payload import decode_payload, record_ref
from chancery.state.codex_records import LEGACY_DDL, insert_record
from chancery.state.transcript import transcript
from contract.mcp_cases import accepted, db_read, details, pages
from contract.test_maintenance import new_backup, state, success
from peers.codex_frames import THREAD_ID, TURN_ID, agent_message_steps, frame, history_steps, turn_steps
from tests.fixtures.state_programs import use_command, v027_command
from unit.codex_service_cases import child_probe, delivered_answer, final_item, finish_turn, opening, report_usage, serve_codex
from unit.test_codex_extension import add_codex_task


def receipt_snapshot(database):
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = {}
        for row in db.execute("SELECT * FROM codex_evidence ORDER BY event_id"):
            payload = decode_payload(db, row)
            assert len(payload) == row["bytes"] and sha256(payload).hexdigest() == row["sha256"]
            raw = json.loads(payload)
            if ref := raw.get("native_record_ref"):
                assert record_ref(db, ref["event_id"]) == ref
            rows[row["event_id"]] = (
                row["task_id"], row["operation_id"], row["turn_id"], row["connection_id"], row["owner_epoch"],
                row["action_id"], row["attempt_no"], row["recorded_at"], row["kind"], row["event_sha256"],
                raw.get("receive_seq"), row["bytes"], row["sha256"], payload,
            )
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        return rows


def use_old_inline_layout(database):
    """Materialize the original bytes as the v0.2.7 writer would have."""
    with closing(sqlite3.connect(database)) as db:
        with db:
            db.execute("""
                UPDATE codex_evidence_record AS old
                SET payload=(SELECT payload FROM codex_evidence WHERE event_id=old.event_id),
                    body_id=NULL,page_prefix=NULL,page_suffix=NULL,packed=NULL,pack_kind=NULL,template_id=NULL
                WHERE pack_kind=5 AND page_prefix=X''
            """)
            db.execute("""
                DELETE FROM codex_history_chunk WHERE body_id NOT IN (
                    SELECT body_id FROM codex_evidence_record WHERE body_id IS NOT NULL
                    UNION SELECT template_id FROM codex_evidence_record WHERE template_id IS NOT NULL
                )
            """)
            db.execute("DELETE FROM codex_history_body WHERE body_id NOT IN (SELECT body_id FROM codex_history_chunk)")
            db.execute("DROP VIEW codex_evidence")
            db.execute(LEGACY_DDL[LEGACY_DDL.index("CREATE VIEW codex_evidence"):])
            db.execute("UPDATE codex_extension SET version=?", (PACKED_VERSION,))
        db.execute("VACUUM")


def test_old_inline_compact_and_restore_preserve_original_receipts_and_public_eof(lab, tmp_path):
    pieces = [" 雪\t\\\"\n" if index % 7 == 0 else f"{index:04d}" for index in range(1920)]
    answer = "".join(pieces)
    start, _, _, completed = agent_message_steps(text=answer, item_id="final-stream")
    deltas = [{"send": {"method": "item/agentMessage/delta",
                        "params": {"threadId": THREAD_ID, "turnId": TURN_ID, "itemId": "final-stream", "delta": piece}}}
              for piece in pieces]
    progress = agent_message_steps(text="The quoted source is ready.", phase="commentary")
    usage = {"send": frame("usage-first-final")}
    noisy = {"send": {"method": "account/rateLimits/updated", "params": {"some_future_field": "do-not-archive"}}}
    auth = {"send": {"method": "account/updated", "params": {"email": "do-not-archive"}}}
    item = final_item(answer)
    item["id"] = "final-stream"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), noisy, auth, *progress, start, *deltas, completed,
        *history_steps(lab.workspace, items={TURN_ID: [[item]]}), usage, usage, usage,
        {"send": frame("thread-idle")}, {"send": frame("turn-completed")},
    ])
    mcp = serve_codex(lab)
    args = accepted(mcp.dispatch("codex"), "codex")
    head = delivered_answer(mcp, args, answer)
    binding = {"task_id": head["task_id"], "turn_id": head["turn_id"]}

    def read_public(reader):
        first, body = pages(reader, "result", limit=1023, **binding)
        assert first["final"] and body == answer
        transcript = details(reader, binding["task_id"], "transcript", turn_id=binding["turn_id"], limit=257)
        assert any(entry.get("latest_commentary") == "The quoted source is ready." for entry in transcript["entries"])
        assert transcript["entries"][-1] == {"kind": "agent_text", "text": answer}
        return transcript, first["snapshot_sha256"]

    public = read_public(mcp)
    assert mcp.close() == 0
    capabilities = lab.peers.received("codex", method="initialize")[0]["params"]["capabilities"]
    assert capabilities == {"experimentalApi": True, "optOutNotificationMethods": ["account/rateLimits/updated"]}
    account_records = db_read(lab, """
        SELECT json_extract(payload,'$.frame') FROM codex_evidence
        WHERE kind='native_record' AND json_extract(payload,'$.method') LIKE 'account/%' ORDER BY event_id
    """)
    assert [json.loads(row[0]) for row in account_records] == [
        {"method": name, "payloadOmitted": True} for name in ("account/rateLimits/updated", "account/updated")
    ]
    usage_records = db_read(lab, """
        SELECT e.event_id,r.body_id,json_extract(e.payload,'$.receive_seq')
        FROM codex_evidence e JOIN codex_evidence_record r USING(event_id)
        WHERE e.kind='native_record' AND json_extract(e.payload,'$.method')='thread/tokenUsage/updated'
        ORDER BY e.event_id
    """)
    ids, bodies, sequences = zip(*usage_records)
    assert len(set(ids)) == len(set(sequences)) == 3 and len(set(bodies)) == 1 and bodies[0] is not None
    database = lab.root / "store/state.sqlite3"
    with closing(sqlite3.connect(database)) as db, db:
        # Leave an inline occurrence between two packed updates of the same
        # counters so settlement must read both encodings in one turn.
        (payload,) = db.execute("SELECT payload FROM codex_evidence WHERE event_id=?", (ids[1],)).fetchone()
        db.execute("""
            UPDATE codex_evidence_record SET payload=?,body_id=NULL,page_prefix=NULL,packed=NULL,
              pack_kind=NULL,template_id=NULL WHERE event_id=?
        """, (payload, ids[1]))
    [usage_before] = report_usage(lab, binding["task_id"])["records"]
    assert usage_before["state"] == "settled" and usage_before["total_tokens"] == 41627

    original = receipt_snapshot(database)
    use_old_inline_layout(database)
    assert receipt_snapshot(database) == original
    assert db_read(lab, "SELECT version FROM codex_extension") == [(PACKED_VERSION,)]
    old_size = database.stat().st_size
    report, archive = new_backup(lab, "compact", tmp_path / "backups")
    recoding = report["codex_evidence_reencoding"]
    assert recoding["records_reencoded"] >= len(pieces) + 3
    assert recoding["public_transcripts_verified"] == 1
    assert recoding["estimated_payload_bytes_reclaimed"] > recoding["original_inline_bytes"] * .65
    assert report["space"]["database_bytes_before"] == old_size
    assert report["space"]["database_bytes_after"] == database.stat().st_size < old_size * .65
    assert report["space"]["temporary"]["backup_allocated_bytes"] > 0
    assert receipt_snapshot(database) == original
    assert db_read(lab, "SELECT version FROM codex_extension") == [(VERSION,)]
    assert db_read(lab, """
        SELECT count(*) FROM codex_evidence_record r JOIN codex_evidence e USING(event_id)
        WHERE r.payload IS NULL AND json_extract(e.payload,'$.direction')='out'
          AND json_extract(e.payload,'$.method')='thread/items/list'
    """)[0][0] >= 1
    reader = serve_codex(lab)
    assert read_public(reader) == public
    assert reader.close() == 0
    [usage_after] = report_usage(lab, binding["task_id"])["records"]
    assert usage_after == usage_before

    success(state(lab, "restore", "--backup", archive, "--backup-dir", tmp_path / "restore-backups"))
    assert db_read(lab, "SELECT version FROM codex_extension") == [(PACKED_VERSION,)]
    assert receipt_snapshot(database) == original
    reader = serve_codex(lab)
    assert read_public(reader) == public
    assert reader.close() == 0
    assert db_read(lab, "SELECT version FROM codex_extension") == [(PACKED_VERSION,)]


def test_v027_reader_and_writer_reopen_after_current_v2_batches_and_after_rollback(lab, tmp_path, v027_command):
    with use_command(lab, v027_command):
        bootstrap = lab.cli("serve", "--state-dir", lab.root, input="")
    assert bootstrap.returncode == 0, bootstrap.stderr
    schema = "SELECT sql FROM sqlite_schema WHERE name='codex_evidence'"
    old_view = db_read(lab, schema)
    assert db_read(lab, "SELECT version FROM codex_extension") == [(PACKED_VERSION,)]

    batched = lab.directory / "committed-batches"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.codex_controller import CodexController

        prepare = CodexController.prepare_delta_commit

        def witness(self, evidence):
            commit = prepare(self, evidence)

            def apply():
                refs = commit()
                with Path({str(batched)!r}).open("a") as log:
                    print(len(refs), file=log)
                return refs

            return apply

        CodexController.prepare_delta_commit = witness
    """)
    answer = "雪 and symbols \t\"\n" * 120
    method = "item/agentMessage/delta"
    deltas = [{"send": {"method": method, "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "itemId": "rolling-delta", "delta": str(index),
    }}} for index in range(1600)]
    start = agent_message_steps(text="stream", item_id="rolling-delta", phase="commentary")[0]
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), start, *deltas, *finish_turn(lab, answer)])
    candidate = serve_codex(lab, env=env)
    head = delivered_answer(candidate, accepted(candidate.dispatch("codex"), "codex"), answer)
    binding = {"task_id": head["task_id"], "turn_id": head["turn_id"]}
    public = details(candidate, binding["task_id"], "transcript", turn_id=binding["turn_id"], limit=97)
    assert candidate.close() == 0
    assert sum(map(int, batched.read_text().splitlines())) > 1000
    assert db_read(lab, schema) == old_view
    assert db_read(lab, "SELECT version FROM codex_extension") == [(PACKED_VERSION,)]
    assert db_read(lab, "SELECT count(*) FROM codex_evidence_record WHERE pack_kind=5 AND page_prefix=X''") == [(0,)]
    assert db_read(lab, "SELECT count(*) FROM codex_evidence_record WHERE pack_kind IN (1,2,3,4)")[0][0] > 0
    assert lab.peers.received("codex", method="initialize")[0]["params"]["capabilities"][
        "optOutNotificationMethods"
    ] == ["account/rateLimits/updated"]

    with use_command(lab, v027_command):
        old_reader = serve_codex(lab)
        assert pages(old_reader, "result", limit=193, **binding)[1] == answer
        assert old_reader.close() == 0

        thread = THREAD_ID[:-1] + "9"
        old_answer = "Written by the archived v0.2.7 executable."
        lab.peers.plan("codex", [
            *opening(lab, thread_id=thread), *turn_steps(thread_id=thread), *finish_turn(lab, old_answer, thread_id=thread),
        ], connection=2)
        old_writer = serve_codex(lab)
        older = delivered_answer(old_writer, accepted(old_writer.dispatch("codex", key="old-writer"), "codex"), old_answer)
        assert pages(old_writer, "result", limit=193, **binding)[1] == answer
        assert old_writer.close() == 0

    database = lab.root / "store/state.sqlite3"
    original = receipt_snapshot(database)
    assert any(row[0] == older["task_id"] for row in original.values())
    report, archive = new_backup(lab, "compact", tmp_path / "backups")
    assert report["codex_evidence_reencoding"]["records_reencoded"] >= len(deltas)
    assert report["space"]["database_bytes_after"] < report["space"]["database_bytes_before"] * .7
    assert db_read(lab, "SELECT version FROM codex_extension") == [(VERSION,)]
    assert receipt_snapshot(database) == original
    reader = serve_codex(lab)
    assert details(reader, binding["task_id"], "transcript", turn_id=binding["turn_id"], limit=97) == public
    assert reader.close() == 0

    restored = tmp_path / "old-root"
    with use_command(lab, v027_command):
        success(lab.cli("state", "restore", "--state-dir", restored, "--backup", archive))
        reader = serve_codex(lab, root=restored)
        assert pages(reader, "result", limit=193, **binding)[1] == answer
        assert pages(reader, "result", task_id=older["task_id"], turn_id=older["turn_id"])[1] == old_answer
        assert reader.close() == 0
    rolled_back = restored / "store/state.sqlite3"
    assert receipt_snapshot(rolled_back) == original
    with closing(sqlite3.connect(rolled_back)) as db:
        assert db.execute("SELECT version FROM codex_extension").fetchall() == [(PACKED_VERSION,)]
        assert db.execute(schema).fetchall() == old_view


def seed_reencoding_turns(root, *, kind="answer", cross_turn=False):
    answer = "Long answer with no live templates. " * 300
    with closing(State(root)) as opened:
        add_codex_task(opened, "two-turns")
        with opened.write() as db:
            db.execute("INSERT INTO codex_connection VALUES ('shared','two-turns',3,'offline')")
            refs = []
            for number in (1, 2):
                op, turn = f"op-{number}", f"turn-{number}"
                db.execute("""
                    INSERT INTO codex_operation(operation_id,task_id,provider,kind,request_key,fingerprint,prompt_text,
                       prompt_sha256,accepted_at,outcome_json)
                    VALUES(?,'two-turns','codex','dispatch',?,'fp','','','offline','{}')
                """, (op, op))
                body = answer if number == 1 and kind == "answer" else ""
                db.execute("""
                    INSERT INTO codex_task_turn(turn_id,task_id,operation_id,client_user_message_id,connection_id,
                        session_prompt_seq,native_binding_json,outcome_json,answer_characters,answer_sha256)
                    VALUES(?,'two-turns',?,?,'shared',?,'{}','{}',?,?)
                """, (turn, op, turn, number, len(body), sha256(body.encode()).hexdigest()))
                if body:
                    db.execute("INSERT INTO codex_answer_chunk VALUES(?,0,?,?)", (turn, len(body), body))
                method = "thread/items/read" if kind == "answer" else "thread/turns/list"
                payload = dumps({"method": method, "direction": "in" if kind == "answer" else "out", "rpc": number},
                                sort_keys=True).encode()
                digest = sha256(payload).hexdigest()
                scope = ("two-turns", op, turn, "shared", 3, None, None)
                event_id = insert_record(db, scope, "native_event", "native_record", "offline",
                                         payload, len(payload), digest, digest)
                refs.append(evidence_ref(db.execute("SELECT * FROM codex_evidence WHERE event_id=?", (event_id,)).fetchone()))
            source = refs[1 if cross_turn else 0]
            if kind == "answer":
                event = {"text": answer, "method": "thread/items/read", "native_record_ref": source}
            else:
                event = {"method": "thread/turns/list", "scan_ref": source, "page_count": 1, "proof_version": 1}
            payload = dumps(event, sort_keys=True).encode()
            digest = sha256(payload).hexdigest()
            event_id = insert_record(db, ("two-turns", "op-1", "turn-1", "shared", 3, None, None), "observer",
                                     kind, "offline", payload, len(payload), digest, digest)
    return event_id


@pytest.mark.parametrize("kind", ("answer", "history_scan"))
@pytest.mark.parametrize("cross_turn", (False, True), ids=("same-turn", "cross-turn"))
def test_compact_verifies_turns_reencoded_without_sql_templates(lab, tmp_path, kind, cross_turn):
    event_id = seed_reencoding_turns(lab.root, kind=kind, cross_turn=cross_turn)
    database = lab.root / "store/state.sqlite3"
    task = {"task_id": "two-turns", "provider": "codex"}

    def public():
        with closing(State(lab.root)) as opened, opened.read() as db:
            turn = db.execute("SELECT * FROM codex_task_turn WHERE turn_id='turn-1'").fetchone()
            return transcript(db, opened.store, task, turn)

    original = receipt_snapshot(database)
    before = public()
    result = state(lab, "compact", "--backup-dir", tmp_path / "backups")
    if cross_turn:
        assert result.returncode != 0
        assert f"Unresolvable Codex evidence reference at event {event_id}" in result.stderr
    else:
        reencoding = success(result)["codex_evidence_reencoding"]
        assert reencoding["records_reencoded"] == reencoding["public_transcripts_verified"] == 1
        [(codec, prefix)] = db_read(lab, "SELECT pack_kind,page_prefix FROM codex_evidence WHERE event_id=?", (event_id,))
        assert codec in (1, 2, 3, 4) and prefix != b""
    assert public() == before
    assert receipt_snapshot(database) == original


def test_recover_discards_a_stage_killed_during_codex_reencoding(lab, tmp_path):
    seed_reencoding_turns(lab.root)
    database = lab.root / "store/state.sqlite3"
    use_old_inline_layout(database)
    original = receipt_snapshot(database)
    epoch = db_read(lab, "SELECT install_epoch FROM state_meta")
    backups = tmp_path / "backups"
    interrupted = state(lab, "compact", "--backup-dir", backups, env=child_probe(lab, """
        import os
        import signal
        from chancery.state import generation

        store_page = generation.store_page

        def kill_mid_write(db, page):
            store_page(db, page)
            assert db.in_transaction
            os.kill(os.getpid(), signal.SIGKILL)

        generation.store_page = kill_mid_write
    """))
    assert interrupted.returncode == -SIGKILL, interrupted.stderr
    marker_path = lab.root / "maintenance.json"
    marker = json.loads(marker_path.read_bytes())
    assert marker["phase"] == "staging"
    staged = lab.root / f".maintenance-{marker['token']}.new"
    assert (staged / "state.sqlite3").is_file()
    [archive] = backups.iterdir()
    success(state(lab, "verify", "--backup", archive))
    assert success(state(lab, "recover"))["status"] == "original_state_retained"
    assert not marker_path.exists() and not staged.exists()
    assert not list(lab.root.glob(".maintenance-*"))
    assert db_read(lab, "SELECT install_epoch FROM state_meta") == epoch
    assert db_read(lab, "SELECT version FROM codex_extension") == [(PACKED_VERSION,)]
    assert receipt_snapshot(database) == original

"""Durable scheduling for missing answers after a bound Codex terminal."""

from datetime import UTC, datetime
from math import inf
from time import time


FIRST_DELAY = 0.5
MAX_DELAY = 30.0
# The schema-3 aggregate found a maximum of 3.895 s from terminal to
# first verified final. The minimum approved window exceeds that plus 5 min.
BACKGROUND_SECONDS = 30 * 60

DDL = """
CREATE TABLE codex_answer_observation (
  task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  revision INTEGER REFERENCES codex_evidence(event_id),
  expires_at REAL NOT NULL, next_at REAL NOT NULL, last_probe_at REAL, ended_at REAL,
  delay REAL NOT NULL CHECK(delay BETWEEN 0.5 AND 30),
  probe_epoch INTEGER,
  PRIMARY KEY(task_id,operation_id,turn_id),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES codex_task_turn(task_id,operation_id,turn_id)
);
"""


def _identity(turn):
    return tuple(turn[key] for key in ("task_id", "operation_id", "turn_id"))


def observation(db, turn):
    return db.execute("""
        SELECT * FROM codex_answer_observation WHERE (task_id,operation_id,turn_id)=(?,?,?)
    """, _identity(turn)).fetchone()


def _deadline(turn, now):
    return min(now, datetime.fromisoformat(turn["terminal_at"]).timestamp()) + BACKGROUND_SECONDS


def delay_until_due(db, turn, now, *, public=False):
    saved = observation(db, turn)
    if saved is None:
        return 0.0
    if saved["ended_at"] is not None:
        return max(0.0, saved["next_at"] - now) if public else inf
    # A background wake at the boundary records why automatic checks ended.
    return max(0.0, min(saved["next_at"], saved["expires_at"]) - now)


def expiry_due(db, turn, now):
    saved = observation(db, turn)
    if saved is None:
        return now >= _deadline(turn, now)
    return saved["ended_at"] is None and now >= saved["expires_at"]


def steer_delay(db, turn, now):
    saved = observation(db, turn)
    if saved is None or saved["last_probe_at"] is None:
        return 0.0
    return max(0.0, saved["last_probe_at"] + MAX_DELAY - now)


def begin_steer_probe(db, turn, now, epoch):
    # A terminal steer can still need evidence when there is no answer debt.
    # Count those reads on the same turn so public calls cannot multiply them.
    delay = steer_delay(db, turn, now)
    if delay > 0:
        return delay
    db.execute("""
        INSERT INTO codex_answer_observation VALUES(?,?,?,?,?,?,?,NULL,?,?)
        ON CONFLICT(task_id,operation_id,turn_id) DO UPDATE SET
          next_at=excluded.next_at, last_probe_at=excluded.last_probe_at, probe_epoch=excluded.probe_epoch
    """, (*_identity(turn), turn["terminal_seq"], _deadline(turn, now), now + MAX_DELAY, now, FIRST_DELAY, epoch))
    return 0.0


def begin_probe(db, turn, now, epoch, *, public=False):
    """Reserve a single read attempt while the caller holds the task owner lock."""
    saved = observation(db, turn)
    if saved is None:
        expires = _deadline(turn, now)
        retry_after = None
        delay = FIRST_DELAY
        ended = None
    else:
        if saved["probe_epoch"] == epoch:
            return FIRST_DELAY, False
        expires, retry_after, delay, ended = (
            saved["expires_at"], saved["last_probe_at"], saved["delay"], saved["ended_at"],
        )
    late = ended is not None or now >= expires
    if late:
        due = retry_after + MAX_DELAY if retry_after is not None else now
        allowed = public and due <= now
        if ended is None:
            ended = now
        if allowed:
            due = now + MAX_DELAY
    else:
        due = saved["next_at"] if saved is not None else now
        allowed = due <= now
        if allowed:
            due = now + delay
            delay = min(MAX_DELAY, delay * 2)
    if allowed or saved is None or ended != saved["ended_at"]:
        # A stop proved by original process exit has no app-server receipt.
        db.execute("""
            INSERT INTO codex_answer_observation VALUES(?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(task_id,operation_id,turn_id) DO UPDATE SET
              next_at=excluded.next_at, last_probe_at=excluded.last_probe_at,
              ended_at=excluded.ended_at, delay=excluded.delay, probe_epoch=excluded.probe_epoch
        """, (*_identity(turn), saved["revision"] if saved is not None else turn["terminal_seq"],
              expires, due, now if allowed else retry_after, ended, delay, epoch if allowed else None))
    wait = (0.0 if allowed else inf if late and not public else max(0.0, due - now))
    return wait, ended is not None and (saved is None or saved["ended_at"] is None)


def wake(db, turn, event_id, now):
    db.execute("""
        INSERT INTO codex_answer_observation VALUES(?,?,?,?,?,?,NULL,NULL,?,NULL)
        ON CONFLICT(task_id,operation_id,turn_id) DO UPDATE SET revision=excluded.revision,
          expires_at=excluded.expires_at, next_at=excluded.next_at, delay=excluded.delay,
          last_probe_at=NULL, ended_at=NULL, probe_epoch=NULL
          WHERE codex_answer_observation.revision IS NULL OR excluded.revision>codex_answer_observation.revision
    """, (*_identity(turn), event_id, now + BACKGROUND_SECONDS, now, FIRST_DELAY))


def finish_probe(db, task_id, turn_id, epoch, now):
    db.execute("""
        UPDATE codex_answer_observation SET
          next_at=max(next_at, ? + (next_at-last_probe_at)),
          last_probe_at=max(last_probe_at, ?), probe_epoch=NULL
        WHERE task_id=? AND turn_id=? AND probe_epoch=?
    """, (now, now, task_id, turn_id, epoch))


def notification_turn(raw):
    scope = raw.get("answer_observation", raw)
    if raw.get("direction") != "in" or not isinstance(scope, dict):
        return None
    native_id = scope.get("native_turn_id")
    if not isinstance(native_id, str) or not native_id:
        return None
    frame = raw.get("frame")
    if not isinstance(frame, dict) or "id" in frame:
        return None
    method = frame.get("method")
    if not isinstance(params := frame.get("params"), dict) or params.get("threadId") != raw.get("thread_id"):
        return None
    if method == "turn/completed":
        native = params.get("turn")
        return native_id if isinstance(native, dict) and native.get("id") == native_id else None
    return native_id if params.get("turnId") == native_id and answer_item_notification(method, params) else None


def answer_item_notification(method, params):
    if method == "item/completed":
        item = params.get("item")
        return isinstance(item, dict) and item.get("type") == "agentMessage" and item.get("phase") == "final_answer"
    return method == "item/agentMessage/delta"


def end_basis(db, turn):
    # Sealed pre-cut roots can be read without initializing the new layout.
    if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='codex_answer_observation'").fetchone() is None:
        return None
    return end_basis_from_observation(observation(db, turn))


def end_basis_from_observation(saved):
    if saved is None or saved["ended_at"] is None:
        return None
    return {"local_end": {
        "reason": "native_final_answer_missing",
        "recorded_at": datetime.fromtimestamp(saved["ended_at"], UTC).isoformat(),
    }}

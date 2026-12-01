"""Inventory and steering tables alongside base state schema 3."""

import sqlite3
from uuid import uuid4

from chancery.common import dumps

from . import StateError


VERSION = 1
_DDL = """
CREATE TABLE v025_settings (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER NOT NULL, state_root_id TEXT NOT NULL,
  cc_switch_consent TEXT NOT NULL DEFAULT 'unset' CHECK(cc_switch_consent IN ('unset','yes','no')),
  consent_version INTEGER NOT NULL DEFAULT 0 CHECK(consent_version>=0), consent_at TEXT,
  cc_switch_status TEXT CHECK(cc_switch_status IN ('ok','unknown')), cc_switch_reason TEXT, cc_switch_observed_at TEXT,
  inventory_created_at TEXT, last_probe_at TEXT, managed_paths_json TEXT NOT NULL DEFAULT '{{}}'
);
CREATE TABLE v025_agent_entry (
  entry_id TEXT PRIMARY KEY NOT NULL, family TEXT NOT NULL CHECK(family IN ('codex','claude','kimi','dsh'{agy})),
  home TEXT NOT NULL, profile TEXT NOT NULL, source TEXT NOT NULL, observed_at TEXT NOT NULL,
  last_program_path TEXT, alias_json TEXT, note_json TEXT, cards_json TEXT,
  UNIQUE(family,home,profile)
);
CREATE TABLE v025_program_observation (
  entry_id TEXT NOT NULL REFERENCES v025_agent_entry(entry_id), path TEXT NOT NULL, version TEXT,
  probe TEXT NOT NULL CHECK(probe IN ('ok','missing','not_executable','version_failed')),
  source TEXT NOT NULL CHECK(source IN ('setup','cli_probe','service_start')), observed_at TEXT NOT NULL,
  version_attempt_at TEXT NOT NULL,
  stale INTEGER NOT NULL DEFAULT 0 CHECK(stale IN (0,1)),
  auth_json TEXT, auth_attempt_at TEXT, auth_stale INTEGER NOT NULL DEFAULT 0 CHECK(auth_stale IN (0,1)),
  PRIMARY KEY(entry_id,path)
);
CREATE TABLE v025_steer (
  steer_id TEXT PRIMARY KEY NOT NULL, request_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL,
  task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  thread_id TEXT NOT NULL, native_turn_id TEXT NOT NULL,
  connection_id TEXT NOT NULL, owner_epoch INTEGER NOT NULL,
  client_user_message_id TEXT NOT NULL UNIQUE, instruction TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('not_written','send_unknown','rejected','accepted','in_turn')),
  evidence_json TEXT NOT NULL DEFAULT '[]', created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES codex_task_turn(task_id,operation_id,turn_id),
  FOREIGN KEY(task_id,thread_id) REFERENCES codex_callee_thread(task_id,thread_id),
  FOREIGN KEY(task_id,connection_id,owner_epoch) REFERENCES codex_connection(task_id,connection_id,owner_epoch)
);
CREATE INDEX v025_steer_task ON v025_steer(task_id,created_at,steer_id);
CREATE INDEX v025_steer_turn ON v025_steer(turn_id,created_at,steer_id);
CREATE TABLE v025_caller_session (
  kind TEXT NOT NULL CHECK(kind IN ('task','connection','hook_call')), ref TEXT NOT NULL,
  connection_id TEXT, process_session_id TEXT, hook_session_id TEXT, session_id TEXT,
  source TEXT NOT NULL CHECK(source IN ('process_env','connection','uncertain','pre_tool_hook')),
  observed_at TEXT NOT NULL,
  PRIMARY KEY(kind,ref)
);
CREATE INDEX v025_caller_session_id ON v025_caller_session(kind,session_id,ref);
CREATE INDEX v025_caller_session_connection ON v025_caller_session(kind,connection_id,ref) WHERE session_id IS NULL;
CREATE INDEX v025_caller_session_observed ON v025_caller_session(kind,observed_at);
CREATE TABLE v025_wake_plan (
  ticket TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL UNIQUE,
  provider TEXT NOT NULL CHECK(provider IN ('codex','kimi','dsh'{agy})), host_session TEXT NOT NULL,
  progress_due_at TEXT NOT NULL, closed_at TEXT
);
CREATE INDEX v025_wake_plan_open ON v025_wake_plan(host_session,ticket) WHERE closed_at IS NULL;
"""

DDL = _DDL.format(agy="")
V026_DDL = _DDL.format(agy=",'agy'")

_SCHEMA = {sql.split()[2]: sql for definition in DDL.split(";") if (sql := definition.strip())}
_SCHEMA_V026 = {sql.split()[2]: sql for definition in V026_DDL.split(";") if (sql := definition.strip())}
_PROGRAM_OBSERVATION = _SCHEMA["v025_program_observation"]
_PROGRAM_OBSERVATION_WITH_IDENTITY = _PROGRAM_OBSERVATION.replace(
    "\n  PRIMARY KEY(entry_id,path)", " file_identity TEXT,\n  PRIMARY KEY(entry_id,path)",
)
# Older v0.2.5 roots do not have this optional observation table. A consented
# read creates it in the same transaction that publishes the card observation.
CC_SWITCH_VERSIONS_DDL = """CREATE TABLE v025_cc_switch_versions (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1), observed_at TEXT NOT NULL,
  app_version TEXT, build_version TEXT, user_version INTEGER
)"""


# This observation is present only after a version child starts and times out.
# Its launch time is independent of the preserved version and more recent attempts.
PROGRAM_LAUNCH_DDL = """CREATE TABLE v025_program_launch_observation (
  entry_id TEXT NOT NULL, path TEXT NOT NULL, started_at TEXT NOT NULL,
  PRIMARY KEY(entry_id,path),
  FOREIGN KEY(entry_id,path) REFERENCES v025_program_observation(entry_id,path)
)"""

_OPTIONAL_SCHEMA = {
    "v025_cc_switch_versions": CC_SWITCH_VERSIONS_DDL,
    "v025_program_launch_observation": PROGRAM_LAUNCH_DDL,
}


def metadata(db):
    actual = dict(db.execute(
        "SELECT name,sql FROM sqlite_schema WHERE name IN (SELECT value FROM json_each(?))",
        (dumps([*_SCHEMA, *_OPTIONAL_SCHEMA]),),
    ).fetchall())
    if not actual:
        return None
    optional = {name: actual.pop(name, ddl) for name, ddl in _OPTIONAL_SCHEMA.items()}
    if actual.get("v025_program_observation") == _PROGRAM_OBSERVATION_WITH_IDENTITY:
        actual["v025_program_observation"] = _PROGRAM_OBSERVATION
    expected = _SCHEMA_V026 if db.execute("PRAGMA user_version").fetchone()[0] == 4 else _SCHEMA
    if actual != expected or optional != _OPTIONAL_SCHEMA:
        raise StateError("Incomplete or invalid v025 state extension structure")
    try:
        rows = db.execute("SELECT * FROM v025_settings").fetchall()
        if len(rows) != 1 or rows[0]["version"] != VERSION:
            raise StateError("Unrecognized v025 state extension version")
        info = rows[0]
        root_id = info["state_root_id"]
        if (info["singleton"] != 1 or type(info["consent_version"]) is not int
                or not isinstance(root_id, str) or len(root_id) != 32
                or any(char not in "0123456789abcdef" for char in root_id)):
            raise StateError("Invalid v025 state extension metadata")
        return info
    except (IndexError, sqlite3.Error) as exc:
        raise StateError("Invalid v025 state extension metadata") from exc


def ensure_program_file_identity(db):
    if not any(row[1] == "file_identity" for row in db.execute("PRAGMA table_info(v025_program_observation)")):
        db.execute("ALTER TABLE v025_program_observation ADD COLUMN file_identity TEXT")


def initialize(db, *, state_root_id=None, schema_version=3):
    for statement in (_SCHEMA_V026 if schema_version == 4 else _SCHEMA).values():
        db.execute(statement)
    db.execute("INSERT INTO v025_settings(singleton,version,state_root_id) VALUES (1,?,?)",
               (VERSION, state_root_id or uuid4().hex))


def rebind_root(db, state_root_id):
    # The existing root keeps its ID through maintenance. A restoration into a
    # new root inherits the archived history, but gets its own connection ID.
    if metadata(db) is not None:
        db.execute("UPDATE v025_settings SET state_root_id=? WHERE singleton=1", (state_root_id or uuid4().hex,))
    elif state_root_id is not None:
        initialize(db, state_root_id=state_root_id)

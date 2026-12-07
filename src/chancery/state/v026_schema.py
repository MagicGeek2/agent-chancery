"""Schema for the v0.2.6 generation."""

from chancery.usage.schema import V026_DDL as USAGE_DDL

from .codex_extension import DDL as CODEX_DDL
from . import StateError
from .schema import NATIVE_TERMINAL_INDEX, V026_DDL as CORE_DDL
from .v025_extension import V026_DDL as INVENTORY_DDL
from .v026_lifecycle import DDL as LIFECYCLE_DDL


SCHEMA_VERSION = 4

# Keep the two managed shapes recognizable on schema 4. SQLite rewrites the
# table identifier with double quotes when migrating by rename.
_SUBSCRIPTION_TEMPLATE = """
CREATE TABLE {table} (
  ticket TEXT PRIMARY KEY NOT NULL, provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  host TEXT NOT NULL CHECK(host IN ('claude','codex','kimi','dsh'{agy})),
  recipient_key TEXT NOT NULL, host_session TEXT, host_context TEXT, bound_at TEXT,
  connection_id TEXT NOT NULL, origin_invocation_id TEXT NOT NULL REFERENCES call_audit(invocation_id),
  channel TEXT NOT NULL CHECK(channel IN ('event_wake','scheduled_check')),
  state TEXT NOT NULL CHECK(state IN ('pending_binding','active','paused','closed')),
  binding_level TEXT NOT NULL DEFAULT 'session'
    CHECK(binding_level IN ('pending','session','ticket_only','origin_connection')),
  progress_interval_seconds INTEGER CHECK(progress_interval_seconds>=0),
  schedule_json TEXT CHECK(schedule_json IS NULL OR (json_valid(schedule_json) AND json_type(schedule_json)='object')),
  CHECK(state<>'pending_binding' OR binding_level='pending'),
  CHECK(state<>'active' OR binding_level<>'pending'),
  CHECK((binding_level='session')=(host_session IS NOT NULL)),
  CHECK(binding_level NOT IN ('ticket_only','pending') OR (channel='event_wake' AND host IN ('kimi','dsh'{agy}))),
{agy_check}  CHECK(binding_level<>'ticket_only' OR host='kimi'),
  CHECK(binding_level<>'origin_connection' OR (channel='scheduled_check' AND host='dsh')),
  UNIQUE(provider,task_id,operation_id,recipient_key),
  UNIQUE(ticket,provider,task_id,operation_id),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
)
"""


def subscription_ddl(table="v026_subscription", *, legacy=False):
    agy_check = "  CHECK(host<>'agy' OR (channel='event_wake' AND binding_level IN ('pending','session'))),\n"
    return _SUBSCRIPTION_TEMPLATE.format(table=table, agy="" if legacy else ",'agy'",
                                         agy_check="" if legacy else agy_check)


SUBSCRIPTION_INDEX_DDL = """
CREATE INDEX v026_subscription_active ON v026_subscription(host,host_session,host_context) WHERE state='active'
"""
AGY_SUBSCRIPTION_INDEX_DDL = """
CREATE INDEX v027_agy_subscription_origin ON v026_subscription(connection_id,host_session) WHERE host='agy'
"""


def _subscription_sql(sql):
    return "".join(sql.replace('"v026_subscription"', 'v026_subscription').split())


_SUBSCRIPTION_LAYOUTS = {
    _subscription_sql(subscription_ddl(legacy=True)): "legacy",
    _subscription_sql(subscription_ddl()): "agy",
}


def subscription_layout(db):
    row = db.execute("SELECT sql FROM sqlite_schema WHERE type='table' AND name='v026_subscription'").fetchone()
    layout = _SUBSCRIPTION_LAYOUTS.get(_subscription_sql(row[0])) if row is not None else None
    if layout is None:
        raise StateError("Unrecognized v026_subscription table constraints")
    return layout


SHARED_DDL = """
CREATE UNIQUE INDEX v026_acp_operation_ref ON operation(task_id,provider,operation_id);
CREATE TABLE v026_cutover (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  cut_id TEXT NOT NULL, pre_cut_sha256 TEXT NOT NULL
);
CREATE TABLE v026_policy_publication (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  revision TEXT NOT NULL CHECK(length(revision)=64 AND revision NOT GLOB '*[^0-9a-f]*'),
  changed_at TEXT NOT NULL, source TEXT NOT NULL CHECK(source IN ('policy_edit','policy_default','setup','migration'))
);
CREATE TABLE v026_operation (
  provider TEXT NOT NULL CHECK(provider IN ('codex','kimi','dsh','agy')),
  task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  acp_operation_id TEXT GENERATED ALWAYS AS (CASE WHEN provider<>'codex' THEN operation_id END) VIRTUAL,
  codex_operation_id TEXT GENERATED ALWAYS AS (CASE WHEN provider='codex' THEN operation_id END) VIRTUAL,
  fingerprint_version INTEGER NOT NULL CHECK(fingerprint_version IN (1,2)),
  prompt_action_id TEXT, route_id TEXT, caller_family TEXT, label TEXT,
  policy_revision TEXT CHECK(length(policy_revision)=64 AND policy_revision NOT GLOB '*[^0-9a-f]*'),
  selection_json TEXT CHECK(selection_json IS NULL OR (json_valid(selection_json) AND json_type(selection_json)='object')),
  confirmed_json TEXT CHECK(confirmed_json IS NULL OR (json_valid(confirmed_json) AND json_type(confirmed_json)='object')),
  side_effects_json TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(side_effects_json) AND json_type(side_effects_json)='array'),
  PRIMARY KEY(provider,task_id,operation_id),
  CHECK((policy_revision IS NULL AND selection_json IS NULL AND fingerprint_version=1)
        OR (policy_revision IS NOT NULL AND selection_json IS NOT NULL
            AND prompt_action_id IS NOT NULL AND route_id IS NOT NULL AND caller_family IS NOT NULL)),
  FOREIGN KEY(task_id,provider,acp_operation_id) REFERENCES operation(task_id,provider,operation_id),
  FOREIGN KEY(task_id,codex_operation_id) REFERENCES codex_operation(task_id,operation_id)
);
CREATE TABLE v026_turn_configuration (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  acp_turn_id TEXT GENERATED ALWAYS AS (CASE WHEN provider<>'codex' THEN turn_id END) VIRTUAL,
  codex_turn_id TEXT GENERATED ALWAYS AS (CASE WHEN provider='codex' THEN turn_id END) VIRTUAL,
  requested_json TEXT NOT NULL CHECK(json_valid(requested_json) AND json_type(requested_json)='object'),
  thread_settings_json TEXT NOT NULL CHECK(json_valid(thread_settings_json) AND json_type(thread_settings_json)='object'),
  effective_json TEXT NOT NULL CHECK(json_valid(effective_json) AND json_type(effective_json)='object'),
  PRIMARY KEY(provider,task_id,operation_id,turn_id),
  UNIQUE(provider,task_id,operation_id),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id),
  FOREIGN KEY(task_id,operation_id,acp_turn_id) REFERENCES turn(task_id,operation_id,turn_id),
  FOREIGN KEY(task_id,operation_id,codex_turn_id) REFERENCES codex_task_turn(task_id,operation_id,turn_id)
);
CREATE TABLE v026_confirmed_baseline (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  PRIMARY KEY(provider,task_id),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
);
CREATE TABLE v026_native_terminal (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  kind TEXT NOT NULL, observed_at TEXT NOT NULL,
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json) AND json_type(evidence_json)='object'),
  PRIMARY KEY(provider,task_id,operation_id),
  FOREIGN KEY(provider,task_id,operation_id,turn_id)
    REFERENCES v026_turn_configuration(provider,task_id,operation_id,turn_id)
);
CREATE TABLE v026_business_outcome (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('succeeded','failed','unknown')), reason TEXT, observed_at TEXT NOT NULL,
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json) AND json_type(evidence_json)='object'),
  PRIMARY KEY(provider,task_id,operation_id),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
);
CREATE TABLE v026_settlement (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('pending','settled','partial','unknown','not_applicable')),
  observed_at TEXT NOT NULL, reason TEXT,
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json) AND json_type(evidence_json)='object'),
  PRIMARY KEY(provider,task_id,operation_id),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
);
CREATE TABLE v026_capacity (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL, started_at TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('held','held_unknown','released')),
  released_at TEXT, release_basis TEXT CHECK(release_basis IN ('native_terminal','not_sent')),
  release_evidence_json TEXT
    CHECK(release_evidence_json IS NULL OR (json_valid(release_evidence_json) AND json_type(release_evidence_json)='object')),
  PRIMARY KEY(provider,task_id,operation_id),
  CHECK((state='released' AND released_at IS NOT NULL AND release_basis IS NOT NULL
         AND release_evidence_json IS NOT NULL)
     OR (state<>'released' AND released_at IS NULL AND release_basis IS NULL AND release_evidence_json IS NULL)),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
);
CREATE INDEX v026_capacity_held ON v026_capacity(started_at,operation_id) WHERE state IN ('held','held_unknown');
CREATE TABLE v026_retirement (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  owner_epoch INTEGER NOT NULL CHECK(owner_epoch>0),
  state TEXT NOT NULL CHECK(state IN ('waiting','retryable','closed','unconfirmed')),
  observed_at TEXT NOT NULL, write_released_at TEXT,
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json) AND json_type(evidence_json)='object'),
  CHECK(state<>'closed' OR write_released_at IS NOT NULL),
  PRIMARY KEY(provider,task_id,owner_epoch),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
);
CREATE TABLE v026_task_close (
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  requested_at TEXT NOT NULL,
  native_state TEXT NOT NULL CHECK(native_state IN ('pending','closed','unconfirmed')),
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json) AND json_type(evidence_json)='object'),
  PRIMARY KEY(provider,task_id),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
);
CREATE TABLE v026_event (
  event_id INTEGER PRIMARY KEY, provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK(kind IN ('completed','failed','start_failed','start_unconfirmed',
                                  'observation_ended','needs_interaction','stuck','progress')),
  revision TEXT NOT NULL, recorded_at TEXT NOT NULL,
  binding_json TEXT NOT NULL CHECK(json_valid(binding_json) AND json_type(binding_json)='object'),
  facts_json TEXT NOT NULL CHECK(json_valid(facts_json) AND json_type(facts_json)='object'),
  UNIQUE(provider,task_id,operation_id,kind,revision),
  UNIQUE(event_id,provider,task_id,operation_id),
  FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_operation(provider,task_id,operation_id)
);
""" + ";\n".join((subscription_ddl(), SUBSCRIPTION_INDEX_DDL, AGY_SUBSCRIPTION_INDEX_DDL)) + """;
CREATE TABLE v026_delivery (
  notification_id TEXT PRIMARY KEY NOT NULL, ticket TEXT NOT NULL, event_id INTEGER NOT NULL,
  provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('pending','claimed','not_sent','host_received',
                                     'delivery_unknown','consumed','suppressed')),
  claim_json TEXT CHECK(claim_json IS NULL OR (json_valid(claim_json) AND json_type(claim_json)='object')),
  delivery_json TEXT CHECK(delivery_json IS NULL OR (json_valid(delivery_json) AND json_type(delivery_json)='object')),
  consumption_json TEXT CHECK(consumption_json IS NULL OR (json_valid(consumption_json) AND json_type(consumption_json)='object')),
  UNIQUE(ticket,event_id),
  FOREIGN KEY(ticket,provider,task_id,operation_id) REFERENCES v026_subscription(ticket,provider,task_id,operation_id),
  FOREIGN KEY(event_id,provider,task_id,operation_id) REFERENCES v026_event(event_id,provider,task_id,operation_id)
);
CREATE INDEX v026_delivery_event ON v026_delivery(event_id);
"""

DDL = CORE_DDL + CODEX_DDL + INVENTORY_DDL + USAGE_DDL + SHARED_DDL
ACTIVE_DDL = DDL + LIFECYCLE_DDL

_SHARED_TABLES = {part.split()[2] for part in SHARED_DDL.split(";") if part.strip().startswith("CREATE TABLE")}


def validate_shared_schema(db):
    present = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name LIKE 'v026_%'")}
    if not _SHARED_TABLES <= present:
        raise StateError("Incomplete v0.2.6 state schema")


def ensure_native_terminal_index(state):
    # TaskService runs this after State has validated the generation, and
    # before any active controller can project a terminal.
    with state.read() as db:
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='native_event_terminal_tool' AND type='index'").fetchone():
            return
    with state.write() as db:
        db.execute(NATIVE_TERMINAL_INDEX)


PAUSE_COLUMNS = (
    "pause_turn_id", "pause_request_id", "pause_generation", "pause_owner_id",
    "pause_lock_identity", "pause_kind", "paused_at", "pause_claim_id",
)
CLEAR_PAUSE = ",".join(f"{column}=NULL" for column in PAUSE_COLUMNS)
LEGACY_CLEAR_PAUSE = ",".join(f"{column}=NULL" for column in PAUSE_COLUMNS[:-1])


def operation_scheduling_columns(db):
    return {row[1] for row in db.execute("PRAGMA table_info(v026_operation_scheduling)")}


def has_operation_scheduling(db):
    return db.execute("""
        SELECT 1 FROM sqlite_schema WHERE type='table' AND name='v026_operation_scheduling'
    """).fetchone() is not None


def ensure_operation_scheduling(db):
    """Install the optional extension in the admission transaction."""
    columns = operation_scheduling_columns(db)
    if columns:
        if "caller_connection_key" not in columns:
            db.execute("ALTER TABLE v026_operation_scheduling ADD COLUMN caller_connection_key TEXT")
        if "pause_claim_id" in columns:
            return
        db.execute("ALTER TABLE v026_operation_scheduling ADD COLUMN pause_claim_id TEXT")
        # An existing marker cannot identify which claim observed the pause.
        db.execute(f"""
            UPDATE v026_operation_scheduling SET {CLEAR_PAUSE},resume_reason='claim_unverified'
            WHERE pause_turn_id IS NOT NULL
        """)
        for trigger in ("clear_pause", "task_owner", "codex_task_owner"):
            db.execute(f"DROP TRIGGER IF EXISTS v026_scheduling_{trigger}")
    else:
        all_missing = " AND ".join(f"{column} IS NULL" for column in PAUSE_COLUMNS)
        all_present = " AND ".join(f"{column} IS NOT NULL" for column in PAUSE_COLUMNS)
        db.execute(f"""
            CREATE TABLE v026_operation_scheduling (
                provider TEXT NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL,
                caller_key TEXT, caller_connection_key TEXT,
                caller_granularity TEXT NOT NULL CHECK(caller_granularity IN
                    ('session','host_process','connection','legacy_unknown')),
                pause_turn_id TEXT, pause_request_id TEXT,
                pause_generation INTEGER CHECK(pause_generation>0),
                pause_owner_id TEXT, pause_lock_identity TEXT, pause_claim_id TEXT,
                pause_kind TEXT CHECK(pause_kind IN ('permission','question')),
                paused_at TEXT, resume_reason TEXT,
                CHECK(({all_missing}) OR ({all_present})),
                PRIMARY KEY(provider,task_id,operation_id),
                FOREIGN KEY(provider,task_id,operation_id) REFERENCES v026_capacity(provider,task_id,operation_id)
            )
        """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS v026_capacity_held_provider
        ON v026_capacity(provider,state,task_id,operation_id) WHERE state IN ('held','held_unknown')
    """)
    db.execute(f"""
        CREATE TRIGGER IF NOT EXISTS v026_scheduling_clear_pause
        AFTER UPDATE OF state ON v026_capacity WHEN NEW.state IN ('released','held_unknown')
        BEGIN
            UPDATE v026_operation_scheduling
            SET {CLEAR_PAUSE}, resume_reason=CASE NEW.state
                WHEN 'released' THEN 'released' ELSE 'send_unknown' END
            WHERE (provider,task_id,operation_id)=(NEW.provider,NEW.task_id,NEW.operation_id)
              AND pause_turn_id IS NOT NULL;
        END
    """)
    for table in ("task", "codex_task"):
        db.execute(f"""
            CREATE TRIGGER IF NOT EXISTS v026_scheduling_{table}_owner
            AFTER UPDATE OF owner_id,owner_epoch ON {table}
            WHEN NEW.owner_id IS NOT OLD.owner_id OR NEW.owner_epoch IS NOT OLD.owner_epoch
            BEGIN
                UPDATE v026_operation_scheduling SET {CLEAR_PAUSE},resume_reason='owner_changed'
                WHERE provider=NEW.provider AND task_id=NEW.task_id AND pause_turn_id IS NOT NULL;
            END
        """)

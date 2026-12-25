"""The published SQLite object and metadata contract for mode-b/2."""

from __future__ import annotations

import json
import math
import re
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass
from functools import lru_cache
from hashlib import sha256
from types import MappingProxyType
from typing import Any, Mapping
from uuid import UUID, uuid4

from chancery.providers import CALLER_HOSTS, EXECUTOR_PROVIDERS
from . import StateBusy, StateError, write_busy


V1_FORMAT = "mode-b/1"
V1_SCHEMA_VERSION = 1
FORMAT = "mode-b/2"
APPLICATION_ID = 0x43484D42
SCHEMA_VERSION = 2

# The two generations share all objects except the executor checks.
_DDL_TEMPLATE = """
CREATE TABLE state_meta(
  ns TEXT NOT NULL CHECK(ns IN ('generation','policy','inventory','caller','host','collector')),
  k TEXT NOT NULL, value TEXT NOT NULL CHECK(json_valid(value)),
  PRIMARY KEY(ns,k)
) STRICT, WITHOUT ROWID;

CREATE TABLE task(
  id INTEGER PRIMARY KEY, task_id TEXT NOT NULL UNIQUE,
  provider TEXT NOT NULL CHECK(provider IN ({executors})),
  workspace TEXT NOT NULL, project_key TEXT NOT NULL, created_us INTEGER NOT NULL,
  owner_id TEXT, owner_epoch INTEGER NOT NULL DEFAULT 0 CHECK(owner_epoch>=0),
  revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0),
  session_scope TEXT, startup TEXT NOT NULL CHECK(json_valid(startup)),
  head TEXT NOT NULL CHECK(json_valid(head)),
  UNIQUE(provider,id)
) STRICT;
CREATE UNIQUE INDEX native_session_binding ON task(provider,session_scope) WHERE session_scope IS NOT NULL;

CREATE TABLE operation(
  id INTEGER PRIMARY KEY CHECK(id>0), operation_id TEXT NOT NULL UNIQUE, task INTEGER NOT NULL, provider TEXT NOT NULL,
  kind TEXT NOT NULL CHECK(kind IN ('dispatch','followup')), request_key TEXT NOT NULL,
  fingerprint BLOB NOT NULL CHECK(length(fingerprint)=32), fingerprint_version INTEGER NOT NULL CHECK(fingerprint_version>0),
  accepted_us INTEGER NOT NULL, prompt TEXT NOT NULL, context TEXT NOT NULL DEFAULT '',
  is_current INTEGER NOT NULL CHECK(is_current IN (0,1)), active INTEGER NOT NULL CHECK(active IN (0,1) AND active<=is_current),
  selection TEXT NOT NULL CHECK(json_valid(selection)), receipt TEXT NOT NULL CHECK(json_valid(receipt)),
  business TEXT NOT NULL CHECK(business IN ('pending','succeeded','failed','unknown')),
  facts TEXT NOT NULL CHECK(json_valid(facts)), UNIQUE(provider,kind,request_key),
  FOREIGN KEY(provider,task) REFERENCES task(provider,id)
) STRICT;
CREATE UNIQUE INDEX operation_history ON operation(task,CASE WHEN is_current=1 THEN 0 ELSE id END);

CREATE TABLE turn(
  op INTEGER PRIMARY KEY REFERENCES operation(id), turn_id TEXT NOT NULL UNIQUE,
  connection_id TEXT NOT NULL, owner_epoch INTEGER NOT NULL CHECK(owner_epoch>0),
  native_scope TEXT, native_turn TEXT, prompt_seq INTEGER NOT NULL CHECK(prompt_seq>0),
  binding TEXT NOT NULL CHECK(json_valid(binding)), config TEXT NOT NULL CHECK(json_valid(config)),
  terminal_kind TEXT, terminal_us INTEGER, terminal_basis TEXT CHECK(terminal_basis IS NULL OR json_valid(terminal_basis)),
  attribution TEXT NOT NULL CHECK(json_valid(attribution)), progress TEXT NOT NULL CHECK(json_valid(progress)),
  transcript TEXT NOT NULL CHECK(json_valid(transcript)),
  last_seq INTEGER NOT NULL DEFAULT 0 CHECK(last_seq>=0),
  CHECK((terminal_kind IS NULL)=(terminal_us IS NULL) AND (terminal_us IS NULL)=(terminal_basis IS NULL)),
  CHECK(native_turn IS NULL OR native_scope IS NOT NULL)
) STRICT;
CREATE UNIQUE INDEX bound_turn ON turn(native_scope,native_turn) WHERE native_turn IS NOT NULL;

CREATE TABLE interaction(
  id INTEGER PRIMARY KEY, op INTEGER NOT NULL REFERENCES turn(op),
  request_id TEXT NOT NULL, part TEXT NOT NULL CHECK(part IN ('request','update','snapshot','reply')),
  part_key TEXT NOT NULL, seq INTEGER NOT NULL CHECK(seq>=0), generation INTEGER NOT NULL CHECK(generation>0),
  parent INTEGER REFERENCES interaction(id), state TEXT, method TEXT, rpc TEXT CHECK(rpc IS NULL OR json_valid(rpc)),
  conn TEXT NOT NULL, body BLOB, file_rel TEXT, sha BLOB NOT NULL CHECK(length(sha)=32),
  binding TEXT NOT NULL CHECK(json_valid(binding)),
  CHECK((part='request')=(parent IS NULL)),
  CHECK(part<>'request' OR (state IS NOT NULL AND method IS NOT NULL AND rpc IS NOT NULL AND part_key='0')),
  CHECK((part='snapshot' AND file_rel IS NOT NULL AND body IS NULL)
     OR (part<>'snapshot' AND file_rel IS NULL AND body IS NOT NULL)),
  UNIQUE(request_id,part,part_key)
) STRICT;
CREATE UNIQUE INDEX native_request ON interaction(conn,method,rpc) WHERE part='request';

CREATE TABLE action(
  id INTEGER PRIMARY KEY, action_id TEXT NOT NULL UNIQUE, task INTEGER NOT NULL REFERENCES task(id),
  op INTEGER REFERENCES operation(id), interaction INTEGER REFERENCES interaction(id),
  kind TEXT NOT NULL CHECK(kind IN ('prompt','reply','cancel','close','steer','callback_error','configure','attach','retire')),
  scope_key TEXT NOT NULL UNIQUE, fingerprint BLOB NOT NULL CHECK(length(fingerprint)=32),
  phase TEXT NOT NULL CHECK(phase IN ('intent','attempting','not_sent','sent','confirmed','unknown')),
  attempt INTEGER NOT NULL CHECK(attempt>=0), epoch INTEGER NOT NULL CHECK(epoch>0),
  intent TEXT NOT NULL CHECK(json_valid(intent)), receipt TEXT CHECK(receipt IS NULL OR json_valid(receipt)),
  CHECK(op IS NOT NULL OR kind IN ('callback_error','attach','retire')),
  CHECK(kind<>'reply' OR interaction IS NOT NULL),
  CHECK(kind<>'prompt' OR scope_key='prompt:'||op)
) STRICT;

CREATE TABLE capacity(
  op INTEGER PRIMARY KEY REFERENCES operation(id), started_us INTEGER NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('held','held_unknown','released')),
  released_us INTEGER, basis TEXT CHECK(basis IN ('native_terminal','not_sent')), proof TEXT CHECK(proof IS NULL OR json_valid(proof)),
  caller_key TEXT, conn_key TEXT, granularity TEXT NOT NULL CHECK(granularity IN ('session','host_process','connection','legacy_unknown')),
  pause TEXT CHECK(pause IS NULL OR (state='held' AND json_valid(pause))), resume_reason TEXT,
  CHECK((state='released')=(released_us IS NOT NULL) AND (state='released')=(basis IS NOT NULL)
    AND (state='released')=(proof IS NOT NULL))
) STRICT;
CREATE INDEX open_capacity ON capacity(started_us,op) WHERE state<>'released';

CREATE TABLE call_audit(
  invocation_id TEXT PRIMARY KEY NOT NULL, published_seq INTEGER UNIQUE CHECK(published_seq>0),
  connection_id TEXT NOT NULL, rpc TEXT CHECK(rpc IS NULL OR json_valid(rpc)), tool TEXT NOT NULL,
  class TEXT NOT NULL CHECK(class IN ('mutation','host_proof','failure')),
  provider TEXT CHECK(provider IN ({executors})), op INTEGER REFERENCES operation(id),
  identity_json TEXT NOT NULL CHECK(json_valid(identity_json)), input_sha BLOB CHECK(input_sha IS NULL OR length(input_sha)=32),
  timing_json TEXT NOT NULL CHECK(json_valid(timing_json)), output_json TEXT NOT NULL CHECK(json_valid(output_json)),
  read_candidate INTEGER NOT NULL CHECK(read_candidate IN (0,1)), failure_ns INTEGER
) STRICT, WITHOUT ROWID;
CREATE INDEX read_proof_seq ON call_audit(published_seq) WHERE read_candidate=1;

CREATE TABLE subscription(
  id INTEGER PRIMARY KEY, ticket TEXT NOT NULL UNIQUE, op INTEGER NOT NULL REFERENCES operation(id),
  origin TEXT NOT NULL REFERENCES call_audit(invocation_id), conn TEXT NOT NULL,
  host TEXT NOT NULL CHECK(host IN ({hosts})),
  recipient_key TEXT NOT NULL, session TEXT, context TEXT, channel TEXT NOT NULL CHECK(channel IN ('event_wake','scheduled_check')),
  state TEXT NOT NULL CHECK(state IN ('pending_binding','active','paused','closed')),
  level TEXT NOT NULL CHECK(level IN ('pending','session','ticket_only','origin_connection')),
  binding TEXT NOT NULL CHECK(json_valid(binding)), schedule TEXT NOT NULL CHECK(json_valid(schedule)),
  CHECK((level='session')=(session IS NOT NULL)),
  CHECK(state<>'pending_binding' OR level='pending'), CHECK(state<>'active' OR level<>'pending'),
  CHECK(level NOT IN ('ticket_only','pending') OR (channel='event_wake' AND host IN ('kimi','dsh','agy'))),
  CHECK(level<>'ticket_only' OR host='kimi'),
  CHECK(level<>'origin_connection' OR (host='dsh' AND channel='scheduled_check')),
  CHECK(host<>'agy' OR (channel='event_wake' AND level IN ('session','pending'))),
  UNIQUE(op,recipient_key)
) STRICT;
CREATE INDEX subscription_host ON subscription(host,session,context) WHERE state='active';

CREATE TABLE delivery(
  id INTEGER PRIMARY KEY, op INTEGER NOT NULL REFERENCES operation(id), sub INTEGER REFERENCES subscription(id),
  event INTEGER REFERENCES delivery(id), event_key TEXT NOT NULL, revision TEXT NOT NULL,
  notification_id TEXT, state TEXT NOT NULL CHECK(state IN
    ('event','pending','claimed','not_sent','host_received','delivery_unknown','consumed','suppressed')),
  recorded_us INTEGER NOT NULL, facts TEXT NOT NULL CHECK(json_valid(facts)),
  claim TEXT CHECK(claim IS NULL OR json_valid(claim)), receipt TEXT CHECK(receipt IS NULL OR json_valid(receipt)),
  consumption TEXT CHECK(consumption IS NULL OR json_valid(consumption)),
  CHECK((state='event')=(sub IS NULL) AND (state='event')=(event IS NULL) AND (state='event')=(notification_id IS NULL)),
  CHECK(state NOT IN ('claimed','delivery_unknown') OR claim IS NOT NULL),
  CHECK(state<>'consumed' OR consumption IS NOT NULL), UNIQUE(sub,event)
) STRICT;
CREATE UNIQUE INDEX original_event ON delivery(op,event_key,revision) WHERE state='event';
CREATE UNIQUE INDEX notice_lookup ON delivery(notification_id) WHERE notification_id IS NOT NULL;

CREATE TABLE usage_ledger(
  id INTEGER PRIMARY KEY, stream TEXT NOT NULL, unit_key TEXT NOT NULL,
  kind TEXT NOT NULL CHECK(kind IN ('unit','scan','scope','frontier')),
  op INTEGER REFERENCES operation(id), source_kind TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('observed','pending','settled','partial','conflict','unknown','not_applicable')),
  revision INTEGER NOT NULL CHECK(revision>=0), next_due_us INTEGER, model TEXT, native_us INTEGER,
  parts TEXT NOT NULL CHECK(json_valid(parts)), basis TEXT NOT NULL CHECK(json_valid(basis)),
  UNIQUE(stream,unit_key)
) STRICT;
CREATE INDEX usage_op ON usage_ledger(op,kind);

CREATE TABLE answer_blob(
  op INTEGER PRIMARY KEY REFERENCES turn(op), sha BLOB NOT NULL CHECK(length(sha)=32),
  chars INTEGER NOT NULL CHECK(chars>=0), bytes INTEGER NOT NULL CHECK(bytes>=chars),
  codec TEXT NOT NULL CHECK(codec IN ('utf8','zlib-seek-v1')),
  offsets BLOB, body BLOB NOT NULL,
  CHECK((codec='utf8' AND offsets IS NULL AND length(body)=bytes)
     OR (codec='zlib-seek-v1' AND offsets IS NOT NULL))
) STRICT;
"""


def _sql_names(names):
    return ",".join(repr(name) for name in names)


# Freeze both lists independently of future changes to the runtime registry.
V1_DDL = _DDL_TEMPLATE.format(executors="'codex','kimi','dsh','agy'", hosts="'claude','codex','kimi','dsh','agy'")
DDL = _DDL_TEMPLATE.format(executors=_sql_names(EXECUTOR_PROVIDERS), hosts=_sql_names(CALLER_HOSTS))

# Optional indexes for existing roots. Their definitions are validated
# when present, and are excluded from the published generation digest.
ADDITIVE_INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS usage_recent_time ON usage_ledger(kind, native_us) WHERE native_us IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS usage_scope ON usage_ledger(id) WHERE kind='scope'",
    "CREATE INDEX IF NOT EXISTS operation_active ON operation(task, id) WHERE active=1",
    """CREATE INDEX IF NOT EXISTS delegate_call_origin ON call_audit(connection_id, provider, op DESC, invocation_id)
       WHERE op IS NOT NULL AND tool IN ('dispatch','followup')""",
)


def ensure_additive_indexes(db: sqlite3.Connection) -> None:
    for statement in ADDITIVE_INDEX_DDL:
        db.execute(statement)


@dataclass(frozen=True, slots=True)
class GenerationIdentity:
    format: str
    root_id: str
    state_root_id: str
    install_epoch: int
    lock_dev: int
    lock_ino: int
    schema_digest: str


def dump_json(value: Any, *, limit: int = 65_536) -> str:
    """Encode bounded, strict UTF-8 JSON. No implicit object conversions."""
    try:
        text = json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))
        if len(text.encode("utf-8")) > limit:
            raise ValueError("JSON exceeds storage budget")
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("Invalid or oversized Mode B JSON") from exc
    return text


def _unique_pairs(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError(f"Duplicate JSON field: {name}")
        result[name] = value
    return result


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant: {token}")


def _strict_json_float(raw: str) -> float:
    value = float(raw)
    if not math.isfinite(value):
        raise ValueError("Non-finite float in Mode B JSON")
    return value


_STRICT_DECODER = json.JSONDecoder(
    object_pairs_hook=_unique_pairs,
    parse_constant=_reject_json_constant,
    parse_float=_strict_json_float,
)
_FAST_DECODER = json.JSONDecoder(
    parse_constant=_reject_json_constant,
    parse_float=_strict_json_float,
)


def load_trusted_json(text: str) -> Any:
    """Fast JSON decode for already-validated internal SQLite columns (skips duplicate-key hook)."""
    if not isinstance(text, str):
        raise ValueError("Invalid Mode B JSON")
    return _FAST_DECODER.decode(text)


def load_json(text: str, *, limit: int = 65_536) -> Any:
    if not isinstance(text, str):
        raise ValueError("Invalid or oversized Mode B JSON")
    if text.isascii():
        raw_len = len(text)
    else:
        try:
            raw_len = len(text.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise ValueError("Invalid or oversized Mode B JSON") from exc
    if raw_len > limit:
        raise ValueError("Invalid or oversized Mode B JSON")
    value = _STRICT_DECODER.decode(text)
    # Re-encode only when escaped lone surrogates, deep nesting, or scientific-notation
    # float expansion could still violate dump_json's strict UTF-8 / byte-budget checks.
    if ("\\u" in text
            or (raw_len > limit // 5 and ("e" in text or "E" in text))
            or (text.count("[") + text.count("{") > 200)):
        dump_json(value, limit=limit)
    return value


def _identifier(value: object) -> bool:
    return isinstance(value, str) and bool(value) and "\0" not in value and len(value) <= 1024


def _uuid(value: str) -> bool:
    try:
        return str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


def _hex_digest(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _nonnegative(value: object) -> bool:
    return type(value) is int and 0 <= value < 2**63


def _identity(value: dict, *, expected_format=FORMAT, digest=None) -> GenerationIdentity:
    if set(value) != GenerationIdentity.__dataclass_fields__.keys():
        raise ValueError("Invalid generation identity fields")
    identity = GenerationIdentity(**value)
    if (identity.format != expected_format or not _uuid(identity.root_id) or not _uuid(identity.state_root_id)
            or identity.root_id == identity.state_root_id or not _nonnegative(identity.install_epoch)
            or identity.install_epoch < 1 or not _nonnegative(identity.lock_dev)
            or not _nonnegative(identity.lock_ino) or not identity.lock_ino
            or identity.schema_digest != (digest or schema_digest())):
        raise ValueError("Invalid Mode B generation identity")
    return identity


@dataclass(frozen=True, slots=True)
class MetaRule:
    key: re.Pattern[str]
    fields: frozenset[str]
    required: frozenset[str]


def _rule(key: str, required: str, optional: str = "") -> MetaRule:
    return MetaRule(re.compile(key), frozenset((required + " " + optional).split()), frozenset(required.split()))


_SEGMENT = r"(?:[A-Za-z0-9_.~-]|%[0-9A-F]{2}){1,768}"
META_REGISTRY: Mapping[str, tuple[MetaRule, ...]] = MappingProxyType({
    "generation": (
        _rule("identity", " ".join(GenerationIdentity.__dataclass_fields__)),
        _rule("cut", "v", "task_max task_revision published_seq read_frontier lineage sha256"),
        _rule("maintenance", "v", "phase nonce operation manifest_sha256"),
        _rule("counters", "v", "task_max interaction_max"),
    ),
    "policy": (
        _rule("current", "v revision sha256", "file_rel published_us consent"),
        _rule("consent", "v sha256", "approved_us revision"),
        _rule(r"override/[0-9a-f]{32}", "v kind provider created_us expires_us",
              "model effort tier max_active revoked_us model_origin note"),
    ),
    "inventory": (
        _rule(rf"(?:entry|program|probe|config)/{_SEGMENT}", "v",
              "provider entry_id program_id revision sha256 status reason observed_us expires_us cooldown_us "
              "route_id source state account_id settings path_alias"),
    ),
    "caller": (
        _rule(rf"(?:hook|session)/{_SEGMENT}", "v install_epoch",
              "host session context conn owner_id claim_id granularity observed_us"),
    ),
    "host": (
        _rule(rf"turn/{_SEGMENT}/{_SEGMENT}/[0-9]+", "v install_epoch", "state conn operation_id ticket observed_us"),
        _rule(rf"active-reminder/{_SEGMENT}", "v install_epoch", "ticket notification_id group_id conn"),
        _rule(rf"notice-group/{_SEGMENT}", "v install_epoch", "tickets events pages host session context conn"),
        _rule(rf"wait/{_SEGMENT}", "v install_epoch", "conn session context bindings lease"),
        _rule("read-frontier", "v install_epoch published_seq"),
        _rule(rf"last-failure/(?:{'|'.join(EXECUTOR_PROVIDERS)}|all)", "invocation_id"),
    ),
    "collector": (
        _rule(rf"(?:config|config/{_SEGMENT})", "v", "enabled run project phase streams interval_us"),
        _rule(rf"native-observation/{_SEGMENT}", "v turn_id code process_exited slot_retained processes", "quarantine_seconds"),
    ),
})

_META_STRUCTURED = frozenset("lineage settings consent tickets events pages bindings lease streams".split())
_META_ARRAYS = frozenset("tickets events pages bindings streams".split())


def validate_meta(ns: str, key: str, value: Any) -> dict:
    rule = next((rule for rule in META_REGISTRY.get(ns, ()) if rule.key.fullmatch(key)), None)
    if (rule is None or type(value) is not dict
            or not rule.required <= value.keys() <= rule.fields):
        raise ValueError(f"Unregistered or invalid metadata: {ns}/{key}")
    if (ns, key) == ("generation", "identity"):
        _identity(value)
        return value
    observation = ns == "collector" and key.startswith("native-observation/")
    for field, item in value.items():
        if field == "v":
            valid = type(item) is int and item == 1
        elif field.endswith("sha256"):
            valid = _hex_digest(item)
        elif (field.endswith(("_us", "_seq", "_epoch", "_max"))
              or field in ("read_frontier", "task_revision", "max_active")):
            valid = _nonnegative(item)
        elif field == "enabled":
            valid = type(item) is bool
        elif observation and field == "process_exited":
            valid = item is None or type(item) is bool
        elif observation and field == "slot_retained":
            valid = type(item) is bool
        elif observation and field == "processes":
            valid = type(item) is list and len(item) <= 32 and all(
                type(member) is dict and _nonnegative(member.get("pid")) and member["pid"] > 0 for member in item)
        elif observation and field == "quarantine_seconds":
            valid = type(item) in (int, float) and 0 < item <= 60
        elif field in _META_STRUCTURED:
            valid = isinstance(item, list) and len(item) <= 128 if field in _META_ARRAYS else type(item) is dict
        else:
            valid = _identifier(item)
        if not valid:
            raise ValueError(f"Invalid metadata field: {ns}/{key}/{field}")
    if ns == "policy" and key.startswith("override/"):
        from chancery.policy.overrides import validate_rule

        validate_rule(value)
    return value


def read_meta(db: sqlite3.Connection, ns: str, key: str) -> dict[str, Any] | None:
    if not any(rule.key.fullmatch(key) for rule in META_REGISTRY.get(ns, ())):
        raise ValueError(f"Unregistered metadata: {ns}/{key}")
    row = db.execute("SELECT value FROM state_meta WHERE ns=? AND k=?", (ns, key)).fetchone()
    return None if row is None else validate_meta(ns, key, load_json(row[0]))


def write_meta(db: sqlite3.Connection, ns: str, key: str, value: Mapping[str, Any]) -> None:
    encoded = dump_json(dict(value))
    validate_meta(ns, key, load_json(encoded))
    db.execute("""
        INSERT INTO state_meta VALUES(?,?,?) ON CONFLICT(ns,k) DO UPDATE SET value=excluded.value
        WHERE value<>excluded.value
    """, (ns, key, encoded))


def delete_meta(db: sqlite3.Connection, ns: str, key: str) -> None:
    if (ns, key) == ("generation", "identity"):
        raise ValueError("Cannot delete generation identity")
    if not any(rule.key.fullmatch(key) for rule in META_REGISTRY.get(ns, ())):
        raise ValueError(f"Unregistered metadata: {ns}/{key}")
    db.execute("DELETE FROM state_meta WHERE ns=? AND k=?", (ns, key))


def read_identity(db: sqlite3.Connection) -> GenerationIdentity:
    try:
        identity = read_meta(db, "generation", "identity")
        if identity is not None:
            return _identity(identity)
    except sqlite3.Error as exc:
        if write_busy(exc):
            raise StateBusy("Mode B generation identity is busy") from exc
        raise StateError("Invalid Mode B generation identity") from exc
    except ValueError as exc:
        raise StateError("Invalid Mode B generation identity") from exc
    raise StateError("Missing Mode B generation identity")


def _install_ddl(db: sqlite3.Connection) -> None:
    _execute_ddl(db, DDL)


def _execute_ddl(db, ddl):
    for statement in ddl.split(";"):
        if statement.strip():
            db.execute(statement)


def _objects(db: sqlite3.Connection) -> tuple:
    return tuple(tuple(row) for row in db.execute("""
        SELECT type,name,tbl_name,sql FROM main.sqlite_schema ORDER BY type,name
    """))


@lru_cache(maxsize=2)
def _published_objects(ddl=DDL) -> tuple:
    if sqlite3.sqlite_version_info < (3, 38, 0):
        raise StateError("Mode B requires SQLite 3.38 or newer with JSON support")
    try:
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("SELECT json_valid('{}')").fetchone()
            _execute_ddl(db, ddl)
            return _objects(db)
    except sqlite3.Error as exc:
        raise StateError("SQLite cannot install the Mode B STRICT/JSON schema") from exc


@lru_cache(maxsize=1)
def schema_digest() -> str:
    # SQLite stores canonical object headers and omits the enclosing statement separators.
    return sha256(dump_json(_published_objects()).encode("utf-8")).hexdigest()


@lru_cache(maxsize=1)
def v1_schema_digest() -> str:
    return sha256(dump_json(_published_objects(V1_DDL)).encode("utf-8")).hexdigest()


@lru_cache(maxsize=1)
def _additive_objects() -> frozenset:
    with closing(sqlite3.connect(":memory:")) as db:
        _install_ddl(db)
        ensure_additive_indexes(db)
        return frozenset(_objects(db)).difference(_published_objects())


def _validate_objects(db, published=None):
    objects = _objects(db)
    registered = _additive_objects()
    if tuple(obj for obj in objects if obj not in registered) != (published or _published_objects()):
        raise StateError("Unrecognized Mode B SQLite schema")
    return registered.intersection(objects)


def schema_fence(db):
    """Allow live handles to see exactly the registered CREATE INDEX transitions."""
    original_cookie = db.execute("PRAGMA main.schema_version").fetchone()[0]
    original_indexes = _validate_objects(db)
    accepted = {original_cookie}

    def matches(connection):
        cookie = connection.execute("PRAGMA main.schema_version").fetchone()[0]
        if cookie in accepted:
            return True
        try:
            indexes = _validate_objects(connection)
        except StateError:
            return False
        if original_indexes <= indexes and cookie == original_cookie + len(indexes - original_indexes):
            accepted.add(cookie)
            return True
        return False

    return matches


def _validate_header(db, version):
    if (db.execute("PRAGMA main.application_id").fetchone()[0] != APPLICATION_ID
            or db.execute("PRAGMA main.user_version").fetchone()[0] != version
            or db.execute("PRAGMA main.page_size").fetchone()[0] != 4096):
        raise StateError("Unrecognized Mode B SQLite schema")


def validate_modeb_v1_schema(db: sqlite3.Connection) -> GenerationIdentity:
    """Read-only recognition for classification and offline maintenance only."""
    try:
        _validate_header(db, V1_SCHEMA_VERSION)
        _validate_objects(db, _published_objects(V1_DDL))
        identity = None
        for ns, key, raw in db.execute("SELECT ns,k,value FROM state_meta"):
            value = load_json(raw)
            if (ns, key) == ("generation", "identity"):
                if type(value) is not dict:
                    raise ValueError("Invalid generation identity")
                identity = _identity(value, expected_format=V1_FORMAT, digest=v1_schema_digest())
            else:
                validate_meta(ns, key, value)
                if ((ns, key) == ("host", "last-failure/grok")
                        or ns == "policy" and key.startswith("override/") and value["provider"] == "grok"):
                    raise ValueError("Unknown v1 provider")
        if identity is None:
            raise StateError("Missing Mode B generation identity")
        return identity
    except (ValueError, sqlite3.Error) as exc:
        if write_busy(exc):
            raise StateBusy("Mode B SQLite schema is busy") from exc
        raise StateError("Invalid Mode B v1 SQLite schema or metadata") from exc


def validate_modeb_schema(db: sqlite3.Connection) -> GenerationIdentity:
    try:
        _validate_header(db, SCHEMA_VERSION)
        _validate_objects(db)
        identity = read_identity(db)
        for ns, key, value in db.execute("SELECT ns,k,value FROM state_meta"):
            validate_meta(ns, key, load_json(value))
        return identity
    except (ValueError, sqlite3.Error) as exc:
        if write_busy(exc):
            raise StateBusy("Mode B SQLite schema is busy") from exc
        raise StateError("Invalid Mode B SQLite schema or metadata") from exc


def install_modeb_schema(
    db: sqlite3.Connection, *, lock_dev: int, lock_ino: int,
    root_id: str | None = None, state_root_id: str | None = None,
) -> GenerationIdentity:
    """Install into the exclusively held, empty private database."""
    if (db.in_transaction or _objects(db) or db.execute("PRAGMA application_id").fetchone()[0]
            or db.execute("PRAGMA user_version").fetchone()[0]):
        raise StateError("Mode B install requires an empty database")
    identity = _identity(asdict(GenerationIdentity(
        FORMAT, root_id or str(uuid4()), state_root_id or str(uuid4()), 1, lock_dev, lock_ino, schema_digest(),
    )))
    db.execute("PRAGMA page_size=4096")
    db.execute("PRAGMA foreign_keys=ON")
    if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
        raise StateError("Mode B requires a WAL-backed database")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("BEGIN IMMEDIATE")
    try:
        db.execute(f"PRAGMA application_id={APPLICATION_ID}")
        db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        _install_ddl(db)
        ensure_additive_indexes(db)
        write_meta(db, "generation", "identity", asdict(identity))
        validate_modeb_schema(db)
        db.commit()
    except BaseException:
        db.rollback()
        raise
    return identity

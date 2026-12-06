"""Usage tables installed by the state initializer in its schema transaction."""

AGY_RECHECK = """state='unknown_unsettled' AND next_due_at IS NULL
    AND json_extract(detail_json,'$.reasons[0]')='agy prompt result has no valid totalTokens'
    AND json_extract(detail_json,'$.prompt_usage_components_checked') IS NULL"""

_QUEUE_OBJECTS = (
    """CREATE TABLE IF NOT EXISTS usage_pending (
        operation_id TEXT PRIMARY KEY NOT NULL REFERENCES usage_due(operation_id) ON DELETE CASCADE,
        revision INTEGER NOT NULL, notified_at TEXT NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS usage_pending_order ON usage_pending(notified_at,operation_id)",
    "CREATE INDEX IF NOT EXISTS usage_scan_due ON usage_scan(next_due_at,operation_id) WHERE next_due_at IS NOT NULL",
    f"CREATE INDEX IF NOT EXISTS usage_scan_agy_recheck ON usage_scan(operation_id) WHERE {AGY_RECHECK}",
)

# Install the triggers on service startup. A generation rebuild can copy the
# queue as ordinary rows alongside usage_due and usage_scan.
_QUEUE_TRIGGERS = (
    *(f"""CREATE TRIGGER IF NOT EXISTS usage_mark_{event} AFTER {command} ON usage_due
          BEGIN
            INSERT INTO usage_pending VALUES(new.operation_id,new.revision,new.notified_at)
            ON CONFLICT(operation_id) DO UPDATE SET revision=excluded.revision,notified_at=excluded.notified_at;
          END"""
      for event, command in (("insert", "INSERT"), ("revision", "UPDATE OF revision"))),
    *(f"""CREATE TRIGGER IF NOT EXISTS usage_clear_{event} AFTER {command} ON usage_scan
          BEGIN
            DELETE FROM usage_pending WHERE operation_id=new.operation_id AND revision=new.scanned_revision;
          END"""
      for event, command in (("insert", "INSERT"), ("revision", "UPDATE OF scanned_revision"))),
)


def ensure_usage_queue(state):
    with state.read() as db:
        if db.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name='usage_clear_revision'").fetchone():
            return
    with state.write() as db:
        for ddl in (*_QUEUE_OBJECTS, *_QUEUE_TRIGGERS):
            db.execute(ddl)


_DDL = """
CREATE TABLE usage_due (
  operation_id TEXT PRIMARY KEY NOT NULL REFERENCES operation(operation_id),
  revision INTEGER NOT NULL CHECK(revision>0), notified_at TEXT NOT NULL, terminal_evidence_ref TEXT,
  reason TEXT NOT NULL CHECK(reason IN ('native_terminal','not_sent','observation_ended'))
);
CREATE VIEW usage_input AS
  SELECT q.operation_id,t.task_id,t.provider,t.workspace,t.project_key,o.prompt_text,o.prompt_sha256,p.phase AS send_state,
    r.turn_id,r.session_key,r.connection_id,r.session_prompt_seq,r.prompt_rpc_json,r.native_binding_json,
    r.terminal_kind,r.terminal_at,r.terminal_seq,
    a.home_ref,s.native_session_id,s.log_root_ref,s.identity_evidence_json,
    q.revision,q.reason,q.terminal_evidence_ref,q.notified_at
  FROM usage_due q JOIN operation o USING(operation_id) JOIN task t ON t.task_id=o.task_id
  JOIN action p ON p.operation_id=o.operation_id AND p.kind='prompt'
  LEFT JOIN turn r USING(operation_id) LEFT JOIN attachment a ON a.connection_id=r.connection_id
  LEFT JOIN native_session s ON s.session_key=r.session_key;
CREATE TABLE usage_scan (
  operation_id TEXT PRIMARY KEY NOT NULL REFERENCES usage_due(operation_id), scanned_revision INTEGER NOT NULL DEFAULT 0,
  next_due_at TEXT, state TEXT NOT NULL, detail_json TEXT NOT NULL
);
CREATE TABLE usage_stream (
  source_id INTEGER PRIMARY KEY, source_kind TEXT NOT NULL CHECK(source_kind IN ('kimi-wire','dsh-v4','codex-rollout','claude-jsonl'{agy_source})),
  provider TEXT NOT NULL CHECK(provider=CASE source_kind WHEN 'kimi-wire' THEN 'kimi' WHEN 'dsh-v4' THEN 'dsh'
    WHEN 'codex-rollout' THEN 'codex' WHEN 'claude-jsonl' THEN 'claude-code'{agy_case} END),
  native_scope TEXT NOT NULL, session_key TEXT, frontier_json TEXT, claim_token TEXT, claim_until TEXT,
  CHECK((claim_token IS NULL)=(claim_until IS NULL)), UNIQUE(source_kind,native_scope),
  UNIQUE(source_id,provider), UNIQUE(source_id,provider,session_key),
  FOREIGN KEY(session_key,provider) REFERENCES native_session(session_key,provider)
);
CREATE TABLE usage_turn_binding (
  source_id INTEGER NOT NULL, provider TEXT NOT NULL, session_key TEXT NOT NULL,
  native_turn_json TEXT NOT NULL CHECK(json_valid(native_turn_json) AND json_type(native_turn_json) IN ('integer','text')),
  native_prompt_json TEXT, task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT NOT NULL UNIQUE,
  evidence_json TEXT NOT NULL, PRIMARY KEY(source_id,native_turn_json),
  CHECK((provider='dsh' AND native_prompt_json IS NULL) OR ({prompt_provider} AND native_prompt_json IS NOT NULL
    AND json_valid(native_prompt_json) AND json_type(native_prompt_json) IN ('integer','text'))),
  UNIQUE(source_id,native_turn_json,task_id,operation_id,turn_id),
  FOREIGN KEY(source_id,provider,session_key) REFERENCES usage_stream(source_id,provider,session_key),
  FOREIGN KEY(task_id,provider) REFERENCES task(task_id,provider),
  FOREIGN KEY(task_id,operation_id,turn_id,session_key) REFERENCES turn(task_id,operation_id,turn_id,session_key)
);
CREATE INDEX usage_binding_prompt ON usage_turn_binding(source_id,native_prompt_json);
CREATE TABLE usage_record (
  usage_id INTEGER PRIMARY KEY, source_id INTEGER NOT NULL, native_unit_key TEXT NOT NULL, provider TEXT NOT NULL,
  task_id TEXT, operation_id TEXT, turn_id TEXT, native_turn_json TEXT, native_prompt_json TEXT,
  model TEXT, native_at TEXT, time_basis TEXT NOT NULL, billing_dimensions_json TEXT NOT NULL,
  raw_counts_json TEXT NOT NULL, token_parts_json TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('observed','settled','partial','conflict')), reason_json TEXT NOT NULL,
  UNIQUE(source_id,native_unit_key), FOREIGN KEY(source_id,provider) REFERENCES usage_stream(source_id,provider),
  FOREIGN KEY(source_id,native_turn_json,task_id,operation_id,turn_id)
    REFERENCES usage_turn_binding(source_id,native_turn_json,task_id,operation_id,turn_id),
  CHECK((task_id IS NULL AND operation_id IS NULL AND turn_id IS NULL)
        OR (task_id IS NOT NULL AND operation_id IS NOT NULL AND turn_id IS NOT NULL AND native_turn_json IS NOT NULL))
);
CREATE INDEX usage_by_task ON usage_record(task_id,operation_id,turn_id);
CREATE INDEX usage_by_time ON usage_record(native_at,provider);
CREATE INDEX usage_by_provider_time ON usage_record(provider,native_at);
CREATE INDEX usage_task_project ON task(COALESCE(NULLIF(project_key,''),workspace),task_id);
CREATE TABLE usage_evidence (
  usage_id INTEGER NOT NULL REFERENCES usage_record(usage_id), body_sha256 TEXT NOT NULL, file_rel TEXT NOT NULL,
  locator_json TEXT NOT NULL, prefix_bytes INTEGER, prefix_sha256 TEXT,
  PRIMARY KEY(usage_id,body_sha256,locator_json)
);
CREATE TABLE usage_scope (
  scope_key TEXT PRIMARY KEY NOT NULL, source_id INTEGER REFERENCES usage_stream(source_id),
  project_key TEXT, run_key TEXT, phase_key TEXT, binding_json TEXT NOT NULL, state TEXT NOT NULL, reason_json TEXT NOT NULL
);
CREATE TABLE usage_scope_record (
  scope_key TEXT NOT NULL REFERENCES usage_scope(scope_key), usage_id INTEGER NOT NULL REFERENCES usage_record(usage_id),
  role TEXT NOT NULL CHECK(role IN ('baseline','selected')), PRIMARY KEY(scope_key,usage_id)
);
CREATE INDEX usage_scope_project ON usage_scope(project_key,scope_key);
CREATE INDEX usage_scope_member ON usage_scope_record(usage_id,role,scope_key);
"""

DDL = _DDL.format(agy_source="", agy_case="", prompt_provider="provider='kimi'")
V026_DDL = _DDL.format(
    agy_source=",'agy-acp'", agy_case=" WHEN 'agy-acp' THEN 'agy'", prompt_provider="provider IN ('kimi','agy')",
) + ";\n".join((*_QUEUE_OBJECTS, ""))

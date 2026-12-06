"""Core schema. The usage component supplies its own definitions."""

_DDL = """
CREATE TABLE state_meta (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1), root_id TEXT NOT NULL UNIQUE,
  install_epoch INTEGER NOT NULL CHECK(install_epoch>0)
);
CREATE TABLE task (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL UNIQUE,
  provider TEXT NOT NULL CHECK(provider IN ('kimi','dsh'{agy})), workspace TEXT NOT NULL, project_key TEXT NOT NULL,
  startup_json TEXT NOT NULL, created_at TEXT NOT NULL, owner_epoch INTEGER NOT NULL DEFAULT 0, owner_id TEXT,
  current_operation_id TEXT, active_operation_id TEXT, revision INTEGER NOT NULL DEFAULT 0,
  received_seq INTEGER, durable_seq INTEGER, consumed_seq INTEGER,
  head_json TEXT NOT NULL, UNIQUE(task_id,provider),
  CHECK(active_operation_id IS NULL OR (current_operation_id IS NOT NULL AND active_operation_id=current_operation_id)),
  FOREIGN KEY(task_id,current_operation_id) REFERENCES operation(task_id,operation_id) DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY(task_id,active_operation_id) REFERENCES operation(task_id,operation_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX task_provider_page ON task(provider,seq DESC);
CREATE TABLE operation (
  operation_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, provider TEXT NOT NULL,
  kind TEXT NOT NULL CHECK(kind IN ('dispatch','followup')), request_key TEXT NOT NULL, fingerprint TEXT NOT NULL,
  prompt_text TEXT NOT NULL, prompt_sha256 TEXT NOT NULL, accepted_at TEXT NOT NULL,
  outcome_json TEXT NOT NULL, UNIQUE(provider,kind,request_key), UNIQUE(task_id,operation_id),
  FOREIGN KEY(task_id,provider) REFERENCES task(task_id,provider)
);
CREATE TABLE native_session (
  session_key TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, provider TEXT NOT NULL, home_ref TEXT NOT NULL,
  native_session_id TEXT NOT NULL, log_root_ref TEXT NOT NULL, identity_evidence_json TEXT NOT NULL,
  UNIQUE(provider,home_ref,native_session_id), UNIQUE(task_id,session_key,home_ref), UNIQUE(session_key,provider),
  FOREIGN KEY(task_id,provider) REFERENCES task(task_id,provider)
);
CREATE TABLE attachment (
  connection_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL REFERENCES task(task_id),
  owner_epoch INTEGER NOT NULL, home_ref TEXT NOT NULL, session_key TEXT, opened_at TEXT NOT NULL, facts_json TEXT NOT NULL,
  UNIQUE(task_id,owner_epoch), UNIQUE(task_id,connection_id), UNIQUE(task_id,session_key,connection_id),
  FOREIGN KEY(task_id,session_key,home_ref) REFERENCES native_session(task_id,session_key,home_ref)
);
CREATE TABLE turn (
  turn_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL UNIQUE,
  session_key TEXT NOT NULL, connection_id TEXT NOT NULL, session_prompt_seq INTEGER NOT NULL CHECK(session_prompt_seq>0),
  prompt_rpc_json TEXT NOT NULL CHECK(json_valid(prompt_rpc_json) AND json_type(prompt_rpc_json) IN ('integer','text')),
  native_binding_json TEXT NOT NULL, terminal_kind TEXT, terminal_at TEXT, terminal_seq INTEGER, outcome_json TEXT NOT NULL,
  answer_characters INTEGER NOT NULL CHECK(answer_characters>=0), answer_sha256 TEXT NOT NULL,
  UNIQUE(task_id,operation_id,turn_id,session_key), UNIQUE(session_key,session_prompt_seq),
  UNIQUE(task_id,operation_id,turn_id), UNIQUE(connection_id,prompt_rpc_json),
  FOREIGN KEY(task_id,operation_id) REFERENCES operation(task_id,operation_id),
  FOREIGN KEY(task_id,session_key,connection_id) REFERENCES attachment(task_id,session_key,connection_id)
);
CREATE TABLE native_member (
  task_id TEXT NOT NULL REFERENCES task(task_id), first_seq INTEGER NOT NULL,
  file_rel TEXT NOT NULL, byte_offset INTEGER NOT NULL, byte_length INTEGER NOT NULL, sha256 TEXT NOT NULL,
  record_count INTEGER NOT NULL CHECK(record_count>0), PRIMARY KEY(task_id,first_seq), UNIQUE(file_rel,byte_offset)
);
CREATE TABLE native_event (
  task_id TEXT NOT NULL, seq INTEGER NOT NULL, member_first_seq INTEGER NOT NULL, member_ordinal INTEGER NOT NULL,
  connection_id TEXT NOT NULL, operation_id TEXT, turn_id TEXT, origin TEXT NOT NULL, direction TEXT NOT NULL,
  rpc_id_json TEXT, time_utc TEXT NOT NULL, disposition TEXT NOT NULL, PRIMARY KEY(task_id,seq),
  FOREIGN KEY(task_id,member_first_seq) REFERENCES native_member(task_id,first_seq),
  FOREIGN KEY(task_id,connection_id) REFERENCES attachment(task_id,connection_id),
  FOREIGN KEY(task_id,operation_id) REFERENCES operation(task_id,operation_id),
  CHECK(turn_id IS NULL OR operation_id IS NOT NULL),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES turn(task_id,operation_id,turn_id)
);
CREATE TABLE answer_chunk (
  turn_id TEXT NOT NULL REFERENCES turn(turn_id), from_char INTEGER NOT NULL, to_char INTEGER NOT NULL,
  body TEXT NOT NULL, PRIMARY KEY(turn_id,from_char), CHECK(to_char>from_char)
);
CREATE TABLE interaction (
  request_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  native_rpc_json TEXT NOT NULL, method TEXT NOT NULL, generation INTEGER NOT NULL, review_json TEXT NOT NULL, state TEXT NOT NULL,
  UNIQUE(turn_id,native_rpc_json), UNIQUE(task_id,operation_id,turn_id,request_id),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES turn(task_id,operation_id,turn_id)
);
CREATE TABLE permission_snapshot (
  request_id TEXT NOT NULL REFERENCES interaction(request_id), sha256 TEXT NOT NULL, file_rel TEXT NOT NULL,
  bytes INTEGER NOT NULL, characters INTEGER NOT NULL, through_seq INTEGER NOT NULL, update_count INTEGER NOT NULL,
  binding_json TEXT NOT NULL, PRIMARY KEY(request_id,sha256)
);
CREATE TABLE permission_tool_event (
  turn_id TEXT NOT NULL REFERENCES turn(turn_id), tool_call_id TEXT NOT NULL,
  task_id TEXT NOT NULL, seq INTEGER NOT NULL,
  PRIMARY KEY(turn_id,tool_call_id,seq), UNIQUE(task_id,seq),
  FOREIGN KEY(task_id,seq) REFERENCES native_event(task_id,seq)
);
CREATE TABLE action (
  action_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT, request_id TEXT,
  kind TEXT NOT NULL CHECK(kind IN ('prompt','reply','cancel','close')), scope_key TEXT NOT NULL UNIQUE,
  attempt_no INTEGER NOT NULL CHECK(attempt_no>=0), fingerprint TEXT NOT NULL, target_json TEXT NOT NULL, receipt_json TEXT,
  phase TEXT NOT NULL CHECK(phase IN ('intent','attempting','not_sent','sent','confirmed','unknown')),
  CHECK((kind='reply' AND request_id IS NOT NULL AND turn_id IS NOT NULL) OR (kind<>'reply' AND request_id IS NULL)),
  FOREIGN KEY(task_id,operation_id) REFERENCES operation(task_id,operation_id),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES turn(task_id,operation_id,turn_id),
  FOREIGN KEY(task_id,operation_id,turn_id,request_id) REFERENCES interaction(task_id,operation_id,turn_id,request_id)
);
CREATE UNIQUE INDEX one_prompt_action ON action(operation_id) WHERE kind='prompt';
CREATE TABLE call_audit (
  invocation_id TEXT PRIMARY KEY NOT NULL, published_seq INTEGER UNIQUE, connection_id TEXT NOT NULL,
  rpc_id_json TEXT, tool TEXT NOT NULL, provider TEXT, task_id TEXT, operation_id TEXT, turn_id TEXT,
  input_sha256 TEXT, input_ref TEXT, timing_json TEXT NOT NULL, output_json TEXT NOT NULL
);
CREATE INDEX call_provider_page ON call_audit(provider,published_seq DESC);
CREATE INDEX call_operation_errors ON call_audit(operation_id)
  WHERE json_type(output_json,'$.audit_errors')='array';
CREATE INDEX call_latest_failure ON call_audit(json_extract(output_json,'$.audit_failure_at_ns') DESC)
  WHERE json_type(output_json,'$.audit_errors')='array';
CREATE INDEX call_provider_latest_failure
  ON call_audit(provider,json_extract(output_json,'$.audit_failure_at_ns') DESC)
  WHERE json_type(output_json,'$.audit_errors')='array';
CREATE INDEX codex_respond_audit ON call_audit(
  task_id,operation_id,turn_id,
  json_extract(output_json,'$.action_id'),json_extract(output_json,'$.delivery.attempt_no'),
  lower(json_extract(output_json,'$.client_meta.threadId')),published_seq DESC
)
  WHERE provider='kimi' AND tool='respond' AND published_seq IS NOT NULL
    AND json_extract(output_json,'$.client_info.name')='codex-mcp-client';
CREATE TABLE host_subscription (
  ticket TEXT PRIMARY KEY NOT NULL, host TEXT NOT NULL CHECK(host IN ('claude','codex'{acp_hosts})), host_session TEXT,
  origin_invocation_id TEXT NOT NULL REFERENCES call_audit(invocation_id),
  task_id TEXT NOT NULL, operation_id TEXT NOT NULL, binding_json TEXT NOT NULL,
  CHECK(host='claude' OR host_session IS NOT NULL), UNIQUE(host,origin_invocation_id), UNIQUE(host,host_session,operation_id),
  FOREIGN KEY(task_id,operation_id) REFERENCES operation(task_id,operation_id)
);
CREATE UNIQUE INDEX one_claude_observer ON host_subscription(operation_id) WHERE host='claude';
CREATE TABLE host_event (
  ticket TEXT NOT NULL REFERENCES host_subscription(ticket), event_key TEXT NOT NULL, event_revision TEXT NOT NULL,
  orig_ref_json TEXT NOT NULL, observed_json TEXT NOT NULL, delivery_claim_json TEXT, consumption_json TEXT,
  PRIMARY KEY(ticket,event_key,event_revision)
);
CREATE TABLE codex_turn (
  seq INTEGER PRIMARY KEY, host_session TEXT NOT NULL, host_context TEXT NOT NULL,
  turn_id TEXT NOT NULL, phase TEXT NOT NULL CHECK(phase IN ('busy','continuing','idle','interrupted','unpaired')),
  UNIQUE(host_session,host_context,turn_id)
);
CREATE INDEX codex_current_turn ON codex_turn(host_session,host_context,seq DESC);
CREATE TABLE host_delivery (
  notification_id TEXT PRIMARY KEY NOT NULL, host TEXT NOT NULL, host_session TEXT NOT NULL,
  active INTEGER NOT NULL CHECK(active IN (0,1)), phase TEXT NOT NULL, host_receipt_id TEXT,
  turn_seq INTEGER NOT NULL REFERENCES codex_turn(seq), claimed_ns INTEGER NOT NULL, evidence_json TEXT NOT NULL
);
CREATE UNIQUE INDEX one_codex_reminder ON host_delivery(host_session) WHERE host='codex' AND active=1;
CREATE TABLE host_wait (
  invocation_id TEXT NOT NULL, task_id TEXT NOT NULL, host_session TEXT NOT NULL, connection_id TEXT NOT NULL,
  PRIMARY KEY(invocation_id,task_id)
);
CREATE INDEX host_wait_by_session ON host_wait(host_session);
CREATE INDEX host_wait_by_connection ON host_wait(connection_id);
CREATE INDEX codex_read_audit ON call_audit(published_seq)
  WHERE json_type(output_json,'$.host_observations')='array'
    AND json_extract(output_json,'$.client_info.name')='codex-mcp-client';
CREATE TABLE codex_read_frontier (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1), published_seq INTEGER NOT NULL
);
"""

DDL = _DDL.format(agy="", acp_hosts="")
NATIVE_TERMINAL_INDEX = """
CREATE INDEX IF NOT EXISTS native_event_terminal_tool ON native_event(turn_id, seq DESC)
WHERE disposition IN ('tool_call_update','interaction_request');
"""
V026_DDL = _DDL.format(agy=",'agy'", acp_hosts=",'kimi','dsh'") + NATIVE_TERMINAL_INDEX

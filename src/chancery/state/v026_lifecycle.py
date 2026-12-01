"""Keep existing native projections and the shared ledger in one commit."""


def _prompts(actions, operations):
    return f"""
    CREATE TRIGGER v026_{actions}_capacity AFTER UPDATE OF phase,receipt_json ON {actions}
      WHEN NEW.kind='prompt'
    BEGIN
      UPDATE v026_capacity
      SET state=CASE NEW.phase WHEN 'not_sent' THEN 'released'
                               WHEN 'unknown' THEN 'held_unknown'
                               WHEN 'attempting' THEN 'held_unknown' ELSE 'held' END,
          released_at=CASE WHEN NEW.phase='not_sent' THEN strftime('%Y-%m-%dT%H:%M:%fZ','now') END,
          release_basis=CASE WHEN NEW.phase='not_sent' THEN 'not_sent' END,
          release_evidence_json=CASE WHEN NEW.phase='not_sent'
              THEN json_object('action_id',NEW.action_id,'attempt_no',NEW.attempt_no) END
      WHERE operation_id=NEW.operation_id AND task_id=NEW.task_id
        AND provider=(SELECT provider FROM {operations} WHERE operation_id=NEW.operation_id)
        AND state IN ('held','held_unknown');
    END;
    """


def _turns(turns, operations):
    return f"""
    CREATE TRIGGER v026_{turns}_configuration AFTER INSERT ON {turns}
    BEGIN
      INSERT OR IGNORE INTO v026_turn_configuration(provider,task_id,operation_id,turn_id,
             requested_json,thread_settings_json,effective_json)
      SELECT provider,task_id,operation_id,NEW.turn_id,'{{}}','{{}}','{{}}' FROM v026_operation
      WHERE task_id=NEW.task_id AND operation_id=NEW.operation_id
        AND provider=(SELECT provider FROM {operations} WHERE operation_id=NEW.operation_id);
    END;

    CREATE TRIGGER v026_{turns}_terminal AFTER UPDATE OF terminal_kind ON {turns}
      WHEN OLD.terminal_kind IS NULL AND NEW.terminal_kind IS NOT NULL AND NEW.terminal_at IS NOT NULL
    BEGIN
      INSERT OR IGNORE INTO v026_native_terminal(provider,task_id,operation_id,turn_id,kind,observed_at,evidence_json)
      SELECT provider,task_id,operation_id,turn_id,NEW.terminal_kind,NEW.terminal_at,
             json_object('terminal_seq',NEW.terminal_seq,'connection_id',NEW.connection_id)
      FROM v026_turn_configuration WHERE task_id=NEW.task_id AND operation_id=NEW.operation_id AND turn_id=NEW.turn_id
        AND provider=(SELECT provider FROM {operations} WHERE operation_id=NEW.operation_id);
      UPDATE v026_capacity SET state='released',released_at=NEW.terminal_at,release_basis='native_terminal',
             release_evidence_json=json_object('turn_id',NEW.turn_id,'terminal_seq',NEW.terminal_seq)
      WHERE task_id=NEW.task_id AND operation_id=NEW.operation_id AND state IN ('held','held_unknown')
        AND provider=(SELECT provider FROM {operations} WHERE operation_id=NEW.operation_id);
    END;
    """


DDL = (
    _prompts("action", "operation") + _prompts("codex_action", "codex_operation")
    + _turns("turn", "operation") + _turns("codex_task_turn", "codex_operation")
)

DDL += """
CREATE TRIGGER v026_action_close AFTER UPDATE OF phase,receipt_json ON action
  WHEN NEW.kind='close'
BEGIN
  UPDATE v026_task_close
  SET native_state=CASE
      WHEN json_extract(NEW.receipt_json,'$.native_receipt.native_session_closed')=1 THEN 'closed'
      WHEN NEW.phase IN ('not_sent','unknown','confirmed') THEN 'unconfirmed'
      ELSE native_state END
  WHERE task_id=NEW.task_id AND operation_id=NEW.operation_id AND native_state<>'closed';
END;

CREATE TRIGGER v026_codex_outcome_capacity AFTER UPDATE OF outcome_json ON codex_operation
  WHEN json_extract(NEW.outcome_json,'$.native_prompt_send_unknown')=1
BEGIN
  UPDATE v026_capacity SET state='held_unknown'
  WHERE provider='codex' AND task_id=NEW.task_id AND operation_id=NEW.operation_id AND state='held';
END;
"""

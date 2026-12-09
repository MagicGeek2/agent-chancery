"""Load the retained records used to render a full task page."""

from collections import defaultdict
import json

from chancery.state.codex_observation import end_basis_from_observation
from .records import action_binding, has_steer_storage, legacy_answer_check


def _rows(db, table, column, keys, *, order="", where=""):
    placeholders = ",".join("?" for _ in keys)
    return db.execute(f"SELECT * FROM {table} WHERE {column} IN ({placeholders}) {where} {order}", keys)


class PageRecords:
    def __init__(self, db, refs):
        self._json = {}
        self.operations = {}
        self.turns = {}
        self.actions = {}
        self.pending = defaultdict(list)
        self.nonblank = set()
        self.answer_end = {}
        self.repairs = set()
        self.steer_storage = False
        self.close_actions = {}
        self.business = {}
        self.selections = {}
        self.closes = {}
        for codex in (False, True):
            ids = [op for task, op in refs if (task["provider"] == "codex") == codex]
            if ids:
                self._provider_records(db, ids, codex=codex)
        close_ids = {close_id for task, _ in refs if task["provider"] == "dsh"
                     and (close_id := self.load_json(task["head_json"]).get("close_action_id"))}
        if close_ids:
            self.close_actions = {row["action_id"]: row for row in _rows(db, "action", "action_id", tuple(close_ids))}
        self._shared_records(db, refs)

    def _provider_records(self, db, ids, *, codex):
        operation, turn, action, interaction, chunks = (
            ("codex_operation", "codex_task_turn", "codex_action", "codex_interaction", "codex_answer_chunk")
            if codex else ("operation", "turn", "action", "interaction", "answer_chunk")
        )
        self.operations.update(((codex, row["operation_id"]), row) for row in _rows(db, operation, "operation_id", ids))
        turns = list(_rows(db, turn, "operation_id", ids))
        self.turns.update(((codex, row["operation_id"]), row) for row in turns)
        scopes = [f"{kind}:{op}" for op in ids for kind in ("prompt", "cancel")]
        self.actions.update(((codex, row["scope_key"]), row) for row in _rows(db, action, "scope_key", scopes))
        if turns:
            for row in _rows(db, interaction, "turn_id", [row["turn_id"] for row in turns],
                             where="AND state='pending'", order="ORDER BY rowid"):
                self.pending[codex, row["turn_id"]].append(row)
        legacy = [row["turn_id"] for row in turns if row["answer_characters"] and legacy_answer_check(
            "codex" if codex else "acp", row, json.loads(row["outcome_json"]),
        )[1]]
        if legacy:
            for row in _rows(db, chunks, "turn_id", legacy):
                if row["body"].strip():
                    self.nonblank.add((codex, row["turn_id"]))
        if codex:
            self._codex_records(db, ids, turns)

    def _codex_records(self, db, ids, turns):
        self.steer_storage = has_steer_storage(db)
        if self.steer_storage and db.execute("SELECT 1 FROM v025_steer LIMIT 1").fetchone() is not None:
            from . import codex_steering

            # Include repairs for older operations of the same task.
            keys = tuple(self.operations[True, op]["task_id"] for op in ids if (True, op) in self.operations)
            self.repairs.update(row["task_id"] for row in codex_steering.legacy_rejections(db, keys))
            self.repairs.update(row["task_id"] for row in codex_steering.turns_with_unprojected_conflicts(db, keys))
        terminal = [row["turn_id"] for row in turns if row["terminal_kind"]]
        if terminal and db.execute("""
            SELECT 1 FROM sqlite_schema WHERE type='table' AND name='codex_answer_observation'
        """).fetchone() is not None:
            for row in _rows(db, "codex_answer_observation", "turn_id", terminal):
                turn = self.turns.get((True, row["operation_id"]))
                if turn is not None and row["task_id"] == turn["task_id"] and row["turn_id"] == turn["turn_id"]:
                    self.answer_end[row["turn_id"]] = end_basis_from_observation(row)

    def _shared_records(self, db, refs):
        values = ",".join("(?,?,?)" for _ in refs)
        params = [value for task, op in refs for value in (task["provider"], task["task_id"], op)]
        for row in db.execute(f"""
            WITH page(provider,task_id,operation_id) AS (VALUES {values})
            SELECT p.task_id,p.operation_id,p.provider,c.native_state,c.operation_id AS close_operation_id,
                   s.operation_id AS saved_operation_id,s.route_id,s.selection_json,
                   (SELECT route_id FROM v026_operation AS first
                    WHERE first.provider=s.provider AND first.task_id=s.task_id ORDER BY rowid LIMIT 1) AS origin_route_id,
                   b.state,b.reason,json_extract(b.evidence_json,'$.source_ref') AS source_ref,
                   json_extract(b.evidence_json,'$.binding.turn_id') AS business_turn_id
            FROM page p
            LEFT JOIN v026_task_close c USING(provider,task_id)
            LEFT JOIN v026_operation s ON (s.provider,s.task_id,s.operation_id)=(p.provider,p.task_id,p.operation_id)
            LEFT JOIN v026_business_outcome b ON (b.provider,b.task_id,b.operation_id)=(p.provider,p.task_id,p.operation_id)
        """, params):
            key = row["provider"], row["task_id"]
            if row["native_state"] is not None:
                self.closes[key] = {"native_state": row["native_state"], "operation_id": row["close_operation_id"]}
            if row["saved_operation_id"] is not None:
                self.selections[(*key, row["operation_id"])] = row
            if row["state"] is not None:
                self.business[(*key, row["operation_id"])] = row

    def load_json(self, text):
        if text not in self._json:
            self._json[text] = json.loads(text)
        return self._json[text]

    def close_action(self, task_facts, operation_id):
        action = self.close_actions.get(task_facts.get("close_action_id"))
        if action is not None and action_binding(action)[0] == operation_id:
            return action

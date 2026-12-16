"""Decode paginated history and reconcile final messages for a single native turn."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field

from .connection import CodexError
from .progress import contains_credentials


TERMINAL_STATES = {"completed", "failed", "interrupted"}
MESSAGE_PHASES = {"commentary", "partial_answer", "final_answer"}
HISTORY_METHODS = {"thread/turns/list", "thread/items/list", "thread/items/read"}
AMBIGUOUS_FINAL = "native_final_answer_ambiguous"
HistoryRPC = Callable[[str, dict], tuple[dict, dict]]


def text_id(value) -> bool:
    return isinstance(value, str) and bool(value)


def optional_strings(value: dict, keys: tuple[str, ...]) -> bool:
    return all(value.get(key) is None or isinstance(value[key], str) for key in keys)


def _invalid(ref, message: str) -> CodexError:
    return CodexError("native_history_invalid", message, native_record_ref=ref)


def _page(result: dict, ref: dict, cursors: set[str]) -> tuple[list, str | None]:
    data = result.get("data")
    cursor = result.get("nextCursor")
    if not isinstance(data, list) or (cursor is not None and not isinstance(cursor, str)):
        raise _invalid(ref, "Codex returned an invalid history page")
    if cursor is not None:
        if cursor in cursors:
            raise _invalid(ref, "Codex repeated a history cursor")
        cursors.add(cursor)
    return data, cursor


def _pages(rpc: HistoryRPC, method: str, params: dict) -> Iterator[tuple[list, dict]]:
    cursors: set[str] = set()
    while True:
        result, ref = rpc(method, params)
        if result.get("threadId", params["threadId"]) != params["threadId"]:
            raise _invalid(ref, "Codex history belongs to another thread")
        data, cursor = _page(result, ref, cursors)
        yield data, ref
        if cursor is None:
            break
        params = {**params, "cursor": cursor}


def _turn_facts(turn: dict) -> tuple:
    status = turn.get("status")
    clocks = tuple(turn[key] if type(turn.get(key)) is int else None for key in ("startedAt", "completedAt"))
    return (status if isinstance(status, str) else None, *clocks)


def list_turns(rpc: HistoryRPC, thread_id: str, turns: dict[str, tuple[dict, dict]]) -> None:
    types: dict[str, dict[str, str]] = {}
    for page, ref in _pages(rpc, "thread/turns/list", {"threadId": thread_id, "itemsView": "notLoaded"}):
        additions = {}
        for entry in page:
            if not isinstance(entry, dict) or not text_id(entry.get("id")):
                raise _invalid(ref, "Codex history contains a turn without a native ID")
            ident = entry["id"]
            previous = additions.get(ident) or turns.get(ident)
            if previous is not None and _turn_facts(previous[0]) != _turn_facts(entry):
                raise _invalid(ref, "Codex history contains conflicting copies of a turn")
            if isinstance(entry.get("items"), list):
                by_item = types.setdefault(ident, {})
                for item in entry["items"]:
                    if isinstance(item, dict) and text_id(item.get("id")) and text_id(item.get("type")):
                        if by_item.setdefault(item["id"], item["type"]) != item["type"]:
                            raise _invalid(ref, "Codex turn history contains conflicting item types")
            if previous is None:
                additions[ident] = (entry, ref)
        turns.update(additions)


@dataclass(frozen=True)
class HistoryItem:
    item: dict
    ref: dict
    output_deferred: bool

    @classmethod
    def from_entry(cls, entry: dict, ref: dict) -> HistoryItem:
        # An absent flag is the regular list shape. An invalid explicit
        # value cannot certify that the saved text is complete.
        return cls(entry["item"], ref, entry.get("outputDeferred", False) is not False)

    @property
    def text(self) -> str | None:
        value = self.item.get("text")
        return value if isinstance(value, str) else None

    def agrees_with_complete(self, phase, text: str) -> bool:
        if self.item.get("phase") != phase:
            return False
        if self.output_deferred:
            return self.text is None or text.startswith(self.text)
        return self.text == text


ItemScan = tuple[dict[str, HistoryItem], dict]


def read_persisted_item(result: dict, ref: dict, thread_id: str, turn_id: str, item_id: str) -> HistoryItem | None:
    data = result["data"]
    if result.get("threadId", thread_id) != thread_id or (data and (
        len(data) != 1 or data[0]["turnId"] != turn_id or data[0]["item"]["id"] != item_id
        or data[0]["item"]["type"] != "agentMessage"
    )):
        raise _invalid(ref, "Codex returned an item outside the requested final answer")
    return HistoryItem.from_entry(data[0], ref) if data else None


def _merge_deferred_item(earlier: HistoryItem, incoming: HistoryItem) -> HistoryItem:
    if earlier.output_deferred != incoming.output_deferred:
        deferred, complete = (earlier, incoming) if earlier.output_deferred else (incoming, earlier)
        if complete.text is None:
            return deferred
        if deferred.agrees_with_complete(complete.item.get("phase"), complete.text):
            return complete
    else:
        older_text, newer_text = earlier.text or "", incoming.text or ""
        if newer_text.startswith(older_text):
            return incoming
        if older_text.startswith(newer_text):
            return earlier
    raise _invalid(incoming.ref, "Codex history contains conflicting copies of a deferred item")


@dataclass
class ItemPages:
    """Validate the same item envelopes for both inline and deferred history reads."""

    thread_id: str
    turn_id: str
    next_cursor: str | None = None
    cursors: set[str] = field(default_factory=set)
    items: dict[str, HistoryItem] = field(default_factory=dict)
    verify_client_ids: bool = False

    def params(self) -> dict:
        params = {"threadId": self.thread_id, "turnId": self.turn_id}
        if self.next_cursor is not None:
            params["cursor"] = self.next_cursor
        return params

    def accept(self, result: dict, ref: dict) -> bool:
        if result.get("threadId", self.thread_id) != self.thread_id:
            raise _invalid(ref, "Codex history belongs to another thread")
        page, cursor = _page(result, ref, self.cursors)
        additions = {}
        for entry in page:
            if not isinstance(entry, dict) or entry.get("turnId") != self.turn_id:
                raise _invalid(ref, "Codex returned an item outside the requested turn")
            item = entry.get("item")
            if not isinstance(item, dict) or not text_id(item.get("id")) or not text_id(item.get("type")):
                raise _invalid(ref, "Codex history contains a malformed item")
            if self.verify_client_ids and item["type"] == "userMessage" and not optional_strings(item, ("clientId",)):
                raise _invalid(ref, "Codex history contains a malformed client message ID")
            ident = item["id"]
            incoming = HistoryItem.from_entry(entry, ref)
            previous = additions.get(ident) or self.items.get(ident)
            if previous is None:
                additions[ident] = incoming
                continue
            if self._item_facts(previous.item) != self._item_facts(item):
                raise _invalid(ref, "Codex history contains conflicting copies of an item")
            if item["type"] == "agentMessage":
                if previous.output_deferred or incoming.output_deferred:
                    additions[ident] = _merge_deferred_item(previous, incoming)
                elif previous.text != incoming.text:
                    raise _invalid(ref, "Codex history contains conflicting copies of an item")
            elif item["type"] == "fileChange" and previous.item.get("changes") != item.get("changes"):
                # A conflicting file scope must not support an approval.
                additions[ident] = HistoryItem(previous.item | {"changes": None}, previous.ref, previous.output_deferred)
        self.items.update(additions)
        self.next_cursor = cursor
        return cursor is None

    def _item_facts(self, item: dict) -> tuple:
        kind = item["type"]
        if kind == "agentMessage":
            phase = item.get("phase")
            return kind, phase if isinstance(phase, str) else None
        if kind == "userMessage" and self.verify_client_ids:
            return kind, item.get("clientId")
        return (kind,)


def list_items(rpc: HistoryRPC, pages: ItemPages, *, on_page=None) -> ItemScan:
    while True:
        result, ref = rpc("thread/items/list", pages.params())
        complete = pages.accept(result, ref)
        if on_page is not None:
            on_page(result, ref)
        if complete:
            return pages.items, ref


@dataclass
class Answer:
    deltas: dict[str, list[str]] = field(default_factory=dict)
    completed: dict[str, tuple[str | None, str, dict]] = field(default_factory=dict)
    conflicting_item: bool = False

    def add_delta(self, params: dict) -> None:
        ident, delta = params.get("itemId"), params.get("delta")
        if not text_id(ident) or not isinstance(delta, str):
            self.conflicting_item = True
            return
        self.deltas.setdefault(ident, []).append(delta)

    def add_item(self, item: dict, ref: dict) -> None:
        ident, phase, text = item.get("id"), item.get("phase"), item.get("text")
        if not text_id(ident) or not isinstance(text, str) or (
            phase is not None and (not isinstance(phase, str) or phase not in MESSAGE_PHASES)
        ):
            self.conflicting_item = True
            return
        earlier = self.completed.setdefault(ident, (phase, text, ref))
        if earlier[:2] != (phase, text):
            self.conflicting_item = True

    def unseparated(self, items: dict[str, HistoryItem], *, from_start: bool) -> str | None:
        if self.conflicting_item:
            return None
        messages = {ident: item for ident, item in items.items() if item.item["type"] == "agentMessage"}
        if any(ident not in messages or not messages[ident].agrees_with_complete(phase, text)
               for ident, (phase, text, _) in self.completed.items()):
            return None
        pieces = []
        for ident, entry in messages.items():
            text = entry.text
            if (entry.output_deferred or text is None or contains_credentials(text)
                    or from_start and ident in self.deltas and "".join(self.deltas[ident]) != text):
                return None
            if text:
                pieces.append(text)
        return "\n\n".join(pieces) if pieces else None

    def resolve(
        self, items: dict[str, HistoryItem], last_ref: dict, *, from_start: bool, hydrated: HistoryItem | None = None,
        steer_states=None, completed=True,
    ) -> dict:
        native = {}
        for ident, entry in items.items():
            item = entry.item
            if item["type"] != "agentMessage":
                continue
            phase = item.get("phase")
            if not isinstance(phase, str) or phase not in MESSAGE_PHASES or (entry.text is None and not entry.output_deferred):
                return {"reason": "native_answer_phase_or_text_unknown", "native_record_ref": entry.ref}
            native[ident] = entry

        # Progress may be absent from the saved items. A saved counterpart
        # still has to agree, and a live final or unknown phase needs its own
        # history entry before the final answer can be attributed.
        if self.conflicting_item or any(
            not native[ident].agrees_with_complete(phase, text) if ident in native
            else phase not in ("commentary", "partial_answer")
            for ident, (phase, text, _) in self.completed.items()
        ):
            return {"reason": "native_answer_source_conflict", "native_record_ref": last_ref}

        finals = [ident for ident, entry in native.items() if entry.item["phase"] == "final_answer"]
        selected = finals
        earlier = []
        steer_conflict = bool(steer_states and "conflict" in steer_states.values())
        if steer_states and finals and not steer_conflict:
            positions = {ident: index for index, ident in enumerate(items)}
            seen = {}
            ambiguous = False
            for ident, entry in items.items():
                client = entry.item.get("clientId")
                if entry.item["type"] != "userMessage" or not text_id(client) or client not in steer_states:
                    continue
                if client in seen or steer_states[client] != "in_turn":
                    ambiguous = True
                seen[client] = positions[ident]
            confirmed = {client for client, state in steer_states.items() if state == "in_turn"}
            if confirmed and not ambiguous and confirmed == seen.keys():
                last_input = max(seen.values())
                earlier = [ident for ident in finals if positions[ident] < last_input]
                selected = [ident for ident in finals if positions[ident] > last_input]
        steered = bool(earlier)
        if completed and len(selected) > 1 and not steer_conflict:
            if from_start and any(ident in self.deltas and not native[ident].output_deferred
                                  and "".join(self.deltas[ident]) != native[ident].text for ident in selected):
                return {"reason": "native_answer_source_conflict", "native_record_ref": last_ref}
            # A deferred tail is not a blank. Verify it before moving back to
            # the previous final, and never skip a conflicting candidate.
            for index in reversed(range(len(selected))):
                ident = selected[index]
                point = hydrated if hydrated and hydrated.item["id"] == ident else None
                answer = self._resolve_final(native, [ident], last_ref, from_start=from_start, hydrated=point)
                if answer.get("reason") != "native_final_answer_blank":
                    earlier.extend(selected[:index])
                    break
        else:
            answer = self._resolve_final(native, selected, last_ref, from_start=from_start, hydrated=hydrated)
        if steer_conflict and answer.get("reason") == AMBIGUOUS_FINAL:
            answer["answer_conflict"] = True
        if steered:
            # Keep the unsteered verdict from the same verified scan. A late
            # conflicting receipt can invalidate the selection without a new read.
            fallback = self._resolve_final(native, finals, last_ref, from_start=from_start)
            fallback.pop("deferred_item", None)
            answer["steer_fallback"] = fallback
        if earlier and "text" in answer:
            answer["earlier_final_answers"] = [
                {"item_id": ident, "native_record_ref": native[ident].ref, "output_deferred": native[ident].output_deferred}
                for ident in earlier if native[ident].output_deferred or (native[ident].text or "").strip()
            ]
        return answer

    def _resolve_final(self, native, final, last_ref, *, from_start, hydrated=None):
        if len(final) != 1:
            reason = "native_final_answer_missing" if not final else AMBIGUOUS_FINAL
            return {"reason": reason, "native_record_ref": last_ref}
        ident = final[0]
        entry = native[ident]
        method = "thread/items/list"
        text, ref = entry.text, entry.ref
        if entry.output_deferred:
            live = self.completed.get(ident)
            if hydrated is not None and live is not None and not hydrated.agrees_with_complete(live[0], live[1]):
                return {"reason": "native_answer_source_conflict", "native_record_ref": hydrated.ref,
                        "method": "thread/items/read"}
            if hydrated is not None and not hydrated.output_deferred and hydrated.text is not None:
                if not entry.agrees_with_complete(hydrated.item.get("phase"), hydrated.text):
                    return {"reason": "native_answer_source_conflict", "native_record_ref": hydrated.ref,
                            "method": "thread/items/read"}
                text, ref, method = hydrated.text, hydrated.ref, "thread/items/read"
            elif from_start and live is not None and live[1]:
                _, text, ref = live
                method = "item/completed"
            else:
                return {"reason": "native_answer_output_deferred", "native_record_ref": entry.ref, "deferred_item": entry}
        if text is None:
            return {"reason": "native_final_answer_missing", "native_record_ref": ref, "method": method}
        if from_start and ident in self.deltas and "".join(self.deltas[ident]) != text:
            return {"reason": "native_answer_source_conflict", "native_record_ref": ref, "method": method}
        if not text.strip():
            return {"reason": "native_final_answer_blank", "native_record_ref": ref,
                    "method": method, "unseparated_text": text}
        return {"text": text, "item_id": ident, "native_record_ref": ref, "method": method}

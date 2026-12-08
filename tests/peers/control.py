"""Build native peer scripts and coordinate their execution from contract tests."""

import json
import re
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Literal, NotRequired, TypedDict


ACP_PROVIDERS = ("kimi", "dsh", "agy")
BINARIES = {provider: Path(__file__).with_name(provider).resolve()
            for provider in (*ACP_PROVIDERS, "codex")}
FIXTURES = Path(__file__).resolve().parent.parent / "fixtures" / "native"
ROOT_ENV = "CHANCERY_PEER_ROOT"
POLL_SECONDS = 0.005
EVENT_TIMEOUT = 30


class _StepMetadata(TypedDict, total=False):
    source: dict[str, object]
    fault: str
    optional_reply: bool


class _RpcStep(_StepMetadata, total=False):
    capture_id: str
    reply_to: str


class ReceiveStep(_RpcStep):
    recv: dict
    exact: NotRequired[bool]
    params_absent: NotRequired[list[str] | tuple[str, ...]]
    capture_params: NotRequired[dict[str, str]]


class _SingleWriter(TypedDict):
    conflict: dict
    source: dict[str, object]


class SendStep(_RpcStep):
    send: dict
    # Extra fields consumed by custom peers for writer arbitration and torn frames.
    single_writer: NotRequired[_SingleWriter]
    spawn_orphan_tool: NotRequired[bool]
    trailing_prefix: NotRequired[str]


class ResponseRule(_RpcStep):
    recv: dict
    send: dict
    exact: NotRequired[bool]
    params_absent: NotRequired[list[str] | tuple[str, ...]]


class RespondStep(_StepMetadata):
    respond_to: ResponseRule


class _Configuration(TypedDict):
    session_id: str
    options: list[dict] | tuple[dict, ...]


class ControlStep(_StepMetadata, total=False):
    """Use exactly one control operation per step."""

    gate: str
    mark: str
    hold_ms: int | float
    raw: str
    raw_hex: str
    stderr: str
    close_stdout: Literal[True]
    exit: int
    configure: _Configuration


# Match the operations dispatched by peer.Peer.run.
_CONTROL_OPERATIONS = ControlStep.__annotations__.keys() - _StepMetadata.__annotations__.keys()
_STEP_SHAPES = {
    **dict.fromkeys(_CONTROL_OPERATIONS, ControlStep),
    "recv": ReceiveStep,
    "send": SendStep,
    "respond_to": RespondStep,
}
_STEP_FIELD_TYPES = {
    **dict.fromkeys(("recv", "send", "source", "respond_to", "configure", "capture_params", "single_writer"), (dict,)),
    **dict.fromkeys(("gate", "mark", "raw", "raw_hex", "stderr", "fault", "capture_id", "reply_to", "trailing_prefix"),
                    (str,)),
    **dict.fromkeys(("exact", "close_stdout", "optional_reply", "spawn_orphan_tool"), (bool,)),
    "hold_ms": (int, float),
    "exit": (int,),
    "params_absent": (list, tuple),
}


def _name(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise ValueError(f"invalid peer file or gate name: {value!r}")
    return value


def _expect_type(field: str, value: object, expected: tuple[type, ...]) -> None:
    if not isinstance(value, expected) or (isinstance(value, bool) and bool not in expected):
        names = " or ".join(kind.__name__ for kind in expected)
        raise TypeError(f"{field} must be {names}, got {type(value).__name__}")


def validate_step(step: object) -> None:
    """Check the peer script shape, leaving native message payloads editable."""
    if not isinstance(step, dict):
        raise TypeError(f"peer step must be a dict, got {type(step).__name__}")
    if unknown := step.keys() - _STEP_FIELD_TYPES.keys():
        raise ValueError(f"unknown peer step keys: {', '.join(sorted(map(repr, unknown)))}")
    operations = step.keys() & _STEP_SHAPES.keys()
    if len(operations) != 1:
        raise ValueError(f"peer step needs exactly one operation, found {sorted(operations)}")
    operation, = operations
    if misplaced := step.keys() - _STEP_SHAPES[operation].__annotations__.keys():
        raise ValueError(f"{operation} step does not support {', '.join(sorted(misplaced))}")

    for field, value in step.items():
        _expect_type(field, value, _STEP_FIELD_TYPES[field])
    for field in ("gate", "fault"):
        if field in step:
            _name(step[field])
    if operation == "close_stdout" and not step[operation]:
        raise ValueError("close_stdout must be True")
    if any(not isinstance(name, str) for name in step.get("params_absent", ())):
        raise TypeError("params_absent must contain strings")
    if any(not isinstance(name, str) or not isinstance(label, str)
           for name, label in step.get("capture_params", {}).items()):
        raise TypeError("capture_params must map strings to strings")

    if operation == "respond_to":
        rule = step[operation]
        _expect_type("respond_to.recv", rule.get("recv"), (dict,))
        _expect_type("respond_to.send", rule.get("send"), (dict,))
        _expect_type("respond_to.recv.method", rule["recv"].get("method"), (str,))
        if not {"result", "error"}.intersection(rule["send"]):
            raise ValueError("respond_to.send must include result or error")
    elif operation == "configure":
        configuration = step[operation]
        _expect_type("configure.session_id", configuration.get("session_id"), (str,))
        _expect_type("configure.options", configuration.get("options"), (list, tuple))


def validate_steps(steps: Iterable[object]) -> None:
    """Validate each step and identify its zero-based position on failure."""
    for index, step in enumerate(steps):
        try:
            validate_step(step)
        except (TypeError, ValueError) as error:
            raise type(error)(f"peer plan step {index}: {error}") from error


def connection_paths(root: Path, provider: str, connection: int) -> tuple[Path, Path]:
    if provider not in BINARIES or type(connection) is not int or connection < 1:
        raise ValueError(f"invalid provider or connection: {provider!r}, {connection!r}")
    base = root / provider
    return base / f"{connection}.json", base / str(connection)


def _codex_success_fault(request: dict, result) -> str | None:
    method = request.get("method")
    if method == "initialize":
        agent = result.get("userAgent") if isinstance(result, dict) else None
        if not isinstance(agent, str) or not agent:
            return "malformed-initialize"
    if method not in {"thread/turns/list", "thread/items/list"}:
        return None
    rows = result.get("data") if isinstance(result, dict) else None
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        return "malformed-history"
    if any(result.get(field) is not None and not isinstance(result[field], str)
           for field in ("nextCursor", "backwardsCursor")):
        return "malformed-history-cursor"
    if method == "thread/turns/list" and any(
        row.get("status") in ("completed", "failed", "interrupted") and row.get("completedAt") is None
        for row in rows
    ):
        return "unconfirmed-history-terminal"
    turn = request.get("params", {}).get("turnId")
    if method == "thread/items/list" and turn is not None and any(row.get("turnId") != turn for row in rows):
        return "wrong-history-turn"
    return None


def _required_fault_steps(provider: str, steps: list[dict]) -> list[dict]:
    requests = {}
    responder_labels = {}
    checked = []
    for index, step in enumerate(steps):
        if "capture_id" in step and "recv" in step:
            requests[step["capture_id"]] = step["recv"]
        if "fault" not in step and not step.get("optional_reply"):
            rule = step.get("respond_to")
            request = rule["recv"] if rule else requests.get(step.get("reply_to"), {})
            reply = (rule or step).get("send", {})
            if rule and "error" in reply:
                step = step | {"fault": f"responder-{index}-error"}
            elif (provider == "codex" and "result" in reply
                  and (fault := _codex_success_fault(request, reply["result"]))):
                label = f"reply-{index}-{fault}"
                if rule and request.get("params", {}).get("cursor") is None:
                    # Missing and null match the same first page, so serving either proves the fault.
                    params = {key: value for key, value in request.get("params", {}).items() if key != "cursor"}
                    key = json.dumps([request["method"], params, reply], sort_keys=True)
                    label = responder_labels.setdefault(key, label)
                step = step | {"fault": label}
        checked.append(step)
    return checked


class PeerControl:
    def __init__(self, root: Path):
        self.root = Path(root).resolve()
        self.required_faults = {}

    @property
    def env(self) -> dict[str, str]:
        return {ROOT_ENV: str(self.root)}

    def plan(self, provider: str, steps: list[dict], *, connection: int = 1) -> None:
        path, _ = connection_paths(self.root, provider, connection)
        if path.exists():
            raise FileExistsError(path)
        steps = list(steps)
        validate_steps(steps)
        steps = _required_fault_steps(provider, steps)
        required = {_name(step["fault"]) for step in steps if "fault" in step}
        path.parent.mkdir(parents=True, exist_ok=True)
        # Tests may prepare a later connection while the previous peer is alive.
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(steps, ensure_ascii=False), encoding="utf-8")
        temporary.replace(path)
        if required:
            self.required_faults[provider, connection] = required

    def unreached_faults(self):
        missed = {}
        for (provider, connection), expected in self.required_faults.items():
            events = self.events(provider, connection=connection)
            hits = {row["fault"] for row in events if row["event"] == "fault_hit"}
            if missing := expected - hits:
                missed[provider, connection] = sorted(missing)
        return missed

    def check_faults(self) -> None:
        missed = self.unreached_faults()
        assert not missed, f"planned native faults did not fire: {missed}"

    def release(self, provider: str, gate: str, *, connection: int = 1) -> None:
        _, path = connection_paths(self.root, provider, connection)
        # Gate markers do not claim connection numbers and may be written early.
        gates = path.parent / f"{connection}-gates"
        gates.mkdir(parents=True, exist_ok=True)
        (gates / _name(gate)).touch()

    def events(self, provider: str, *, connection: int = 1) -> list[dict]:
        _, path = connection_paths(self.root, provider, connection)
        try:
            data = (path / "ledger.jsonl").read_bytes()
        except FileNotFoundError:
            return []
        # Only parse complete entries if a writer is appending concurrently.
        return [json.loads(line) for line in data.split(b"\n")[:-1]]

    def received(self, provider: str, *, connection: int = 1, method: str | None = None) -> list[dict]:
        messages = [event["message"] for event in self.events(provider, connection=connection)
                    if event["event"] == "recv"]
        return [message for message in messages if method is None or message.get("method") == method]

    def wait_for(self, provider: str, predicate, *, connection: int = 1, timeout: float = EVENT_TIMEOUT) -> dict:
        deadline = time.monotonic() + timeout
        _, path = connection_paths(self.root, provider, connection)
        position = 0
        last = "not started"
        while True:
            try:
                ledger = (path / "ledger.jsonl").open("rb")
            except FileNotFoundError:
                ledger = None
            if ledger is not None:
                with ledger:
                    ledger.seek(position)
                    while (line := ledger.readline()).endswith(b"\n"):
                        position += len(line)
                        event = json.loads(line)
                        if predicate(event):
                            return event
                        if event["event"] in {"error", "unexpected"}:
                            raise AssertionError(f"{provider} peer connection {connection}: {event}")
                        last = str(event)[:600]
            if time.monotonic() >= deadline:
                raise AssertionError(f"timed out waiting for {provider} peer connection {connection}: {last}")
            time.sleep(POLL_SECONDS)

    def wait_gate(self, provider: str, gate: str, *, connection: int = 1, timeout: float = EVENT_TIMEOUT) -> dict:
        return self.wait_for(provider, lambda event: event["event"] == "gate_waiting" and event["gate"] == gate,
                             connection=connection, timeout=timeout)


def recording(scenario: str) -> dict:
    path = FIXTURES / f"{_name(scenario.removesuffix('.json'))}.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("format") != "agent-chancery-acp-recording/v1" or data.get("provider") not in ACP_PROVIDERS:
        raise ValueError(f"invalid ACP recording: {path.name}")
    return data


def recorded_steps(*scenarios: str, workspace: Path, strict: bool = False,
                   substitutions: dict[str, str] | None = None, timing: bool = False,
                   negotiate: bool = False) -> list[dict]:
    """Return editable JSON steps for a single recorded connection."""
    if negotiate and (strict or timing):
        raise ValueError("optional configuration requires functional replay without recorded timing")
    steps = []
    connection = None
    for scenario in scenarios:
        data = recording(scenario)
        if connection is None:
            connection = data["connection"]
        elif connection != data["connection"]:
            raise ValueError("each peer plan represents a single recorded connection")

        replacements = {data["workspace"]: str(Path(workspace).resolve()), **(substitutions or {})}
        after_ms = 0
        for frame in data["frames"]:
            if timing and frame["after_ms"] > after_ms:
                steps.append({"hold_ms": frame["after_ms"] - after_ms})
            after_ms = frame["after_ms"]
            message = _replace_text(frame["message"], replacements)
            from_client = frame["direction"] == "client_to_provider"
            step = {"recv" if from_client else "send": message,
                    "source": {"scenario": scenario, "source_seq": frame["source_seq"]}}
            if from_client:
                step["exact"] = strict
                if not strict and message.get("method") == "initialize":
                    message["params"] = {"protocolVersion": message["params"]["protocolVersion"]}
            if "id" in message:
                is_request = "method" in message
                origin = "client" if from_client == is_request else "provider"
                label = f"{connection}:{origin}:{json.dumps(message['id'])}"
                step["capture_id" if is_request else "reply_to"] = label
            steps.append(step)
    if negotiate:
        end, config = _attachment(steps)
        prompt = next(index for index, step in enumerate(steps)
                      if step.get("recv", {}).get("method") == "session/prompt")
        return [*steps[:end], config, *steps[prompt:]]
    return steps


def startup_steps(provider: str, workspace: Path, *, session_id: str | None = None,
                  resume: bool = False, negotiate: bool = True) -> list[dict]:
    """Use a recorded handshake with optional configuration until the next request."""
    scenario = f"{provider}-{'restart' if resume else 'new'}"
    steps = recorded_steps(scenario, workspace=workspace)
    end, config = _attachment(steps)
    steps = steps[:end] + ([config] if negotiate else [])
    if session_id is not None:
        steps = _replace_text(steps, {config["configure"]["session_id"]: session_id})
    return steps


def _attachment(steps: list[dict]) -> tuple[int, dict]:
    attach = next(step for step in steps if step.get("recv", {}).get("method") in
                  {"session/new", "session/load", "session/resume"})
    response_index = next(index for index, step in enumerate(steps)
                          if step.get("reply_to") == attach["capture_id"])
    result = steps[response_index]["send"]["result"]
    session_id = result.get("sessionId", attach["recv"]["params"].get("sessionId"))
    return response_index + 1, {"configure": {"session_id": session_id, "options": result["configOptions"]}}


def _replace_text(value, replacements: dict[str, str]):
    if isinstance(value, str):
        for source, target in replacements.items():
            value = value.replace(source, target)
        return value
    if isinstance(value, dict):
        return {key: _replace_text(item, replacements) for key, item in value.items()}
    if isinstance(value, list):
        return [_replace_text(item, replacements) for item in value]
    return value

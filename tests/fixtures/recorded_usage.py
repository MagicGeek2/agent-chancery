"""Recordings shared by the original-turn and policy tests."""

from hashlib import sha256
import json
from pathlib import Path


RECORDED_USAGE = Path(__file__).resolve().parent / "usage"
USAGE_PROMPT = "Fixture usage round one."
ACCOUNTS = {"kimi": 26_045, "dsh": 5_621}


def publish_native_usage(lab, provider, session):
    """Install the recorded native usage bytes in an isolated provider home."""
    if provider == "kimi":
        config = (RECORDED_USAGE / "kimi-state.json").read_text(encoding="utf-8")
        original = json.loads(config)["id"]
        workspace_hash = sha256(str(lab.workspace).encode()).hexdigest()[:12]
        folder = Path(lab.env["KIMI_CODE_HOME"]) / "sessions" / ("wd_fixture_" + workspace_hash) / session
        stream = folder / "agents" / "main" / "wire.jsonl"
        stream.parent.mkdir(parents=True)
        (folder / "state.json").write_text(config.replace(original, session), encoding="utf-8")
        payload = (RECORDED_USAGE / "kimi-new.wire.jsonl").read_bytes()
    else:
        payload = (RECORDED_USAGE / "dsh-new.session.v4.jsonl").read_bytes()
        original = json.loads(payload.splitlines()[0])["id"]
        project = "-" + str(lab.workspace).replace("/", "-") + "--"
        stream = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / "session.v4.jsonl"
        stream.parent.mkdir(parents=True)
    stream.write_bytes(payload.replace(original.encode(), session.encode())
                       .replace(b"<WORKSPACE>", str(lab.workspace).encode()))

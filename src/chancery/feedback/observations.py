"""User-local model observations. Only explicit confirmation updates the journal."""

from datetime import date
import fcntl
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from uuid import uuid4

from chancery.common import dumps
from chancery.policy.presentation import quote_excerpt
from chancery.text import contains_credentials


_QUEUE = "observations-pending.json"
_JOURNAL = "model-observations.md"
_PRIVATE = re.compile(r"(?:https?://|file:|(?<![\w.-])(?:[A-Za-z]:|~)?[/\\])\S+|[\w.+-]+@[\w.-]+\.[\w-]+", re.I)
_FIELDS = ("scenario", "model_spec", "summary", "evidence_ref")


def _directory(config_dir=None):
    return Path(config_dir or os.getenv("CHANCERY_CONFIG_DIR") or "~/.config/agent-chancery").expanduser().resolve()


def _clean(text):
    if not isinstance(text, str) or not text.strip():
        raise ValueError("Observation fields must contain text.")
    if contains_credentials(text):
        return "[redacted]"
    text = _PRIVATE.sub("[redacted]", " ".join(text.split()))
    return quote_excerpt(text, 500, quoted=False)


def _load(directory):
    path = directory / _QUEUE
    if path.is_symlink():
        raise RuntimeError("The observations queue cannot be a symlink.")
    if not path.exists():
        return []
    try:
        items = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(items, list):
            raise ValueError
        ids = set()
        for item in items:
            if (not isinstance(item, dict) or not re.fullmatch("[0-9a-f]{32}", item["id"])
                    or item["id"] in ids or item["status"] not in ("pending", "confirmed", "dismissed")):
                raise ValueError
            ids.add(item["id"])
            date.fromisoformat(item["date"])
            for key in _FIELDS:
                if key != "evidence_ref" or key in item:
                    item[key] = _clean(item[key])
            if item.keys() - {"id", "date", "status", *_FIELDS}:
                raise ValueError
        return items
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Invalid observations queue.") from exc


def pending(config_dir=None):
    items = [item for item in _load(_directory(config_dir)) if item["status"] == "pending"]
    return {"count": len(items), "items": items}


def _replace(path, content):
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        try:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(stream.name, path)
        finally:
            Path(stream.name).unlink(missing_ok=True)


def _entry(item):
    return (f"\n## {item['date']} · {item['scenario']}\n\n"
            f"- Model — {item['model_spec']}\n- {item['summary']}\n"
            + (f"- Evidence — {item['evidence_ref']}\n" if item.get("evidence_ref") else "")
            + f"<!-- observation {item['id']} -->\n")


def _change(directory, args):
    items = _load(directory)
    if args.operation == "add":
        item = {"id": uuid4().hex, "date": date.fromisoformat(args.date).isoformat(), "status": "pending",
                **{k: _clean(getattr(args, k)) for k in _FIELDS if getattr(args, k) is not None}}
        items.append(item)
    else:
        if bool(args.id) == bool(args.observation_id):
            raise ValueError("Specify one observation ID.")
        item = next((i for i in items if i["id"] == (args.id or args.observation_id)), None)
        if not item or item["status"] != "pending":
            raise ValueError("No pending observation with this ID.")
        item["status"] = "confirmed" if args.operation == "confirm" else "dismissed"
    report = {"operation": args.operation, "applied": args.apply, "id": item["id"],
              "status": item["status"], "item": item}
    if args.operation == "confirm":
        entry = report["entry"] = _entry(item)
        if args.apply:
            journal = directory / _JOURNAL
            previous = journal.read_bytes() if journal.exists() else b""
            # Retry after a crash between the two replacements never appends twice.
            if f"<!-- observation {item['id']} -->".encode() not in previous:
                _replace(journal, previous + entry.encode())
    if args.apply:
        _replace(directory / _QUEUE, (dumps(items) + "\n").encode())
    return report


def run(args):
    directory = _directory(args.config_dir)
    root = Path(args.state_dir).expanduser().resolve()
    try:
        if directory.is_relative_to(root):
            raise ValueError("Use a configuration directory outside the state root.")
        if any((directory / name).is_symlink() for name in (_QUEUE, _JOURNAL)):
            raise ValueError("Observation files cannot be symlinks.")
        if args.operation == "list":
            report = pending(directory)
        elif not args.apply:
            report = _change(directory, args)
        else:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(directory / ".observations.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "r+") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                report = _change(directory, args)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    print(dumps(report))


def register(subparsers):
    parser = subparsers.add_parser("observations", help="manage personal model observations")
    operations = parser.add_subparsers(dest="operation", required=True)
    listing = operations.add_parser("list")
    add = operations.add_parser("add")
    add.add_argument("--date", default=date.today().isoformat())
    add.add_argument("--scenario", required=True)
    add.add_argument("--model-spec", "--model", required=True)
    add.add_argument("--summary", required=True)
    add.add_argument("--evidence-ref")
    confirm = operations.add_parser("confirm")
    dismiss = operations.add_parser("dismiss")
    for action in (confirm, dismiss):
        action.add_argument("observation_id", nargs="?")
        action.add_argument("--id")
    for action in (listing, add, confirm, dismiss):
        action.add_argument("--state-dir", required=True)
        action.add_argument("--config-dir")
        action.add_argument("--json", action="store_true")
        action.add_argument("--apply", action="store_true")
        action.set_defaults(handler=run)

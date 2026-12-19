"""The user-level issue inbox, independent of project state."""

from contextlib import closing, contextmanager
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
import unicodedata
from urllib.parse import unquote
from uuid import uuid4

from chancery.common import ToolError, dumps, fingerprint, is_utf8, utc_now
from chancery.providers import CALLER_HOSTS, EXECUTOR_PROVIDERS


CATEGORIES = ("ux", "protocol", "performance", "notifications", "permissions", "routing", "cli", "docs", "other")
SEVERITIES = ("blocker", "high", "medium", "low")
OPEN_STATUSES = ("open", "triaged", "in_progress")
TRIAGE_STATUSES = (*OPEN_STATUSES, "fixed", "wontfix")
STATUSES = (*TRIAGE_STATUSES, "merged")
FAMILIES = (*sorted(CALLER_HOSTS), "unknown")
# Preserve historical references to caller-only families in the issue inbox.
REF_FAMILIES = {"caller_family": FAMILIES, "provider": tuple(sorted(set(FAMILIES).union(EXECUTOR_PROVIDERS)))}
REF_IDS = ("state_root_id", "invocation_id", "task_id", "operation_id", "turn_id")
REF_FIELDS = (*REF_IDS, "caller_family", "provider", "observed_at")
MAX_REFS = 20
MAX_ID = 2**63 - 1
TEXT_LIMITS = {"title": 120, "symptom": 600, "impact": 400, "repro_hint": 400,
               "fingerprint": 160, "request_key": 160, "resolved_in_version": 80, "resolution_note": 600,
               "merge_note": 600}
REQUIRED = ("title", "category", "severity", "symptom", "impact")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})\Z", re.ASCII)
_CREDENTIAL = re.compile(
    r"\bbearer\s+[^\s`'\"]+|"
    r"(?<![A-Za-z0-9_])(?:[A-Za-z0-9_-]*[-_])?"
    r"(?:(?:api|private|secret)[-_ ]?key|token|password|secret|authorization)"
    r"[\"']?\s*[:=]\s*[^\s,;`]+|"
    r"\b(?:sk-|gh[pousr]_|github_pat_|xox[baprs]-|AIza|AKIA|ASIA)[A-Za-z0-9_-]{4,}|"
    r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+|-----BEGIN [A-Z ]*PRIVATE KEY-----|"
    r"://[^/\s@:]+:[^/\s@]+@", re.IGNORECASE,
)
_PATH_START = r"(?<![\w./~-])"
_PATH_PART = r"[^/\\\s`'\"<>\[\]{}，、。！？；：]+"
# Only replace a home component when its end is unambiguous.
_HOME = re.compile(_PATH_START + r"(?<!:)/(?:Users|home)/\w[\w.-]*(?=/|\Z)", re.IGNORECASE)
_ABSOLUTE = re.compile(
    r"(?<![A-Za-z0-9_])file:/|(?<![A-Za-z0-9_])[A-Za-z]:[\\/]|\\\\[^\\\s]+\\|"
    rf"{_PATH_START}(?:~{_PATH_PART}/|(?<!:)//{_PATH_PART}/|"
    r"/(?:Applications|Library|System|Users|bin|dev|etc|home|opt|private|root|sbin|tmp|usr|var)(?=/|\s|[`'\"]|\Z)|"
    rf"/\.(?=[\w.])|/{_PATH_PART}/+[^/\s`'\"<>])",
    re.IGNORECASE,
)


def _text_rule(length):
    return {"type": "string", "minLength": 1, "maxLength": length}


REPORT_SCHEMA = {
    "type": "object", "additionalProperties": False, "required": list(REQUIRED),
    "properties": {
        **{field: _text_rule(TEXT_LIMITS[field]) for field in
           ("title", "symptom", "impact", "repro_hint", "fingerprint", "request_key")},
        "category": {"enum": list(CATEGORIES)},
        "severity": {"enum": list(SEVERITIES)},
        "evidence_refs": {"type": "array", "items": {
            "type": "object", "additionalProperties": False, "minProperties": 1,
            "properties": {**{field: _text_rule(128) for field in REF_IDS},
                           **{field: {"enum": list(names)} for field, names in REF_FAMILIES.items()},
                           "observed_at": {"type": "string", "format": "date-time", "maxLength": 32}},
        }},
    },
}

_DDL = (
    """CREATE TABLE IF NOT EXISTS issue (
        id INTEGER PRIMARY KEY AUTOINCREMENT, fingerprint TEXT NOT NULL, title TEXT NOT NULL,
        category TEXT NOT NULL, severity TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'open',
        occurrences INTEGER NOT NULL DEFAULT 1, symptom TEXT NOT NULL, impact TEXT NOT NULL, repro_hint TEXT,
        evidence_refs_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
        resolved_in_version TEXT, resolution_note TEXT
    )""",
    "CREATE INDEX IF NOT EXISTS issue_fingerprint ON issue(fingerprint, status, id DESC)",
    """CREATE TABLE IF NOT EXISTS issue_submission (
        request_key TEXT PRIMARY KEY NOT NULL, issue_id INTEGER NOT NULL REFERENCES issue(id),
        merged INTEGER NOT NULL CHECK(merged IN (0,1))
    )""",
)
_MERGE_COLUMNS = {
    "merged_into": "INTEGER REFERENCES issue(id)",
    "merged_at": "TEXT",
    "merged_from_status": "TEXT",
    "merge_note": "TEXT",
}


class IssueError(RuntimeError):
    def __init__(self, message, *, code="invalid_params"):
        super().__init__(message)
        self.code = code


def parse_timestamp(value):
    if isinstance(value, str) and TIMESTAMP.fullmatch(value):
        try:
            return datetime.fromisoformat(value).astimezone(UTC)
        except (ValueError, OverflowError):
            pass
    return None


def safe_identifier(value):
    return isinstance(value, str) and IDENTIFIER.fullmatch(value) is not None and not _CREDENTIAL.search(value)


def _choice(field, value, choices):
    if value not in choices:
        raise IssueError(f"Invalid {field}. Choose from {', '.join(choices)}.")
    return value


def _text(field, value, *, redact_home=False, allow_empty=False):
    limit = TEXT_LIMITS[field]
    if not isinstance(value, str) or len(value) > limit or not is_utf8(value):
        raise IssueError(f"Invalid {field}. Use UTF-8 text of at most {limit} characters.")
    value = value.strip()
    if allow_empty and not value:
        return None
    if not value or any(ord(char) < 32 and char not in "\t\n\r" or ord(char) == 127 for char in value):
        raise IssueError(f"Invalid {field}. A plain-text value is required.")
    decoded = unicodedata.normalize("NFKC", unquote(value))
    if _CREDENTIAL.search(decoded):
        raise IssueError(f"Possible credential in {field}. Remove it before submitting.")
    if redact_home:
        value = _HOME.sub("~", value)
        decoded = unicodedata.normalize("NFKC", unquote(value))
    if _ABSOLUTE.search(decoded):
        raise IssueError(f"Local absolute path in {field}. Use an anonymized path or a placeholder.")
    return value


def _reference(value):
    if not isinstance(value, dict) or not value or value.keys() - set(REF_FIELDS):
        raise IssueError("Each evidence reference must be a nonempty object with only supported fields.")
    for key, item in value.items():
        if key in REF_IDS and not safe_identifier(item):
            raise IssueError(f"Invalid {key}. Use an anonymous identifier from the local record.")
        if key in REF_FAMILIES:
            _choice(key, item, REF_FAMILIES[key])
        if key == "observed_at" and parse_timestamp(item) is None:
            raise IssueError("Invalid observed_at. Use an ISO 8601 timestamp with a time zone.")
    return value


def _recent_refs(refs):
    recent = {}
    for ref in refs:
        key = dumps(ref, sort_keys=True)
        recent.pop(key, None)
        recent[key] = ref
        if len(recent) > MAX_REFS:
            del recent[next(iter(recent))]
    return list(recent.values())


def _issue_id(value):
    if type(value) is not int or not 1 <= value <= MAX_ID:
        raise IssueError("Use a positive issue ID.")
    return value


def _normalize(value):
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def validate_submission(args):
    if not isinstance(args, dict) or args.keys() - REPORT_SCHEMA["properties"].keys():
        raise IssueError("Submit an object with only the supported issue fields.")
    for field in REQUIRED:
        if field not in args:
            raise IssueError(f"Missing required issue field {field}.")
    clean = {field: _text(field, args[field], redact_home=True) for field in
             ("title", "symptom", "impact", "repro_hint") if field in args}
    clean["category"] = _choice("category", args["category"], CATEGORIES)
    clean["severity"] = _choice("severity", args["severity"], SEVERITIES)
    if "fingerprint" in args:
        clean["fingerprint"] = _text("fingerprint", _normalize(_text("fingerprint", args["fingerprint"])))
    else:
        clean["fingerprint"] = fingerprint([clean["category"], _normalize(clean["title"])])
    if "request_key" in args:
        clean["request_key"] = _text("request_key", args["request_key"])
    refs = args.get("evidence_refs", [])
    if not isinstance(refs, list):
        raise IssueError("Use an array of evidence references.")
    clean["evidence_refs"] = _recent_refs(_reference(ref) for ref in refs)
    return clean


def _private(info, *, directory=False):
    kind, mode = (stat.S_ISDIR, 0o700) if directory else (stat.S_ISREG, 0o600)
    return kind(info.st_mode) and info.st_uid == os.getuid() and stat.S_IMODE(info.st_mode) == mode and (
        directory or info.st_nlink == 1
    )


def _enable_wal(db):
    deadline = time.monotonic() + 5
    while db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
        try:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal":
                return
        except sqlite3.OperationalError as exc:
            if (exc.sqlite_errorcode & 255) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
        # Two processes can race to change journal mode on first use.
        if time.monotonic() >= deadline:
            raise IssueError("The issue inbox is busy. Retry with the same request key.", code="issue_unavailable")
        time.sleep(0.01)


def _upgrade_schema(db):
    columns = {row["name"] for row in db.execute("PRAGMA table_info(issue)")}
    for name, definition in _MERGE_COLUMNS.items():
        if name not in columns:
            db.execute(f"ALTER TABLE issue ADD COLUMN {name} {definition}")
    if "merged_into" not in columns:
        db.execute("CREATE INDEX issue_merged_into ON issue(merged_into) WHERE merged_into IS NOT NULL")
        # Also protect retained reports from older CLI versions that update issues by ID.
        db.execute("""CREATE TRIGGER issue_merged_read_only BEFORE UPDATE ON issue
                      WHEN OLD.merged_into IS NOT NULL BEGIN
                          SELECT RAISE(ABORT, 'A merged issue is a retained source report.');
                      END""")

    columns = {row["name"] for row in db.execute("PRAGMA table_info(issue_submission)")}
    if "receipt_status" not in columns:
        db.execute("ALTER TABLE issue_submission ADD COLUMN receipt_status TEXT")
        db.execute("ALTER TABLE issue_submission ADD COLUMN receipt_occurrences INTEGER")
        # Old submissions only kept a link to the issue. Freeze their last available receipt on upgrade.
        db.execute("""UPDATE issue_submission SET (receipt_status, receipt_occurrences) = (
                          SELECT status, occurrences FROM issue WHERE id=issue_submission.issue_id
                      )""")


def _receipt(row, *, replayed):
    # Keep the old response field for callers. Submission itself never merges issues.
    return {"issue_id": row["id"], "status": row["status"], "merged": False,
            "occurrences": row["occurrences"], "fingerprint": row["fingerprint"], "replayed": replayed}


def _issue_row(db, issue_id):
    row = db.execute("SELECT * FROM issue WHERE id=?", (issue_id,)).fetchone() if db is not None else None
    if row is None:
        raise IssueError(f"Issue #{issue_id} was not found.", code="issue_not_found")
    return row


def _unmerged_issue(db, issue_id):
    row = _issue_row(db, issue_id)
    if row["merged_into"] is not None:
        raise IssueError(f"Issue #{issue_id} was already merged into #{row['merged_into']}.")
    return row


def _record(row):
    result = dict(row)
    result["evidence_refs"] = json.loads(result.pop("evidence_refs_json"))
    for field in _MERGE_COLUMNS:
        result.setdefault(field, None)
    return result


class IssueStore:
    def __init__(self, path=None):
        override = path if path is not None else os.environ.get("CHANCERY_ISSUES_DB")
        configured = override if override is not None else "~/.local/state/agent-chancery/issues.sqlite3"
        if not configured:
            raise IssueError("Choose an issues database file.")
        try:
            self.path = Path(configured).expanduser().absolute()
        except (OSError, RuntimeError, ValueError) as exc:
            raise IssueError("Could not resolve the issues database location.") from exc

    def _prepare(self, *, create):
        directory = self.path.parent
        if create:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        elif not os.path.lexists(self.path):
            return False
        if not _private(directory.lstat(), directory=True):
            raise IssueError("The issues database directory must be owned by you and have mode 0700.",
                             code="issue_unavailable")
        if create:
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
            except FileExistsError:
                pass
            else:
                try:
                    os.fchmod(fd, 0o600)
                finally:
                    os.close(fd)
        for suffix in ("", "-wal", "-shm", "-journal"):
            try:
                info = self.path.with_name(self.path.name + suffix).lstat()
            except FileNotFoundError:
                if suffix:
                    continue
                return False
            if not _private(info):
                raise IssueError("The issues database and sidecars must be private regular files with mode 0600.",
                                 code="issue_unavailable")
        return True

    @contextmanager
    def _connection(self, *, write=False, create=False):
        try:
            if not self._prepare(create=create):
                yield None
                return
            mode = "rw" if write else "ro"
            with closing(sqlite3.connect(f"{self.path.as_uri()}?mode={mode}", uri=True, timeout=5)) as db, db:
                db.row_factory = sqlite3.Row
                if not write:
                    db.execute("BEGIN")
                tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
                if tables - {"issue", "issue_submission", "sqlite_sequence"}:
                    raise IssueError("Choose a separate database for the issue inbox.", code="issue_unavailable")
                if write:
                    db.execute("PRAGMA foreign_keys=ON")
                    _enable_wal(db)
                    db.execute("BEGIN IMMEDIATE")
                    if create:
                        for statement in _DDL:
                            db.execute(statement)
                    _upgrade_schema(db)
                yield db
        except (OSError, sqlite3.Error, ValueError) as exc:
            raise IssueError("Could not access the issue inbox. Check the database location and retry with the same "
                             "request key if submitting.", code="issue_unavailable") from exc

    def submit(self, args):
        return self._submit(validate_submission(args))

    def _submit(self, args):
        request_key = args.get("request_key") or uuid4().hex
        with self._connection(write=True, create=True) as db:
            replay = db.execute("""SELECT i.id, i.fingerprint, s.receipt_status AS status,
                                          s.receipt_occurrences AS occurrences
                                   FROM issue_submission s JOIN issue i ON i.id=s.issue_id
                                   WHERE s.request_key=?""", (request_key,)).fetchone()
            if replay is not None:
                return _receipt(replay, replayed=True)
            now = utc_now()
            row = db.execute("""INSERT INTO issue(fingerprint,title,category,severity,symptom,impact,repro_hint,
                                                  evidence_refs_json,created_at,updated_at)
                                VALUES (?,?,?,?,?,?,?,?,?,?) RETURNING id,status,occurrences,fingerprint""", (
                args["fingerprint"], args["title"], args["category"], args["severity"], args["symptom"],
                args["impact"], args.get("repro_hint"), dumps(args["evidence_refs"]), now, now,
            )).fetchone()
            db.execute("""INSERT INTO issue_submission(request_key,issue_id,merged,receipt_status,receipt_occurrences)
                          VALUES (?,?,0,?,?)""", (request_key, row["id"], row["status"], row["occurrences"]))
            return _receipt(row, replayed=False)

    def merge(self, source_ids, *, into, note=None):
        into = _issue_id(into)
        source_ids = list(dict.fromkeys(map(_issue_id, source_ids)))
        if not source_ids:
            raise IssueError("Choose at least one source issue.")
        if into in source_ids:
            raise IssueError("An issue cannot be merged into itself.")
        if note is not None:
            note = _text("merge_note", note, redact_home=True, allow_empty=True)

        with self._connection(write=True) as db:
            target = _unmerged_issue(db, into)
            sources = [_unmerged_issue(db, source_id) for source_id in source_ids]
            for source_id in source_ids:
                if db.execute("SELECT 1 FROM issue WHERE merged_into=? LIMIT 1", (source_id,)).fetchone():
                    raise IssueError(f"Issue #{source_id} already has merged reports. Use it as a merge target.")

            issues = [target, *sources]
            occurrences = sum(issue["occurrences"] for issue in issues)
            severity = min((issue["severity"] for issue in issues), key=SEVERITIES.index)
            refs = _recent_refs(ref for issue in issues for ref in json.loads(issue["evidence_refs_json"]))
            now = utc_now()
            db.execute("""UPDATE issue SET occurrences=?, severity=?, evidence_refs_json=?, updated_at=? WHERE id=?""",
                       (occurrences, severity, dumps(refs), now, into))
            db.executemany("""UPDATE issue SET merged_from_status=status, status='merged',
                                     merged_into=?, merged_at=?, merge_note=? WHERE id=?""",
                           ((into, now, note, source_id) for source_id in source_ids))
            return {"issue_id": into, "status": target["status"], "occurrences": occurrences, "severity": severity,
                    "merged_ids": source_ids, "merged_at": now}

    def show(self, issue_id):
        issue_id = _issue_id(issue_id)
        with self._connection() as db:
            row = _issue_row(db, issue_id)
            issue = _record(row)
            issue["merged_issues"] = []
            if "merged_into" in row.keys():
                issue["merged_issues"] = [_record(source) for source in db.execute(
                    "SELECT * FROM issue WHERE merged_into=? ORDER BY id", (issue_id,),
                )]
            return issue

    def list(self, *, status=None, severity=None, category=None, include_closed=False, limit=50):
        where, params = [], []
        for key, value, choices in (("status", status, STATUSES), ("severity", severity, SEVERITIES),
                                    ("category", category, CATEGORIES)):
            if value is not None:
                where.append(f"{key}=?")
                params.append(_choice(key, value, choices))
        if status is None and not include_closed:
            where.append("status IN ('open','triaged','in_progress')")
        predicate = " WHERE " + " AND ".join(where) if where else ""
        order = "CASE severity WHEN 'blocker' THEN 1 WHEN 'high' THEN 2 WHEN 'medium' THEN 3 ELSE 4 END"
        with self._connection() as db:
            if db is None:
                return []
            return [_record(row) for row in db.execute(f"""SELECT * FROM issue{predicate}
                         ORDER BY {order},occurrences DESC,id DESC LIMIT ?""", (*params, _issue_id(limit)))]

    def update(self, issue_id, *, status=None, severity=None, fixed_in=None, note=None):
        issue_id = _issue_id(issue_id)
        changes = {}
        for key, value, choices in (("status", status, TRIAGE_STATUSES), ("severity", severity, SEVERITIES)):
            if value is not None:
                changes[key] = _choice(key, value, choices)
        for key, value in (("resolved_in_version", fixed_in), ("resolution_note", note)):
            if value is not None:
                changes[key] = _text(key, value, redact_home=True, allow_empty=True)
        if not changes:
            raise IssueError("Choose at least one issue field to update.")
        with self._connection(write=True) as db:
            _unmerged_issue(db, issue_id)
            changes["updated_at"] = utc_now()
            assignments = ",".join(f"{key}=?" for key in changes)
            row = db.execute(f"UPDATE issue SET {assignments} WHERE id=? RETURNING *",
                             (*changes.values(), issue_id)).fetchone()
            return _record(row)


def validate_report_issue(args):
    try:
        return validate_submission(args)
    except IssueError as exc:
        raise ToolError(exc.code, str(exc)) from exc


def report_issue(validated):
    try:
        return IssueStore()._submit(validated)
    except IssueError as exc:
        raise ToolError(exc.code, str(exc)) from exc

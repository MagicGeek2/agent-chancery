"""Read the supported CC Switch schema inside the P3 macOS write guard."""

from collections import Counter
from contextlib import closing
from decimal import Decimal, InvalidOperation
import errno
import fcntl
import json
import math
import os
from pathlib import Path
import plistlib
import re
import select
import sqlite3
import stat
import struct
import subprocess
import sys
import time


BUNDLE = Path("/Applications/CC Switch.app")
VERSION_FIELDS = ("app_version", "build_version", "user_version")
_VERSION_TOKEN = re.compile(
    r"v?[0-9]+(?:\.[0-9]+)*(?:[dabf][0-9]+)?"
    r"(?:-[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)?(?:\+[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)?"
)
_PROVIDER_TYPE_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_URL_SCHEME_RE = re.compile(r"https?://", re.IGNORECASE)
COLUMNS = {
    "app_type": ("TEXT", 1, 2),
    "id": ("TEXT", 1, 1),
    "name": ("TEXT", 1, 0),
    "category": ("TEXT", 0, 0),
    "is_current": ("BOOLEAN", 1, 0),
}
EXTENDED_OPTIONAL_COLUMNS = {
    "cost_multiplier": ("TEXT", "REAL", "NUMERIC", "INTEGER"),
    "provider_type": ("TEXT",),
}
SELECT_CARDS = "SELECT app_type, id, name, category, is_current FROM providers"
FAMILIES = {"codex", "claude", "kimi", "dsh", "grokbuild", "agy"}
CONSENT_SCOPE_V1 = "cards_v1"
CONSENT_SCOPE_V2 = "cards_v2_extended"
CONSENT_TEXT = (
    "你愿意让机枢院从本机 CC Switch 读取卡片清单吗？同意后只读应用类型、卡片 ID、名称、分类和数据库里的当前卡标记。"
    "机枢院也会保存读到的应用版本、构建版本和数据库 user_version。调用方可在 MCP info 中查看读卡状态、原因、版本和观察时间。"
    "卡片数据留在本机清单。"
    "SQLite 按页读取，会经过含凭据的数据页。机枢院不取、不输出凭据，也不复制数据库。"
    "你可以跳过，机枢院仍会用原生接口探测。"
)
CONSENT_TEXT_V2 = (
    "你愿意让机枢院从本机 CC Switch 读取卡片清单吗？同意后只读应用类型、卡片 ID、名称、分类、当前卡标记，"
    "以及可选的标量字段 cost_multiplier 与 provider_type（绝不读取 settings_config、meta、notes 或 website_url）。"
    "机枢院也会保存读到的应用版本、构建版本和数据库 user_version。调用方可在 MCP info 中查看读卡状态、原因、版本和观察时间。"
    "卡片数据留在本机。原始卡名和 ID 仅用于即时显示、身份核对和备注隐私检查，清单只保存脱敏后的卡片信息。"
    "SQLite 按页读取，会经过含凭据的数据页。机枢院不取、不输出凭据，也不复制数据库。"
    "你可以跳过，机枢院仍会用原生接口探测。"
)
WRITE_GUARD = """
(version 1)
(allow default)
(deny file-write*)
(deny file-read-data
  (require-all
    (subpath (param "DATA_DIR"))
    (require-not (literal (param "DB")))
    (require-not (literal (param "WAL")))
    (require-not (literal (param "SHM")))))
"""


def stamps(db):
    result = {}
    for suffix in ("", "-wal", "-shm"):
        path = db.with_name(db.name + suffix)
        try:
            info = path.lstat()
        except FileNotFoundError:
            result[suffix or "db"] = None
        else:
            result[suffix or "db"] = {
                "regular": stat.S_ISREG(info.st_mode), "size": info.st_size, "mtime_ns": info.st_mtime_ns,
                "inode": info.st_ino, "device": info.st_dev,
            }
    return result


def _unknown(reason):
    return {"status": "unknown", "reason": reason, "cards": []}


def sanitize_display_name(raw: object) -> str | None:
    """Validate a human card label verbatim (preserving interior spaces & literal hyphens) while rejecting PII/secrets."""
    if not isinstance(raw, str):
        return None
    text = raw.strip(" ")
    if not text or len(text) > 64:
        return None
    if not text.isprintable() or any(ch in "\t\n\r\v\f\x1b" for ch in text):
        return None
    if "@" in text or _URL_SCHEME_RE.search(text):
        return None
    from chancery.policy.presentation import _contains_credential
    from chancery.text import contains_credentials
    if contains_credentials(text) or _contains_credential(text):
        return None
    return text


def _sanitize_cost_multiplier(raw: object) -> str | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        text = str(raw)
    elif isinstance(raw, str):
        text = raw.strip()
    else:
        return None
    if not text or len(text) > 24:
        return None
    try:
        dec = Decimal(text)
    except InvalidOperation:
        return None
    if not dec.is_finite() or dec <= 0 or dec > Decimal("100"):
        return None
    return format(dec.normalize(), "f")


def _sanitize_provider_type(raw: object) -> str | None:
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    return text if _PROVIDER_TYPE_RE.fullmatch(text) else None


def authorize(action, arg1, arg2, database, origin):
    if origin is not None or database not in (None, "main"):
        return sqlite3.SQLITE_DENY
    allowed = (
        (action == sqlite3.SQLITE_READ and arg1 == "providers" and arg2 in COLUMNS)
        or action == sqlite3.SQLITE_SELECT
        or (action == sqlite3.SQLITE_TRANSACTION and arg1 == "BEGIN")
        or (action == sqlite3.SQLITE_PRAGMA and (arg1, arg2) in {("user_version", None), ("table_info", "providers")})
    )
    return sqlite3.SQLITE_OK if allowed else sqlite3.SQLITE_DENY


def authorize_extended(action, arg1, arg2, database, origin):
    """P3 allowlist adding ONLY scalar cost_multiplier & provider_type; meta/settings_config/notes remain denied."""
    if origin is not None or database not in (None, "main"):
        return sqlite3.SQLITE_DENY
    allowed_cols = set(COLUMNS) | set(EXTENDED_OPTIONAL_COLUMNS)
    allowed = (
        (action == sqlite3.SQLITE_READ and arg1 == "providers" and arg2 in allowed_cols)
        or action == sqlite3.SQLITE_SELECT
        or (action == sqlite3.SQLITE_TRANSACTION and arg1 == "BEGIN")
        or (action == sqlite3.SQLITE_PRAGMA and (arg1, arg2) in {("user_version", None), ("table_info", "providers")})
    )
    return sqlite3.SQLITE_OK if allowed else sqlite3.SQLITE_DENY


def current_card_ids(cards):
    """Return a family snapshot's current identity only if its card IDs (or fingerprints) are unique."""
    ids = set()
    current = []
    for card in cards:
        if not isinstance(card, dict) or type(card.get("db_is_current")) is not bool:
            return None
        ident = card.get("card_id") if isinstance(card.get("card_id"), str) else card.get("card_fp")
        if not isinstance(ident, str) or not ident:
            return None
        ids.add(ident)
        if card["db_is_current"]:
            current.append(ident)
    return set(current) if len(ids) == len(cards) and len(current) <= 1 else None


def _cards(conn, *, include_extended=False):
    # Include every primary key member so (app_type, id) proves unique identity.
    table_rows = conn.execute("PRAGMA table_info(providers)").fetchall()
    columns = {row[1]: (row[2].upper(), row[3], row[5])
               for row in table_rows if row[1] in COLUMNS or row[5]}
    if columns != COLUMNS:
        return _unknown("incompatible_providers_columns")
    all_types = {row[1]: row[2].upper() for row in table_rows}
    extra_cols = []
    if include_extended:
        for col, expected_types in EXTENDED_OPTIONAL_COLUMNS.items():
            if col in all_types and all_types[col] in expected_types:
                extra_cols.append(col)
    if extra_cols:
        select_sql = (
            "SELECT app_type, id, name, category, is_current, "
            + ", ".join(extra_cols)
            + " FROM providers"
        )
    else:
        select_sql = SELECT_CARDS
    cards = []
    for row in conn.execute(select_sql):
        app, card_id, name, category, current = row[:5]
        if (not all(isinstance(item, str) for item in (app, card_id, name))
                or (category is not None and not isinstance(category, str))
                or type(current) is not int or current not in (0, 1)):
            return _unknown("incompatible_card_values")
        if app in FAMILIES:
            card = dict(app_type=app, card_id=card_id, name=name, category=category,
                        db_is_current=bool(current))
            if extra_cols:
                extras = dict(zip(extra_cols, row[5:], strict=True))
                if "cost_multiplier" in extras:
                    card["cost_multiplier"] = _sanitize_cost_multiplier(extras["cost_multiplier"])
                if "provider_type" in extras:
                    card["provider_type"] = _sanitize_provider_type(extras["provider_type"])
            cards.append(card)
    current = Counter(card["app_type"] for card in cards if card["db_is_current"])
    if any(count > 1 for count in current.values()):
        return _unknown("conflicting_current_cards")
    return {"status": "ok", "cards": cards}


def _wal_index(db):
    """Check Darwin's SQLite WAL_WRITE_LOCK and the two 48-byte WalIndexHdr copies.

    Only the guarded process sees these bytes. Close outside SQLite's connection
    lifetime because closing a descriptor can release process-wide POSIX locks.
    """
    if sys.platform != "darwin":
        return None, False
    try:
        fd = os.open(db.with_name(db.name + "-shm"), os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None, False
    try:
        flock = struct.Struct("qqihh")
        request = flock.pack(120, 1, 0, fcntl.F_WRLCK, os.SEEK_SET)
        locked = flock.unpack(fcntl.fcntl(fd, fcntl.F_GETLK, request))[3] != fcntl.F_UNLCK
        header = os.pread(fd, 96, 0)
        valid = len(header) == 96 and header[:48] == header[48:]
        return header, locked or not valid
    finally:
        os.close(fd)


def guarded_child(db, *, include_extended=False):
    """Run only after the operating system has denied the child all file writes."""
    try:
        before = stamps(db)
        if before["db"] is None:
            return _unknown("missing_database")
        if any(item and not item["regular"] for item in before.values()):
            return _unknown("unexpected_file_type")
        header_before, active_before = _wal_index(db)
        try:
            uri = db.as_uri() + "?mode=ro&cache=private"
            with closing(sqlite3.connect(uri, uri=True, timeout=0, cached_statements=0)) as conn:
                conn.execute("PRAGMA trusted_schema=OFF")
                conn.set_authorizer(authorize_extended if include_extended else authorize)
                conn.execute("BEGIN")
                outcome = _cards(conn, include_extended=include_extended)
                try:
                    outcome["user_version"] = conn.execute("PRAGMA user_version").fetchone()[0]
                except sqlite3.Error:
                    pass  # Version metadata is best effort.
        except sqlite3.Error as exc:
            code = getattr(exc, "sqlite_errorcode", 0) & 0xff
            if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                outcome = _unknown("busy_or_locked")
            elif code == sqlite3.SQLITE_CANTOPEN:
                outcome = _unknown("cannot_open_or_denied")
            else:
                outcome = _unknown("read_or_wal_unavailable")
        header_after, active_after = _wal_index(db)
        after = stamps(db)
    except OSError:
        return _unknown("file_metadata_unavailable")
    if before != after or header_before != header_after:
        outcome = _unknown("files_changed_during_read")
    else:
        outcome["wal_write_active"] = active_before or active_after
    return {**outcome, "before": before, "after": after}


def version_observations(values):
    versions = {}
    for key in ("app_version", "build_version"):
        value = values.get(key)
        if isinstance(value, str) and len(value) <= 64 and _VERSION_TOKEN.fullmatch(value):
            versions[key] = value
    if type(user_version := values.get("user_version")) is int:
        versions["user_version"] = user_version
    return versions


def _bundle_versions(bundle):
    try:
        with (bundle / "Contents" / "Info.plist").open("rb") as stream:
            metadata = plistlib.load(stream)
    except Exception:
        # Any failure decoding the optional plist leaves bundle versions unknown.
        return {}
    if not isinstance(metadata, dict):
        return {}
    return version_observations({"app_version": metadata.get("CFBundleShortVersionString"),
                                 "build_version": metadata.get("CFBundleVersion")})


def _guard_command(db, flag):
    return ["/usr/bin/sandbox-exec", "-D", f"DATA_DIR={db.parent}", "-D", f"DB={db}",
            "-D", f"WAL={db}-wal", "-D", f"SHM={db}-shm", "-p", WRITE_GUARD,
            sys.executable, "-I", "-B", __file__, flag, str(db)]


class GuardedMonitorReader:
    """One monitor thread owns the pipes. Only interpreter startup is shared across events.

    The child opens a fresh read-only transaction for each consent-scoped request and
    holds no SQLite handles while idle. A partial reply must never serve a later event.
    """

    def __init__(self, db):
        self.db = db
        self._child = None

    def close(self):
        child, self._child = self._child, None
        if child is not None:
            with child:
                child.kill()

    def _line(self, deadline, timeout):
        fd = self._child.stdout.fileno()
        poller = select.poll()
        poller.register(fd, select.POLLIN | select.POLLHUP | select.POLLERR)
        reply = bytearray()
        while not reply.endswith(b"\n"):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired("guarded monitor", timeout)
            try:
                if not poller.poll(math.ceil(remaining * 1000)):
                    continue
                chunk = os.read(fd, 65536)
            except OSError as exc:
                if exc.errno == errno.EINTR:
                    continue
                raise
            if not chunk:
                raise OSError("Guarded reader closed its pipe")
            if len(reply) + len(chunk) > 4 * 1024 * 1024:
                raise ValueError("Guarded reader reply too large")
            reply.extend(chunk)
        return reply

    def start(self, timeout):
        from chancery.native.env import clean_child_env

        if self._child is None:
            self._child = subprocess.Popen(
                _guard_command(self.db, "--guarded-monitor"), env=clean_child_env(),
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            )
            try:
                if self._line(time.monotonic() + timeout, timeout) != b"ready\n":
                    raise ValueError("Invalid guarded reader greeting")
            except (OSError, ValueError, subprocess.SubprocessError):
                self.close()
                raise

    def request(self, db, timeout, include_extended):
        if self.db != db:
            raise ValueError("Guarded reader database changed")
        if self._child is not None and self._child.poll() is not None:
            self.close()  # A child lost while idle must not consume the next switch.
        self.start(max(timeout, 2.5))
        deadline = time.monotonic() + timeout
        try:
            self._child.stdin.write(b"2" if include_extended else b"1")
            self._child.stdin.flush()
            report = json.loads(self._line(deadline, timeout))
            if not isinstance(report, dict):
                raise ValueError("Invalid guarded reader reply")
            return report
        except (OSError, ValueError, subprocess.SubprocessError):
            self.close()
            raise


def read_cards(*, timeout, db=None, bundle=BUNDLE, switching=False, include_extended=False, monitor_reader=None):
    from chancery.native.env import clean_child_env

    if sys.platform != "darwin":
        return _unknown("unsupported_platform")
    if switching:
        return _unknown("switch_in_progress")
    db = db if db is not None else Path.home() / ".cc-switch" / "cc-switch.db"
    versions = _bundle_versions(bundle)
    try:
        if db.parent.resolve() != db.parent:
            return {**_unknown("unverified_database_directory"), **versions}
        before = stamps(db)
        if monitor_reader is None:
            child_flag = "--guarded-child-extended" if include_extended else "--guarded-child"
            result = subprocess.run(
                _guard_command(db, child_flag),
                capture_output=True, check=True, timeout=timeout, env=clean_child_env(),
            )
            report = json.loads(result.stdout)
        else:
            report = monitor_reader.request(db, timeout, include_extended)
        after = stamps(db)
        if before != after or report.get("before", before) != before or report.get("after", after) != after:
            report = _unknown("files_changed_during_read")
        return {**report, **versions, "before": before, "after": after}
    except subprocess.TimeoutExpired:
        return {**_unknown("timeout"), **versions}
    except (OSError, TypeError, ValueError, subprocess.SubprocessError):
        return {**_unknown("guard_or_reader_unavailable"), **versions}


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--guarded-monitor":
        print("ready", flush=True)
        while (scope := sys.stdin.buffer.read(1)) in (b"1", b"2"):
            print(json.dumps(guarded_child(Path(sys.argv[2]), include_extended=scope == b"2")), flush=True)
        sys.exit(0)
    if len(sys.argv) != 3 or sys.argv[1] not in ("--guarded-child", "--guarded-child-extended"):
        sys.exit(2)
    ext = sys.argv[1] == "--guarded-child-extended"
    print(json.dumps(guarded_child(Path(sys.argv[2]), include_extended=ext), ensure_ascii=True))

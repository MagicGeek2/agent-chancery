"""Read the supported CC Switch schema inside the P3 macOS write guard."""

from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import plistlib
import re
import sqlite3
import stat
import subprocess
import sys


BUNDLE = Path("/Applications/CC Switch.app")
VERSION_FIELDS = ("app_version", "build_version", "user_version")
_VERSION_TOKEN = re.compile(
    r"v?[0-9]+(?:\.[0-9]+)*(?:[dabf][0-9]+)?"
    r"(?:-[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)?(?:\+[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)?"
)
COLUMNS = {
    "app_type": ("TEXT", 1, 2),
    "id": ("TEXT", 1, 1),
    "name": ("TEXT", 1, 0),
    "category": ("TEXT", 0, 0),
    "is_current": ("BOOLEAN", 1, 0),
}
SELECT_CARDS = "SELECT app_type, id, name, category, is_current FROM providers"
FAMILIES = {"codex", "claude", "kimi", "dsh", "grokbuild", "agy"}
CONSENT_TEXT = (
    "你愿意让机枢院从本机 CC Switch 读取卡片清单吗？同意后只读应用类型、卡片 ID、名称、分类和数据库里的当前卡标记。"
    "机枢院也会保存读到的应用版本、构建版本和数据库 user_version。调用方可在 MCP info 中查看读卡状态、原因、版本和观察时间。"
    "卡片数据留在本机清单。"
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


def current_card_ids(cards):
    """Return a family snapshot's current identity only if its card IDs are unique."""
    if any(not isinstance(card, dict) or not isinstance(card.get("card_id"), str)
           or type(card.get("db_is_current")) is not bool for card in cards):
        return None
    ids = {card["card_id"] for card in cards}
    current = [card["card_id"] for card in cards if card["db_is_current"]]
    return set(current) if len(ids) == len(cards) and len(current) <= 1 else None


def _cards(conn):
    # Include every primary key member so (app_type, id) proves unique identity.
    columns = {row[1]: (row[2].upper(), row[3], row[5])
               for row in conn.execute("PRAGMA table_info(providers)") if row[1] in COLUMNS or row[5]}
    if columns != COLUMNS:
        return _unknown("incompatible_providers_columns")
    cards = []
    for app, card_id, name, category, current in conn.execute(SELECT_CARDS):
        if (not all(isinstance(item, str) for item in (app, card_id, name))
                or (category is not None and not isinstance(category, str))
                or type(current) is not int or current not in (0, 1)):
            return _unknown("incompatible_card_values")
        if app in FAMILIES:
            cards.append(dict(app_type=app, card_id=card_id, name=name, category=category,
                              db_is_current=bool(current)))
    current = Counter(card["app_type"] for card in cards if card["db_is_current"])
    if any(count > 1 for count in current.values()):
        return _unknown("conflicting_current_cards")
    return {"status": "ok", "cards": cards}


def guarded_child(db):
    """Run only after the operating system has denied the child all file writes."""
    try:
        before = stamps(db)
        if before["db"] is None:
            return _unknown("missing_database")
        if any(item and not item["regular"] for item in before.values()):
            return _unknown("unexpected_file_type")
        try:
            uri = db.as_uri() + "?mode=ro&cache=private"
            with closing(sqlite3.connect(uri, uri=True, timeout=0, cached_statements=0)) as conn:
                conn.execute("PRAGMA trusted_schema=OFF")
                conn.set_authorizer(authorize)
                conn.execute("BEGIN")
                outcome = _cards(conn)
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
        after = stamps(db)
    except OSError:
        return _unknown("file_metadata_unavailable")
    if before != after:
        outcome = _unknown("files_changed_during_read")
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


def read_cards(*, timeout, db=None, bundle=BUNDLE, switching=False):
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
        result = subprocess.run(
            ["/usr/bin/sandbox-exec", "-D", f"DATA_DIR={db.parent}", "-D", f"DB={db}",
             "-D", f"WAL={db}-wal", "-D", f"SHM={db}-shm", "-p", WRITE_GUARD,
             sys.executable, "-I", "-B", __file__, "--guarded-child", str(db)],
            capture_output=True, check=True, timeout=timeout, env=clean_child_env(),
        )
        report = json.loads(result.stdout)
        after = stamps(db)
        if before != after or report.get("before", before) != before or report.get("after", after) != after:
            report = _unknown("files_changed_during_read")
        return {**report, **versions, "before": before, "after": after}
    except subprocess.TimeoutExpired:
        return {**_unknown("timeout"), **versions}
    except (OSError, TypeError, ValueError, subprocess.SubprocessError):
        return {**_unknown("guard_or_reader_unavailable"), **versions}


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--guarded-child":
        sys.exit(2)
    print(json.dumps(guarded_child(Path(sys.argv[2])), ensure_ascii=True))

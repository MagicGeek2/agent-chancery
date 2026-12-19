"""Offline Mode B migration. Only a private, checkpointed staging copy is writable."""

from contextlib import closing
from dataclasses import asdict, replace
import os
import sqlite3

from . import DATABASE, StateError
from .generation import modeb_checkpoint, validate_modeb_data
from .modeb_schema import (
    FORMAT, SCHEMA_VERSION, V1_SCHEMA_VERSION, _published_objects, ensure_additive_indexes,
    read_meta, schema_digest, validate_modeb_schema, validate_modeb_v1_schema, write_meta,
)


def offline_identity(db):
    """Recovery may need to verify either side of an interrupted switch."""
    if db.execute("PRAGMA user_version").fetchone()[0] == V1_SCHEMA_VERSION:
        return validate_modeb_v1_schema(db)
    return validate_modeb_schema(db)


def _rebuild(db, table):
    # Keep the original names in all incoming FKs. SQLite ALTER TABLE RENAME
    # would rewrite references and the exact SQL used by the published digest.
    objects = [(kind, sql) for kind, _, owner, sql in _published_objects() if owner == table and sql]
    db.execute(f"CREATE TEMP TABLE saved AS SELECT * FROM main.{table}")
    db.execute(f"DROP TABLE main.{table}")
    db.execute(next(sql for kind, sql in objects if kind == "table"))
    db.execute(f"INSERT INTO main.{table} SELECT * FROM temp.saved")
    db.execute("DROP TABLE temp.saved")
    for kind, sql in objects:
        if kind == "index":
            db.execute(sql)


def upgrade_staged(stage, lock, expected_cut):
    database = stage / "store" / DATABASE
    info = os.fstat(lock)
    with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA temp_store=FILE")
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("BEGIN IMMEDIATE")
        old = validate_modeb_v1_schema(db)
        _rebuild(db, "task")
        _rebuild(db, "call_audit")
        ensure_additive_indexes(db)
        db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        new = replace(old, format=FORMAT, schema_digest=schema_digest(), install_epoch=old.install_epoch + 1,
                      lock_dev=info.st_dev, lock_ino=info.st_ino)
        write_meta(db, "generation", "identity", asdict(new))
        if frontier := read_meta(db, "host", "read-frontier"):
            write_meta(db, "host", "read-frontier", frontier | {"install_epoch": new.install_epoch})
        if validate_modeb_data(db) != (new, expected_cut):
            raise StateError("Mode B upgrade changed the verified cut")
    modeb_checkpoint(database)

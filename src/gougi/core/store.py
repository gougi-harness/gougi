# SPDX-License-Identifier: Apache-2.0
"""SQLite store: WAL mode, single connection, explicit transactions.

All state reads/writes go through Store with an RLock (single process).
Transactions are explicit BEGIN IMMEDIATE/COMMIT/ROLLBACK via
Store.transaction(); every transition + event + outbox row is written
inside one transaction (design v2 section 1).
"""
import datetime
import os
import re
import sqlite3
import threading
from contextlib import closing, contextmanager

from . import migrations

SCHEMA_VERSION = migrations.SCHEMA_VERSION


def now_iso():
    import time
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def shift_iso_timestamp(iso_ts, *, days=0, seconds=0):
    timestamp = datetime.datetime.strptime(iso_ts, "%Y-%m-%dT%H:%M:%SZ")
    shifted = timestamp + datetime.timedelta(days=days, seconds=seconds)
    return shifted.strftime("%Y-%m-%dT%H:%M:%SZ")


def cooling_lanes(db_path=None, now=None):
    """Active lane cooldowns from disk, leak-free (Step 0)."""
    path = db_path or os.environ.get("GOUGI_DB") or "gougi.db"
    if not path or not os.path.exists(path):
        return {}
    try:
        with closing(sqlite3.connect(path, timeout=2.0)) as conn:
            rows = conn.execute(
                "SELECT lane_name, cooldown_until FROM lane_runtime "
                "WHERE cooldown_until > ?", (now or now_iso(),)).fetchall()
            return {lane: until for lane, until in rows}
    except Exception:
        return {}


class Store:
    def __init__(self, db_path):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False,
                                     isolation_level=None)
        self._tx_depth = 0
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        # executescript commits any open transaction first, so the schema
        # script must run outside an explicit transaction (isolation_level=None
        # means each statement autocommits).
        self._conn.executescript(migrations.SCHEMA)
        row = self._conn.execute(
            "SELECT value FROM system_flags WHERE key='schema_version'").fetchone()
        if row is None:
            self._conn.execute(
                "INSERT OR REPLACE INTO system_flags (key, value) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),))
        else:
            cur = int(row[0])
            if cur > SCHEMA_VERSION:
                raise RuntimeError(
                    "schema version mismatch: db=%s code=%s" % (cur, SCHEMA_VERSION))
            if cur < SCHEMA_VERSION:
                self._migrate(cur)

    def _migrate(self, from_version):
        """Apply pending incremental migrations and record the new version.

        One transaction: a crash mid-migration rolls back entirely, and the
        per-statement column guard keeps a replay from failing on
        "duplicate column" if a pre-transaction DB ever half-applied.
        """
        with self.transaction() as cur:
            for version, statements in migrations.pending_migrations(from_version):
                for statement in statements:
                    self._apply_migration_statement(cur, statement)
                cur.execute(
                    "INSERT OR REPLACE INTO system_flags (key, value) "
                    "VALUES ('schema_version', ?)", (str(version),))

    @staticmethod
    def _apply_migration_statement(cur, statement):
        """Run one migration statement, skipping already-applied ADD COLUMNs."""
        match = re.match(
            r"ALTER\s+TABLE\s+[\"'`]?(\w+)[\"'`]?\s+ADD\s+COLUMN\s+[\"'`]?(\w+)",
            statement, re.IGNORECASE)
        if match:
            table, column = match.group(1), match.group(2)
            columns = {row[1] for row in cur.execute(
                "PRAGMA table_info(%s)" % table).fetchall()}
            if column in columns:
                return
        cur.execute(statement)

    @contextmanager
    def transaction(self):
        # Step 0 (2026-12-17): nested transactions via SAVEPOINT
        # (audit #18), rollback on BaseException so KeyboardInterrupt
        # never leaves the shared connection mid-transaction.
        with self._lock:
            c = self._conn
            nested = self._tx_depth > 0
            sp = "_sp_%d" % self._tx_depth
            c.execute("SAVEPOINT %s" % sp if nested else "BEGIN IMMEDIATE")
            self._tx_depth += 1
            try:
                yield c
                c.execute("RELEASE SAVEPOINT %s" % sp if nested else "COMMIT")
            except BaseException:
                try:
                    if nested:
                        c.execute("ROLLBACK TO SAVEPOINT %s" % sp)
                        c.execute("RELEASE SAVEPOINT %s" % sp)
                    else:
                        c.execute("ROLLBACK")
                except Exception:
                    pass
                raise
            finally:
                self._tx_depth -= 1

    def cooling_lanes(self, now=None):
        cutoff = now or now_iso()
        rows = self.fetchall(
            "SELECT lane_name, cooldown_until FROM lane_runtime "
            "WHERE cooldown_until > ?", (cutoff,))
        return {lane: until for lane, until in rows}

    # convenience: execute helper inside caller's transaction
    def execute(self, sql, params=()):
        with self._lock:
            return self._conn.execute(sql, params)

    def execute_many(self, sql, seq):
        with self._lock:
            self._conn.executemany(sql, seq)

    def scalar(self, sql, params=()):
        with self._lock:
            return self._conn.execute(sql, params).fetchone()

    def fetchall(self, sql, params=()):
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def commit(self):
        with self._lock:
            self._conn.commit()

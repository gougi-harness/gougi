# SPDX-License-Identifier: Apache-2.0
import sqlite3
import tests  # noqa: F401  (shared fixture)
import tempfile
import unittest
from pathlib import Path

from gougi.core import migrations
from gougi.core.store import Store


class StoreTest(unittest.TestCase):
    def test_fresh_db_schema_without_media_tables(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "g.db"
            store = Store(str(db))
            del store
            conn = sqlite3.connect(db)
            tables = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            conn.close()
            self.assertIn("cases", tables)
            self.assertIn("plan_nodes", tables)
            self.assertFalse(any(t.startswith("media_") for t in tables))

    def test_migration_chain_is_complete(self) -> None:
        base = min(migrations.MIGRATIONS) - 1
        pending = migrations.pending_migrations(base)
        self.assertEqual([v for v, _ in pending],
                         list(range(base + 1,
                                    migrations.SCHEMA_VERSION + 1)))


if __name__ == "__main__":
    unittest.main()

"""Reproduce the observed lifecycle and migration faults against real SQLite."""
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from booking import Booking
from lifecycle import Lifecycle, MAX_INT, SchemaError
from legacy_migration import import_legacy


class HardeningTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "lifecycle.db"
        self.now = 10

    def model(self):
        return Lifecycle(self.path, lambda: self.now)

    def sql(self, statement, params=()):
        with closing(sqlite3.connect(self.path)) as db, db:
            return db.execute(statement, params).fetchall()

    def v1(self):
        # The accepted historical v1 layout, with its single-unit transitions.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE pools(tenant TEXT,resource TEXT,capacity INTEGER,available INTEGER,
                    PRIMARY KEY(tenant,resource));
                CREATE TABLE requests(tenant TEXT,request TEXT,resource TEXT,state TEXT,expires INTEGER,
                    PRIMARY KEY(tenant,request),FOREIGN KEY(tenant,resource) REFERENCES pools(tenant,resource));
                CREATE TABLE journal(sequence INTEGER PRIMARY KEY,tenant TEXT,request TEXT,previous TEXT,
                    state TEXT,delta INTEGER CHECK(delta IN(-1,0,1)),at INTEGER,
                    FOREIGN KEY(tenant,request) REFERENCES requests(tenant,request));
                PRAGMA user_version=1;
                INSERT INTO pools VALUES('a','gpu',3,2);
                INSERT INTO requests VALUES('a','old','gpu','HELD',25);
                INSERT INTO journal VALUES(1,'a','old',NULL,'HELD',-1,15);
            """)

    def assert_rejected_without_upgrade(self):
        before = self.path.read_bytes()
        with self.assertRaises(SchemaError):
            self.model()
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(self.sql("PRAGMA user_version"), [(1,)])
        self.assertNotIn("quantity", [row[1] for row in self.sql("PRAGMA table_info(requests)")])

    def test_cancelled_history_cannot_overflow_snapshot(self):
        model = self.model()
        model.seed("a", "gpu", MAX_INT)
        for key in ("first", "second"):
            model.hold("a", key, "gpu", 10, quantity=MAX_INT)
            model.cancel("a", key)
        self.assertEqual(model.snapshot("a", "gpu"), {
            "capacity": MAX_INT, "available": MAX_INT,
            "held": 0, "confirmed": 0, "conserved": True})
        self.assertEqual(model.history("a", "first")[-1][2], MAX_INT)

    def test_expired_history_cannot_overflow_snapshot(self):
        model = self.model()
        model.seed("a", "gpu", MAX_INT)
        for key in ("first", "second"):
            model.hold("a", key, "gpu", 1, quantity=MAX_INT)
            self.now += 1
            self.assertEqual(model.expire("a", "gpu"), 1)
        model.hold("a", "latest", "gpu", 5, quantity=MAX_INT)
        self.assertEqual(model.snapshot("a", "gpu")["held"], MAX_INT)
        self.assertTrue(model.snapshot("a", "gpu")["conserved"])

    def test_readers_see_committed_state_while_writer_has_reserved_lock(self):
        model = self.model()
        model.seed("a", "gpu", 2)
        model.hold("a", "key", "gpu", 5)
        connect = sqlite3.connect
        with closing(connect(self.path)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            writer.execute("UPDATE pools SET available=0 WHERE tenant='a'")
            # Avoid a timing assertion: force immediate lock failure if a reader
            # mistakenly requests a writer reservation.
            def no_wait(path, **kwargs):
                kwargs["timeout"] = 0
                return connect(path, **kwargs)
            with patch("lifecycle.sqlite3.connect", side_effect=no_wait):
                self.assertEqual(model.snapshot("a", "gpu")["available"], 1)
                self.assertEqual(model.history("a", "key"), [(None, "HELD", -1, 10)])
            writer.rollback()

    def test_sweep_unknown_pool_has_no_clock_side_effect(self):
        model = self.model()
        self.now = 100
        self.assertEqual(model.expire("a", "absent"), 0)
        self.assertEqual(self.sql("SELECT * FROM tenant_clock"), [])
        self.now = 20
        model.seed("a", "existing", 1)
        self.assertEqual(model.hold("a", "key", "existing", 1).state, "HELD")

    def test_nonempty_table_with_sqlite_like_prefix_is_rejected(self):
        self.sql("CREATE TABLE sqliteXscratch(value)")
        self.sql("INSERT INTO sqliteXscratch VALUES('untouched')")
        before = self.path.read_bytes()
        with self.assertRaises(SchemaError):
            self.model()
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(self.sql("PRAGMA user_version"), [(0,)])

    def test_nonempty_unversioned_view_is_rejected(self):
        self.sql("CREATE VIEW custom AS SELECT 1 AS value")
        with self.assertRaises(SchemaError):
            self.model()
        self.assertEqual(self.sql("SELECT value FROM custom"), [(1,)])
        self.assertEqual(self.sql("PRAGMA user_version"), [(0,)])

    def test_v2_same_table_names_but_wrong_columns_rejected(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE pools(dummy);
                CREATE TABLE requests(dummy);
                CREATE TABLE journal(dummy);
                CREATE TABLE tenant_clock(dummy);
                PRAGMA user_version=2;
            """)
        before = self.path.read_bytes()
        with self.assertRaises(SchemaError):
            self.model()
        self.assertEqual(self.path.read_bytes(), before)

    def test_v2_wrong_primary_key_rejected(self):
        self.model()
        self.sql("DROP TABLE tenant_clock")
        self.sql("CREATE TABLE tenant_clock(tenant TEXT,last INTEGER)")
        with self.assertRaises(SchemaError):
            self.model()

    def test_v2_missing_composite_foreign_key_rejected(self):
        self.model()
        self.sql("DROP TABLE journal")
        self.sql("""CREATE TABLE journal(sequence INTEGER PRIMARY KEY,
            tenant TEXT,request TEXT,previous TEXT,state TEXT,delta INTEGER,at INTEGER)""")
        with self.assertRaises(SchemaError):
            self.model()

    def test_v1_missing_journal_rejected_without_writes(self):
        self.v1()
        self.sql("DELETE FROM journal")
        self.assert_rejected_without_upgrade()

    def test_v1_orphan_null_journal_key_rejected(self):
        self.v1()
        self.sql("INSERT INTO journal VALUES(2,NULL,'old',NULL,'HELD',-1,15)")
        self.assert_rejected_without_upgrade()

    def test_v1_invalid_initial_delta_rejected(self):
        self.v1()
        self.sql("UPDATE journal SET delta=0")
        self.assert_rejected_without_upgrade()

    def test_v1_wrong_terminal_transition_rejected(self):
        self.v1()
        self.sql("UPDATE requests SET state='CONFIRMED'")
        self.sql("INSERT INTO journal VALUES(2,'a','old','HELD','CANCELLED',1,17)")
        self.assert_rejected_without_upgrade()

    def test_v1_expired_before_deadline_rejected(self):
        self.v1()
        self.sql("UPDATE requests SET state='EXPIRED'")
        self.sql("UPDATE pools SET available=3")
        self.sql("INSERT INTO journal VALUES(2,'a','old','HELD','EXPIRED',1,24)")
        self.assert_rejected_without_upgrade()

    def test_v1_clock_regressed_in_terminal_event_rejected(self):
        self.v1()
        self.sql("UPDATE requests SET state='CONFIRMED'")
        self.sql("INSERT INTO journal VALUES(2,'a','old','HELD','CONFIRMED',0,14)")
        self.assert_rejected_without_upgrade()

    def test_v1_duplicate_terminal_event_rejected(self):
        self.v1()
        self.sql("UPDATE requests SET state='CONFIRMED'")
        self.sql("INSERT INTO journal VALUES(2,'a','old','HELD','CONFIRMED',0,17)")
        self.sql("INSERT INTO journal VALUES(3,'a','old','HELD','CONFIRMED',0,17)")
        self.assert_rejected_without_upgrade()

    def test_v1_custom_journal_index_not_silently_discarded(self):
        self.v1()
        self.sql("CREATE INDEX custom_history ON journal(tenant,request)")
        self.assert_rejected_without_upgrade()

    def test_valid_v1_terminal_history_preserved(self):
        self.v1()
        self.sql("UPDATE requests SET state='CONFIRMED'")
        self.sql("INSERT INTO journal VALUES(2,'a','old','HELD','CONFIRMED',0,17)")
        self.now = 20
        model = self.model()
        self.assertEqual(model.history("a", "old"), [
            (None, "HELD", -1, 15), ("HELD", "CONFIRMED", 0, 17)])
        self.assertEqual(model.snapshot("a", "gpu")["confirmed"], 1)
        self.assertEqual(self.sql("PRAGMA user_version"), [(2,)])

    def test_legacy_extra_sqlite_like_table_rejected_and_unchanged(self):
        source = self.root / "original-booking.db"
        Booking(source)
        with closing(sqlite3.connect(source)) as db, db:
            db.execute("CREATE TABLE sqliteXscratch(value)")
        before = source.read_bytes()
        model = self.model()
        with self.assertRaises(SchemaError):
            import_legacy(model, bookings=source)
        self.assertEqual(source.read_bytes(), before)
        self.assertEqual(self.sql("SELECT * FROM pools"), [])


if __name__ == "__main__":
    unittest.main()

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest

from lifecycle import Conflict, Lifecycle, NotFound, SchemaError, Unavailable, MAX_INT


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = str(Path(self.tmp.name) / "lifecycle.db")
        self.now = 10
        self.service = Lifecycle(self.path, lambda: self.now)
        self.service.seed("alpha", "gpu", 2)
        self.service.seed("beta", "gpu", 1)

    def test_schema_version_and_legacy_refusal(self):
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 2)
        legacy = str(Path(self.tmp.name) / "legacy.db")
        with sqlite3.connect(legacy) as db:
            db.execute("CREATE TABLE inventory(tenant, available)")
        with self.assertRaises(SchemaError):
            Lifecycle(legacy, lambda: 10)
        with sqlite3.connect(legacy) as db:
            self.assertEqual(db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall(),
                             [("inventory",)])

    def test_unknown_version_refused(self):
        with sqlite3.connect(self.path) as db:
            db.execute("PRAGMA user_version=9")
        with self.assertRaises(SchemaError):
            Lifecycle(self.path, lambda: 10)

    def test_idempotent_hold_and_conflict(self):
        first = self.service.hold("alpha", "r", "gpu", 5)
        self.assertEqual(first.expires, 15)
        self.now = 11
        self.assertEqual(first, self.service.hold("alpha", "r", "gpu", 30))
        with self.assertRaises(Conflict):
            self.service.hold("alpha", "r", "other", 5)
        self.assertEqual(self.service.snapshot("alpha", "gpu")["available"], 1)
        self.assertEqual(len(self.service.history("alpha", "r")), 1)

    def test_same_key_is_tenant_scoped(self):
        self.service.hold("alpha", "r", "gpu", 5)
        self.service.hold("beta", "r", "gpu", 5)
        self.service.confirm("beta", "r")
        self.assertEqual(self.service.snapshot("alpha", "gpu")["held"], 1)
        self.assertEqual(self.service.snapshot("beta", "gpu")["confirmed"], 1)
        with self.assertRaises(NotFound):
            self.service.confirm("gamma", "r")

    def test_confirm_replay_and_terminal_conflict(self):
        self.service.hold("alpha", "r", "gpu", 5)
        done = self.service.confirm("alpha", "r")
        self.assertEqual(done.state, "CONFIRMED")
        self.assertEqual(self.service.confirm("alpha", "r"), done)
        with self.assertRaises(Conflict):
            self.service.cancel("alpha", "r")
        self.assertEqual(self.service.snapshot("alpha", "gpu")["available"], 1)

    def test_cancel_replay_restores_once_and_key_remains_bound(self):
        self.service.hold("alpha", "r", "gpu", 5)
        cancelled = self.service.cancel("alpha", "r")
        self.assertEqual(cancelled.state, "CANCELLED")
        self.assertEqual(self.service.cancel("alpha", "r"), cancelled)
        self.assertEqual(self.service.hold("alpha", "r", "gpu", 5), cancelled)
        with self.assertRaises(Conflict):
            self.service.confirm("alpha", "r")
        self.assertEqual(self.service.snapshot("alpha", "gpu")["available"], 2)

    def test_expiry_boundary_and_replay(self):
        self.service.hold("alpha", "r", "gpu", 5)
        self.now = 14
        self.assertEqual(self.service.expire("alpha", "gpu"), 0)
        self.now = 15
        result = self.service.confirm("alpha", "r")
        self.assertEqual(result.state, "EXPIRED")
        self.assertEqual(self.service.expire("alpha", "gpu"), 0)
        self.assertEqual(self.service.cancel("alpha", "r"), result)
        self.assertEqual(self.service.snapshot("alpha", "gpu")["available"], 2)

    def test_available_capacity_lazily_reclaimed(self):
        self.service.hold("beta", "r", "gpu", 1)
        with self.assertRaises(Unavailable):
            self.service.hold("beta", "s", "gpu", 2)
        self.now = 11
        self.assertEqual(self.service.hold("beta", "s", "gpu", 2).state, "HELD")
        self.assertEqual(self.service.history("beta", "r")[-1][1], "EXPIRED")
        self.assertTrue(self.service.snapshot("beta", "gpu")["conserved"])

    def test_expiration_scoped_to_tenant_and_pool(self):
        self.service.hold("alpha", "a", "gpu", 1)
        self.service.hold("beta", "b", "gpu", 1)
        self.now = 11
        self.assertEqual(self.service.expire("alpha", "gpu"), 1)
        self.assertEqual(self.service.snapshot("beta", "gpu")["held"], 1)

    def test_restart_and_audit_chain(self):
        self.service.hold("alpha", "r", "gpu", 5)
        reopened = Lifecycle(self.path, lambda: 12)
        reopened.cancel("alpha", "r")
        self.assertEqual(reopened.history("alpha", "r"),
                         [(None, "HELD", -1, 10), ("HELD", "CANCELLED", 1, 12)])
        self.assertTrue(reopened.snapshot("alpha", "gpu")["conserved"])
        with self.assertRaises(NotFound):
            reopened.history("beta", "r")

    def test_failed_journal_rolls_back_mutation(self):
        with sqlite3.connect(self.path) as db:
            db.execute("""CREATE TRIGGER reject_event BEFORE INSERT ON journal
                          BEGIN SELECT RAISE(ABORT,'fault'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.service.hold("alpha", "r", "gpu", 5)
        self.assertEqual(self.service.snapshot("alpha", "gpu")["available"], 2)
        with self.assertRaises(NotFound):
            self.service.history("alpha", "r")
        with sqlite3.connect(self.path) as db:
            db.execute("DROP TRIGGER reject_event")
        self.service.hold("alpha", "r", "gpu", 5)
        with sqlite3.connect(self.path) as db:
            db.execute("""CREATE TRIGGER reject_event BEFORE INSERT ON journal
                          BEGIN SELECT RAISE(ABORT,'fault'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.service.cancel("alpha", "r")
        self.assertEqual(self.service.snapshot("alpha", "gpu")["held"], 1)
        self.assertEqual(self.service.snapshot("alpha", "gpu")["available"], 1)

    def test_concurrent_last_unit(self):
        barrier = threading.Barrier(8)
        def reserve(i):
            barrier.wait(timeout=5)
            try:
                self.service.hold("beta", str(i), "gpu", 10)
                return True
            except Unavailable:
                return False
        with ThreadPoolExecutor(max_workers=8) as pool:
            self.assertEqual(sum(pool.map(reserve, range(8))), 1)
        self.assertTrue(self.service.snapshot("beta", "gpu")["conserved"])

    def test_concurrent_confirmation_cancellation_and_expiry(self):
        self.service.hold("beta", "r", "gpu", 5)
        barrier = threading.Barrier(3)
        def invoke(operation):
            barrier.wait(timeout=5)
            try:
                return operation()
            except Conflict:
                return None
        operations = [lambda: self.service.confirm("beta", "r"),
                      lambda: self.service.cancel("beta", "r"),
                      lambda: self.service.expire("beta", "gpu")]
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(invoke, operations))
        snapshot = self.service.snapshot("beta", "gpu")
        self.assertTrue(snapshot["conserved"])
        self.assertEqual(snapshot["held"], 0)
        self.assertEqual(len(self.service.history("beta", "r")), 2)

    def test_concurrent_at_expiry_boundary_releases_exactly_once(self):
        self.service.hold("beta", "r", "gpu", 5)
        self.now = 15
        barrier = threading.Barrier(3)
        def invoke(operation):
            barrier.wait(timeout=5)
            return operation()
        operations = [lambda: self.service.confirm("beta", "r"),
                      lambda: self.service.cancel("beta", "r"),
                      lambda: self.service.expire("beta", "gpu")]
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(invoke, operations))
        snapshot = self.service.snapshot("beta", "gpu")
        self.assertEqual(snapshot["available"], 1)
        self.assertTrue(snapshot["conserved"])
        self.assertEqual(self.service.history("beta", "r"),
                         [(None, "HELD", -1, 10), ("HELD", "EXPIRED", 1, 15)])

    def test_invalid_inputs_and_clock_overflow(self):
        for ttl in (True, 0, 3601, -1):
            with self.assertRaises(ValueError):
                self.service.hold("alpha", "r", "gpu", ttl)
        for now in (True, -1, MAX_INT):
            self.now = now
            with self.assertRaises(ValueError):
                self.service.hold("alpha", "r", "gpu", 1)
        self.assertEqual(self.service.snapshot("alpha", "gpu")["available"], 2)

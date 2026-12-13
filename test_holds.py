"""Regression and concurrency tests for the standalone hold model."""
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from holds import Holds, MAX_SQLITE_INTEGER


class HoldTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = str(Path(self.tmp.name) / "holds.sqlite")
        self.h = Holds(self.path)
        self.addCleanup(self.h.close)

    def available(self, item="room"):
        return self.h.db.execute(
            "SELECT available FROM stock WHERE id = ?", (item,)
        ).fetchone()[0]

    def test_expiry_is_idempotent(self):
        self.h.seed("room", 1)
        self.assertTrue(self.h.hold("a", "room", 0, 10))
        self.assertFalse(self.h.hold("b", "room", 1, 10))
        self.assertEqual(self.h.expire(9), 0)
        self.assertEqual(self.h.expire(10), 1)
        self.assertEqual(self.h.expire(10), 0)
        self.assertTrue(self.h.hold("b", "room", 11, 10))
        self.assertEqual(self.available(), 0)

    def test_replay_does_not_consume_additional_stock_or_extend_ttl(self):
        self.h.seed("room", 2)
        self.assertTrue(self.h.hold("request", "room", 1, 10))
        self.assertTrue(self.h.hold("request", "room", 5, 3600))
        self.assertEqual(self.available(), 1)
        self.assertEqual(self.h.db.execute(
            "SELECT expires FROM holds WHERE id = 'request'"
        ).fetchone()[0], 11)
        self.assertEqual(self.h.expire(11), 1)
        self.assertEqual(self.available(), 2)

    def test_conflict_rolls_back_expiry_and_does_not_leak_stock(self):
        self.h.seed("room", 2)
        self.h.seed("other", 1)
        self.assertTrue(self.h.hold("same", "room", 0, 100))
        self.assertTrue(self.h.hold("old", "other", 0, 1))
        with self.assertRaisesRegex(ValueError, "idempotency conflict"):
            self.h.hold("same", "other", 2, 20)
        self.assertEqual(self.available(), 1)
        self.assertEqual(self.available("other"), 0)
        self.assertEqual(self.h.expire(2), 1)
        self.assertEqual(self.available("other"), 1)

    def test_expired_key_can_be_reused_without_stock_leak(self):
        self.h.seed("room", 1)
        self.h.seed("other", 1)
        self.assertTrue(self.h.hold("same", "room", 0, 1))
        self.assertTrue(self.h.hold("same", "other", 1, 10))
        self.assertEqual(self.available(), 1)
        self.assertEqual(self.available("other"), 0)

    def test_validation(self):
        self.h.seed("room", 1)
        for arguments in [('', 'room', 0, 1), ('x', '', 0, 1),
                          ('x', 'room', -1, 1), ('x', 'room', True, 1),
                          ('x', 'room', 0, 0), ('x', 'room', 0, 3601),
                          ('x', 'room', 0, True)]:
            with self.subTest(arguments=arguments), self.assertRaises(ValueError):
                self.h.hold(*arguments)
        self.assertEqual(self.available(), 1)

    def test_concurrent_holds_never_oversell(self):
        self.h.seed("room", 3)
        barrier = threading.Barrier(12)
        successes = []
        errors = []
        lock = threading.Lock()

        def run(index):
            db = None
            try:
                db = Holds(self.path)
                barrier.wait(timeout=10)
                result = db.hold(f"request-{index}", "room", 0, 30)
                with lock:
                    successes.append(result)
            except BaseException as exc:
                with lock:
                    errors.append(exc)
            finally:
                if db is not None:
                    db.close()

        threads = [threading.Thread(target=run, args=(i,)) for i in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)
        self.assertFalse(errors, errors)
        self.assertTrue(all(not t.is_alive() for t in threads))
        self.assertEqual(sum(successes), 3)
        self.assertEqual(self.available(), 0)
        self.assertEqual(self.h.db.execute("SELECT count(*) FROM holds").fetchone()[0], 3)

    def test_integer_bounds(self):
        for count in (MAX_SQLITE_INTEGER + 1, True, -1):
            with self.assertRaises(ValueError):
                self.h.seed("room", count)
        self.h.seed("room", 1)
        for now, ttl in ((MAX_SQLITE_INTEGER, 1), (MAX_SQLITE_INTEGER + 1, 1)):
            with self.assertRaises(ValueError):
                self.h.hold("key", "room", now, ttl)
        with self.assertRaises(ValueError):
            self.h.expire(MAX_SQLITE_INTEGER + 1)
        self.assertEqual(self.available(), 1)

    def test_insert_failure_rolls_back_decrement(self):
        self.h.seed("room", 1)
        self.h.db.execute(
            "CREATE TRIGGER reject_hold BEFORE INSERT ON holds "
            "BEGIN SELECT RAISE(ABORT, 'injected failure'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.h.hold("key", "room", 0, 10)
        self.assertEqual(self.available(), 1)
        self.assertEqual(self.h.db.execute("SELECT count(*) FROM holds").fetchone()[0], 0)
        self.h.db.execute("DROP TRIGGER reject_hold")
        self.assertTrue(self.h.hold("key", "room", 0, 10))

    def test_expiry_overflow_rolls_back(self):
        self.h.seed("room", 1)
        self.assertTrue(self.h.hold("key", "room", 0, 10))
        self.h.db.execute("UPDATE stock SET available = ?", (MAX_SQLITE_INTEGER,))
        with self.assertRaises(sqlite3.IntegrityError):
            self.h.expire(10)
        self.assertEqual(self.available(), MAX_SQLITE_INTEGER)
        self.assertEqual(self.h.db.execute("SELECT count(*) FROM holds").fetchone()[0], 1)

    def test_retry_after_reopen(self):
        self.h.seed("room", 1)
        self.assertTrue(self.h.hold("same", "room", 0, 10))
        reopened = Holds(self.path)
        try:
            self.assertTrue(reopened.hold("same", "room", 3, 10))
            self.assertFalse(reopened.hold("different", "room", 3, 10))
        finally:
            reopened.close()
        self.assertEqual(self.available(), 0)


if __name__ == "__main__":
    unittest.main()

"""Concurrent booking invariants, tenant isolation, and retry behavior."""
import sqlite3
from contextlib import closing
import tempfile
import threading
import unittest
from pathlib import Path

from booking import Booking


class BookingConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = str(Path(self.tmp.name) / "booking.sqlite")
        self.booking = Booking(self.path)

    def seed(self, tenant, room, available):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO inventory VALUES (?, ?, ?)",
                       (tenant, room, available))

    def inspect(self, tenant):
        with closing(sqlite3.connect(self.path)) as db, db:
            available = db.execute(
                "SELECT available FROM inventory WHERE tenant = ?", (tenant,)
            ).fetchone()[0]
            reservations = db.execute(
                "SELECT COUNT(*) FROM reservations WHERE tenant = ?", (tenant,)
            ).fetchone()[0]
            return available, reservations

    def concurrent_requests(self, requests):
        barrier = threading.Barrier(len(requests))
        successes, failures, errors = [], [], []
        lock = threading.Lock()

        def attempt(tenant, request, room):
            try:
                barrier.wait(timeout=10)
                result = Booking(self.path).reserve(tenant, request, room)
                with lock:
                    successes.append(result)
            except ValueError as exc:
                with lock:
                    failures.append(str(exc))
            except BaseException as exc:
                with lock:
                    errors.append(exc)

        workers = [threading.Thread(target=attempt, args=values)
                   for values in requests]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=15)
        self.assertFalse(errors, errors)
        self.assertTrue(all(not w.is_alive() for w in workers))
        return successes, failures

    def test_many_unique_requests_never_oversell(self):
        self.seed("tenant", "room", 4)
        ok, failed = self.concurrent_requests([
            ("tenant", str(i), "room") for i in range(16)
        ])
        self.assertEqual(len(ok), 4)
        self.assertEqual(len(failed), 12)
        self.assertTrue(all(message == "unavailable" for message in failed))
        self.assertEqual(self.inspect("tenant"), (0, 4))

    def test_same_idempotency_key_has_one_effect(self):
        self.seed("tenant", "room", 2)
        ok, failed = self.concurrent_requests([
            ("tenant", "same", "room") for _ in range(10)
        ])
        self.assertEqual(ok, ["same"] * 10)
        self.assertEqual(failed, [])
        self.assertEqual(self.inspect("tenant"), (1, 1))

    def test_reservation_insert_failure_rolls_back_inventory(self):
        self.seed("tenant", "room", 1)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TRIGGER reject_booking BEFORE INSERT ON reservations "
                       "BEGIN SELECT RAISE(ABORT, 'injected failure'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.booking.reserve("tenant", "key", "room")
        self.assertEqual(self.inspect("tenant"), (1, 0))

    def test_tenants_do_not_share_inventory_or_request_keys(self):
        self.seed("first", "room", 1)
        self.seed("second", "room", 1)
        ok, failed = self.concurrent_requests([
            ("first", "same", "room"), ("second", "same", "room")
        ])
        self.assertEqual(ok, ["same", "same"])
        self.assertEqual(failed, [])
        self.assertEqual(self.inspect("first"), (0, 1))
        self.assertEqual(self.inspect("second"), (0, 1))


if __name__ == "__main__":
    unittest.main()

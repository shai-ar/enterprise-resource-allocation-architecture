"""Independent SQLite connections and synthetic inputs; no external services."""
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest

from lifecycle import (Lifecycle, Inventory, InvalidInput, Conflict, Unavailable,
                       NotFound, ClockRegression, SchemaError, MAX_INTEGER)


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = str(Path(self.temp.name) / "lifecycle.sqlite")
        self.now = 10
        self.service = Lifecycle(self.path, lambda: self.now)
        self.service.seed("a", "pool", 5)

    def verify(self, expected, tenant="a", resource="pool"):
        actual = self.service.inventory(tenant, resource)
        self.assertEqual(actual, Inventory(*expected))
        self.assertEqual(actual.total, actual.available + actual.held + actual.confirmed)

    def sql(self, statement, params=()):
        with closing(sqlite3.connect(self.path)) as db, db:
            return db.execute(statement, params).fetchall()

    def hold(self, key="key", quantity=2, ttl=20):
        return self.service.hold("a", key, "pool", quantity, ttl)

    def race(self, calls):
        barrier = threading.Barrier(len(calls))
        outcomes, errors = [], []
        lock = threading.Lock()

        def run(call):
            try:
                instance = Lifecycle(self.path, lambda: self.now)
                barrier.wait(timeout=10)
                outcome = call(instance)
                with lock:
                    outcomes.append(outcome)
            except Unavailable:
                with lock:
                    outcomes.append("unavailable")
            except Exception as exc:
                with lock:
                    errors.append(exc)

        workers = [threading.Thread(target=run, args=(call,)) for call in calls]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=15)
        self.assertFalse(any(worker.is_alive() for worker in workers))
        self.assertFalse(errors, errors)
        return outcomes

    def test_hold_debits_quantity(self):
        result = self.hold()
        self.assertEqual((result.state, result.created, result.expires), ("HELD", 10, 30))
        self.verify((5, 3, 2, 0))

    def test_exact_replay_does_not_extend(self):
        first = self.hold()
        self.now = 19
        self.assertEqual(self.hold(), first)
        self.verify((5, 3, 2, 0))
        self.assertEqual(self.service.history("a", "key"), (("HELD", 10),))

    def test_conflict_for_quantity(self):
        self.hold()
        with self.assertRaises(Conflict):
            self.hold(quantity=1)
        self.verify((5, 3, 2, 0))

    def test_conflict_for_ttl(self):
        self.hold()
        with self.assertRaises(Conflict):
            self.hold(ttl=21)

    def test_conflict_for_resource(self):
        self.service.seed("a", "other", 5)
        self.hold()
        with self.assertRaises(Conflict):
            self.service.hold("a", "key", "other", 2, 20)
        self.verify((5, 5, 0, 0), resource="other")

    def test_confirmation_consumes_held_not_additional_capacity(self):
        self.hold()
        self.now = 12
        self.assertEqual(self.service.confirm("a", "key").state, "CONFIRMED")
        self.verify((5, 3, 0, 2))
        self.assertEqual(self.service.history("a", "key"), (("HELD", 10), ("CONFIRMED", 12)))

    def test_confirm_replay_and_cancel_after_confirm(self):
        self.hold()
        first = self.service.confirm("a", "key")
        self.now = 50
        self.assertEqual(self.service.confirm("a", "key"), first)
        self.assertEqual(self.service.cancel("a", "key"), first)
        self.assertEqual(self.hold(), first)
        self.assertEqual(self.service.expire("a"), 0)
        self.verify((5, 3, 0, 2))
        self.assertEqual(len(self.service.history("a", "key")), 2)

    def test_cancel_restores_only_once(self):
        self.hold()
        first = self.service.cancel("a", "key")
        self.now = 20
        self.assertEqual(first.state, "CANCELLED")
        self.assertEqual(self.service.cancel("a", "key"), first)
        self.assertEqual(self.service.confirm("a", "key"), first)
        self.assertEqual(self.hold(), first)
        self.verify((5, 5, 0, 0))
        self.assertEqual(len(self.service.history("a", "key")), 2)

    def test_expiry_boundary(self):
        self.hold()
        self.now = 29
        self.assertEqual(self.service.expire("a"), 0)
        self.verify((5, 3, 2, 0))
        self.now = 30
        self.assertEqual(self.service.expire("a"), 1)
        self.assertEqual(self.service.expire("a"), 0)
        self.verify((5, 5, 0, 0))
        self.assertEqual(self.service.history("a", "key"), (("HELD", 10), ("EXPIRED", 30)))

    def test_confirm_at_expiry_is_expired(self):
        self.hold()
        self.now = 30
        self.assertEqual(self.service.confirm("a", "key").state, "EXPIRED")
        self.verify((5, 5, 0, 0))

    def test_cancel_at_expiry_is_expired(self):
        self.hold()
        self.now = 30
        self.assertEqual(self.service.cancel("a", "key").state, "EXPIRED")
        self.verify((5, 5, 0, 0))

    def test_hold_replay_at_expiry_does_not_reopen(self):
        self.hold()
        self.now = 30
        first = self.hold()
        self.assertEqual(first.state, "EXPIRED")
        self.now = 40
        self.assertEqual(self.hold(), first)
        with self.assertRaises(Conflict):
            self.hold(quantity=1)
        self.verify((5, 5, 0, 0))

    def test_failed_hold_does_not_bind_key(self):
        with self.assertRaises(Unavailable):
            self.hold(quantity=6)
        with self.assertRaises(NotFound):
            self.service.history("a", "key")
        self.hold(quantity=5)
        self.verify((5, 0, 5, 0))

    def test_expired_capacity_is_reusable_by_new_request(self):
        self.hold(quantity=5)
        self.now = 30
        self.hold("new", quantity=5)
        self.assertEqual(self.service.history("a", "key")[-1][0], "EXPIRED")
        self.verify((5, 0, 5, 0))

    def test_failed_allocation_rolls_back_expiry_cleanup(self):
        self.hold(quantity=5)
        self.now = 30
        with self.assertRaises(Unavailable):
            self.hold("too-large", quantity=6)
        self.verify((5, 0, 5, 0))
        self.assertEqual(self.service.expire("a"), 1)
        self.verify((5, 5, 0, 0))

    def test_tenant_keys_are_independent(self):
        self.service.seed("b", "pool", 3)
        self.hold()
        self.service.hold("b", "key", "pool", 3, 20)
        self.service.confirm("b", "key")
        self.verify((5, 3, 2, 0))
        self.verify((3, 0, 0, 3), tenant="b")

    def test_tenant_cannot_read_or_change_other_key(self):
        self.hold()
        for operation in (self.service.confirm, self.service.cancel, self.service.history):
            with self.subTest(operation=operation.__name__), self.assertRaises(NotFound):
                operation("b", "key")
        with self.assertRaises(NotFound):
            self.service.inventory("b", "pool")
        self.verify((5, 3, 2, 0))

    def test_expiry_is_tenant_scoped(self):
        self.service.seed("b", "pool", 3)
        self.hold()
        self.service.hold("b", "key", "pool", 3, 20)
        self.now = 30
        self.assertEqual(self.service.expire("a"), 1)
        self.verify((3, 0, 3, 0), tenant="b")
        self.assertEqual(self.service.expire("b"), 1)

    def test_restart_retains_terminal_state_and_ledger(self):
        self.hold()
        self.service.confirm("a", "key")
        reopened = Lifecycle(self.path, lambda: self.now)
        self.assertEqual(reopened.hold("a", "key", "pool", 2, 20).state, "CONFIRMED")
        self.assertEqual(reopened.history("a", "key"), (("HELD", 10), ("CONFIRMED", 10)))

    def test_clock_regression_persists_across_restart(self):
        self.hold()
        reopened = Lifecycle(self.path, lambda: 9)
        with self.assertRaises(ClockRegression):
            reopened.confirm("a", "key")
        self.verify((5, 3, 2, 0))

    def test_clock_is_tenant_scoped(self):
        self.hold()
        self.service.seed("b", "pool", 1)
        self.now = 1
        self.assertEqual(self.service.hold("b", "key", "pool").state, "HELD")

    def test_hold_insert_failure_rolls_back_capacity(self):
        self.sql("CREATE TRIGGER reject_hold BEFORE INSERT ON reservations "
                 "BEGIN SELECT RAISE(ABORT, 'injected'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.hold()
        self.verify((5, 5, 0, 0))
        self.assertEqual(self.sql("SELECT * FROM ledger"), [])

    def test_hold_ledger_failure_rolls_back_reservation_and_capacity(self):
        self.sql("CREATE TRIGGER reject_ledger BEFORE INSERT ON ledger "
                 "BEGIN SELECT RAISE(ABORT, 'injected'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.hold()
        self.verify((5, 5, 0, 0))
        self.assertEqual(self.sql("SELECT * FROM reservations"), [])

    def test_terminal_ledger_failure_rolls_back_restoration(self):
        self.hold()
        self.sql("CREATE TRIGGER reject_terminal BEFORE INSERT ON ledger WHEN NEW.seq=2 "
                 "BEGIN SELECT RAISE(ABORT, 'injected'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.service.cancel("a", "key")
        self.verify((5, 3, 2, 0))
        self.assertEqual(self.service.history("a", "key"), (("HELD", 10),))
        self.sql("DROP TRIGGER reject_terminal")
        self.assertEqual(self.service.cancel("a", "key").state, "CANCELLED")

    def test_concurrent_distinct_holds_no_oversell(self):
        outcomes = self.race([lambda s, i=i: s.hold("a", str(i), "pool", 2, 20)
                              for i in range(10)])
        self.assertEqual(sum(r != "unavailable" for r in outcomes), 2)
        self.verify((5, 1, 4, 0))

    def test_concurrent_same_key_has_one_effect(self):
        outcomes = self.race([lambda s: s.hold("a", "key", "pool", 2, 20)] * 8)
        self.assertEqual(len(set(outcomes)), 1)
        self.verify((5, 3, 2, 0))
        self.assertEqual(len(self.service.history("a", "key")), 1)

    def test_confirm_cancel_race_before_boundary(self):
        self.hold()
        self.now = 29
        outcomes = self.race([lambda s: s.confirm("a", "key"),
                              lambda s: s.cancel("a", "key")] * 4)
        self.assertEqual(len(set(outcomes)), 1)
        state = outcomes[0].state
        self.assertIn(state, ("CONFIRMED", "CANCELLED"))
        self.verify((5, 3, 0, 2) if state == "CONFIRMED" else (5, 5, 0, 0))
        self.assertEqual(len(self.service.history("a", "key")), 2)

    def test_confirm_cancel_expire_race_at_boundary(self):
        self.hold()
        self.now = 30
        outcomes = self.race([lambda s: s.confirm("a", "key"),
                              lambda s: s.cancel("a", "key"),
                              lambda s: s.expire("a")] * 3)
        self.assertTrue(all(result.state == "EXPIRED" for result in outcomes
                            if not isinstance(result, int)))
        self.assertLessEqual(sum(result for result in outcomes if isinstance(result, int)), 1)
        self.verify((5, 5, 0, 0))
        self.assertEqual(self.service.history("a", "key"), (("HELD", 10), ("EXPIRED", 30)))

    def test_legacy_or_future_schema_rejected_without_mutation(self):
        for version in (0, 99):
            path = str(Path(self.temp.name) / f"legacy-{version}.sqlite")
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("CREATE TABLE legacy(value TEXT)")
                db.execute("INSERT INTO legacy VALUES ('retained')")
                if version == 99:
                    db.execute("PRAGMA user_version=99")
            with self.assertRaises(SchemaError):
                Lifecycle(path, lambda: self.now)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("SELECT value FROM legacy").fetchone(), ("retained",))
                self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (version,))

    def test_versioned_schema_is_idempotent(self):
        self.assertEqual(self.sql("PRAGMA user_version"), [(1,)])
        Lifecycle(self.path, lambda: self.now)
        self.verify((5, 5, 0, 0))

    def test_integer_validation_and_overflow(self):
        for quantity in (True, 0, -1, MAX_INTEGER + 1):
            with self.subTest(quantity=quantity), self.assertRaises(InvalidInput):
                self.hold(quantity=quantity)
        for ttl in (True, 0, -1, 3601):
            with self.subTest(ttl=ttl), self.assertRaises(InvalidInput):
                self.hold(ttl=ttl)
        self.now = MAX_INTEGER
        with self.assertRaises(InvalidInput):
            self.hold()
        self.verify((5, 5, 0, 0))

    def test_input_validation(self):
        for args in (("", "key", "pool"), ("a", "", "pool"), ("a", "key", "x"*129),
                     (None, "key", "pool")):
            with self.subTest(args=args), self.assertRaises(InvalidInput):
                self.service.hold(*args)
        with self.assertRaises(Conflict):
            self.service.seed("a", "pool", 1)
        self.verify((5, 5, 0, 0))

    def test_maximum_stock_returns_without_overflow(self):
        self.service.seed("a", "max", MAX_INTEGER)
        self.service.hold("a", "max", "max", MAX_INTEGER, 1)
        self.service.cancel("a", "max")
        self.verify((MAX_INTEGER, MAX_INTEGER, 0, 0), resource="max")

    def test_domain_errors_do_not_echo_keys(self):
        with self.assertRaisesRegex(NotFound, "^reservation not found$"):
            self.service.confirm("private-tenant", "private-key")

    def test_schema_rejects_terminal_without_timestamp(self):
        self.hold()
        with self.assertRaises(sqlite3.IntegrityError):
            self.sql("UPDATE reservations SET state='EXPIRED' WHERE request='key'")
        self.verify((5, 3, 2, 0))

    def test_zero_inventory_is_valid_but_unavailable(self):
        self.service.seed("a", "zero", 0)
        with self.assertRaises(Unavailable):
            self.service.hold("a", "zero", "zero")
        self.verify((0, 0, 0, 0), resource="zero")

    def test_mixed_lifecycle_conservation_and_audit(self):
        self.hold("confirmed", 2, 20)
        self.hold("cancelled", 1, 20)
        self.hold("expired", 2, 20)
        self.service.confirm("a", "confirmed")
        self.service.cancel("a", "cancelled")
        self.now = 30
        self.assertEqual(self.service.expire("a"), 1)
        self.verify((5, 3, 0, 2))
        for key, state in (("confirmed", "CONFIRMED"), ("cancelled", "CANCELLED"),
                           ("expired", "EXPIRED")):
            self.assertEqual(self.service.history("a", key)[-1][0], state)


if __name__ == "__main__":
    unittest.main()

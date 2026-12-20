from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from booking import Booking
from holds import Holds
from lifecycle import Lifecycle, ClockRegression, Conflict, SchemaError, Unavailable
from legacy_migration import import_legacy


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.now = 20
        self.target = self.root / "target.db"

    def v1(self, corrupt=False):
        with sqlite3.connect(self.target) as db:
            db.executescript("""CREATE TABLE pools(tenant TEXT,resource TEXT,capacity INTEGER,available INTEGER,
                      PRIMARY KEY(tenant,resource));
                CREATE TABLE requests(tenant TEXT,request TEXT,resource TEXT,state TEXT,expires INTEGER,
                      PRIMARY KEY(tenant,request),FOREIGN KEY(tenant,resource) REFERENCES pools(tenant,resource));
                CREATE TABLE journal(sequence INTEGER PRIMARY KEY,tenant TEXT,request TEXT,previous TEXT,
                     state TEXT,delta INTEGER CHECK(delta IN(-1,0,1)),at INTEGER,
                     FOREIGN KEY(tenant,request) REFERENCES requests(tenant,request));
                PRAGMA user_version=1;
                INSERT INTO pools VALUES('a','gpu',3,2);
                INSERT INTO requests VALUES('a','old','gpu','HELD',25);
                INSERT INTO journal VALUES(1,'a','old',NULL,'HELD',-1,15);""")
            if corrupt:
                db.execute("UPDATE pools SET available=0")

    def test_v1_upgrade_preserves_request_and_clock(self):
        self.v1()
        model = Lifecycle(self.target, lambda: self.now)
        self.assertEqual(model.history("a", "old"), [(None, "HELD", -1, 15)])
        self.assertEqual(model.hold("a", "old", "gpu", 9).quantity, 1)
        self.now = 19
        with self.assertRaises(ClockRegression):
            Lifecycle(self.target, lambda: self.now).confirm("a", "old")
        self.now = 21
        self.assertEqual(model.confirm("a", "old").state, "CONFIRMED")
        self.assertTrue(model.snapshot("a", "gpu")["conserved"])

    def test_corrupt_v1_rolls_back(self):
        self.v1(corrupt=True)
        with self.assertRaises(SchemaError):
            Lifecycle(self.target, lambda: self.now)
        with sqlite3.connect(self.target) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 1)
            self.assertNotIn("quantity", [r[1] for r in db.execute("PRAGMA table_info(requests)")])

    def test_multiunit_conservation_and_conflict(self):
        model = Lifecycle(self.target, lambda: self.now)
        model.seed("a", "gpu", 5)
        first = model.hold("a", "x", "gpu", 10, quantity=4)
        self.assertEqual(model.hold("a", "x", "gpu", 5, quantity=4), first)
        with self.assertRaises(Conflict):
            model.hold("a", "x", "gpu", 10, quantity=3)
        with self.assertRaises(Unavailable):
            model.hold("a", "y", "gpu", 10, quantity=2)
        self.assertEqual(model.cancel("a", "x").quantity, 4)
        self.assertEqual(model.history("a", "x")[-1][2], 4)
        self.assertEqual(model.snapshot("a", "gpu")["available"], 5)

    def test_concurrent_multiunit_requests(self):
        model = Lifecycle(self.target, lambda: self.now)
        model.seed("a", "gpu", 5)
        barrier = Barrier(6)
        def reserve(i):
            barrier.wait(timeout=5)
            try:
                model.hold("a", str(i), "gpu", 10, quantity=2)
                return True
            except Unavailable:
                return False
        with ThreadPoolExecutor(max_workers=6) as pool:
            self.assertEqual(sum(pool.map(reserve, range(6))), 2)
        self.assertEqual(model.snapshot("a", "gpu")["available"], 1)
        self.now = 30
        self.assertEqual(model.expire("a", "gpu"), 2)
        self.assertEqual(model.snapshot("a", "gpu")["available"], 5)

    def fixtures(self):
        booking_path, hold_path = self.root / "booking.db", self.root / "holds.db"
        booking = Booking(booking_path)
        with sqlite3.connect(booking_path) as db:
            db.execute("INSERT INTO inventory VALUES('a','gpu',2)")
        booking.reserve("a", "confirmed", "gpu")
        legacy = Holds(hold_path)
        try:
            legacy.seed("room", 3)
            legacy.hold("expired", "room", 0, 10)
            legacy.hold("active", "room", 0, 40)
        finally:
            legacy.close()
        return booking_path, hold_path

    def test_legacy_import_preserves_sources_and_reconciles_expiry(self):
        booking, holds = self.fixtures()
        original = [p.read_bytes() for p in (booking, holds)]
        model = Lifecycle(self.target, lambda: self.now)
        result = import_legacy(model, bookings=booking, holds=holds, hold_tenant="b")
        self.assertEqual(result, {"pools": 2, "requests": 3, "expired": 1})
        self.assertEqual([p.read_bytes() for p in (booking, holds)], original)
        self.assertEqual(model.snapshot("a", "gpu")["confirmed"], 1)
        self.assertEqual(model.snapshot("b", "room")["available"], 2)
        self.assertEqual(model.confirm("b", "active").state, "CONFIRMED")
        self.assertEqual(model.confirm("b", "expired").state, "EXPIRED")
        self.assertTrue(model.snapshot("b", "room")["conserved"])
        with self.assertRaises(Conflict):
            import_legacy(model, bookings=booking)

    def test_legacy_requires_mapping_and_rolls_back_on_invalid_source(self):
        booking, holds = self.fixtures()
        model = Lifecycle(self.target, lambda: self.now)
        with self.assertRaises(ValueError):
            import_legacy(model, bookings=booking, holds=holds)
        with sqlite3.connect(booking) as db:
            db.execute("INSERT INTO reservations VALUES('other','orphan','missing')")
        with self.assertRaises(Conflict):
            import_legacy(model, bookings=booking)
        with sqlite3.connect(self.target) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM pools").fetchone()[0], 0)

    def test_import_write_failure_is_atomic(self):
        booking, holds = self.fixtures()
        model = Lifecycle(self.target, lambda: self.now)
        with sqlite3.connect(self.target) as db:
            db.execute("""CREATE TRIGGER reject_import BEFORE INSERT ON journal
                          BEGIN SELECT RAISE(ABORT,'fault'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            import_legacy(model, bookings=booking, holds=holds, hold_tenant="b")
        with sqlite3.connect(self.target) as db:
            for table in ("pools", "requests", "journal", "tenant_clock"):
                self.assertEqual(db.execute("SELECT count(*) FROM " + table).fetchone()[0], 0)


class DomainExamplesTests(unittest.TestCase):
    def test_six_runnable_examples(self):
        from domain_examples import examples
        rows = examples()
        self.assertEqual(len(rows), 6)
        self.assertTrue(all(row["conserved"] for row in rows.values()))
        self.assertTrue(rows["travel"]["replay"])
        self.assertEqual(rows["retail"]["available"], 2)
        self.assertTrue(rows["cloud"]["overquota_denied"])
        self.assertTrue(rows["scheduling"]["other_tenant_denied"])
        self.assertTrue(rows["licenses"]["changed_quantity_denied"])
        self.assertEqual(rows["finance"]["late_confirmation"], "EXPIRED")

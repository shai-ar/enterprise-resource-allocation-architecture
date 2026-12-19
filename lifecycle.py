"""Tenant-scoped SQLite reservation ledger; synthetic reference, not an API.

Every mutation is serialized with BEGIN IMMEDIATE. Use a file-backed database
and an injected trusted integer-seconds clock (never a client timestamp).
"""
from contextlib import contextmanager, closing
from dataclasses import dataclass
import sqlite3

MAX_INTEGER = (1 << 63) - 1
SCHEMA_VERSION = 1

SCHEMA = (
    """CREATE TABLE inventory (
        tenant TEXT NOT NULL, resource TEXT NOT NULL,
        total INTEGER NOT NULL CHECK(typeof(total) = 'integer' AND total >= 0),
        available INTEGER NOT NULL CHECK(typeof(available) = 'integer'
            AND available BETWEEN 0 AND total),
        PRIMARY KEY (tenant, resource))""",
    """CREATE TABLE reservations (
        tenant TEXT NOT NULL, request TEXT NOT NULL, resource TEXT NOT NULL,
        quantity INTEGER NOT NULL CHECK(typeof(quantity) = 'integer' AND quantity > 0),
        ttl INTEGER NOT NULL CHECK(typeof(ttl) = 'integer' AND ttl BETWEEN 1 AND 3600),
        created INTEGER NOT NULL CHECK(typeof(created) = 'integer' AND created >= 0),
        expires INTEGER NOT NULL CHECK(typeof(expires) = 'integer' AND expires - created = ttl),
        state TEXT NOT NULL CHECK(state IN ('HELD', 'CONFIRMED', 'EXPIRED', 'CANCELLED')),
        resolved INTEGER CHECK(typeof(resolved) = 'integer' OR resolved IS NULL),
        CHECK((state = 'HELD' AND resolved IS NULL) OR
              (state = 'EXPIRED' AND resolved IS NOT NULL AND resolved >= expires) OR
              (state IN ('CONFIRMED', 'CANCELLED') AND resolved IS NOT NULL
               AND resolved BETWEEN created AND expires - 1)),
        PRIMARY KEY (tenant, request),
        FOREIGN KEY (tenant, resource) REFERENCES inventory(tenant, resource))""",
    """CREATE INDEX reservation_expiry
       ON reservations(tenant, state, expires)""",
    """CREATE TABLE ledger (
        tenant TEXT NOT NULL, request TEXT NOT NULL,
        seq INTEGER NOT NULL CHECK(seq IN (1, 2)),
        state TEXT NOT NULL CHECK((seq = 1 AND state = 'HELD') OR
            (seq = 2 AND state IN ('CONFIRMED', 'EXPIRED', 'CANCELLED'))),
        at INTEGER NOT NULL CHECK(typeof(at) = 'integer' AND at >= 0),
        PRIMARY KEY (tenant, request, seq),
        FOREIGN KEY (tenant, request) REFERENCES reservations(tenant, request))""",
    """CREATE TABLE tenant_clock (
        tenant TEXT PRIMARY KEY NOT NULL,
        last INTEGER NOT NULL CHECK(typeof(last) = 'integer' AND last >= 0))""",
)


class ReservationError(ValueError):
    """Domain error without raw database or other-tenant information."""


class InvalidInput(ReservationError):
    pass


class Conflict(ReservationError):
    pass


class Unavailable(ReservationError):
    pass


class NotFound(ReservationError):
    pass


class ClockRegression(ReservationError):
    pass


class SchemaError(ReservationError):
    pass


@dataclass(frozen=True)
class Reservation:
    resource: str
    quantity: int
    ttl: int
    created: int
    expires: int
    state: str
    resolved: int | None


@dataclass(frozen=True)
class Inventory:
    total: int
    available: int
    held: int
    confirmed: int


def _ids(*values):
    if not all(isinstance(value, str) and 0 < len(value) <= 128 for value in values):
        raise InvalidInput("invalid identifier")


def _integer(value, low=0, high=MAX_INTEGER):
    if type(value) is not int or not low <= value <= high:
        raise InvalidInput("invalid integer")
    return value


class Lifecycle:
    def __init__(self, path, clock):
        if not path or str(path) == ":memory:" or not callable(clock):
            raise InvalidInput("file-backed database and trusted clock required")
        self.path, self.clock = path, clock
        with self._write() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                existing = db.execute(
                    "SELECT 1 FROM sqlite_master WHERE name NOT GLOB 'sqlite_*' LIMIT 1"
                ).fetchone()
                if existing:
                    raise SchemaError("legacy/nonempty database requires explicit migration")
                for statement in SCHEMA:
                    db.execute(statement)
                db.execute("PRAGMA user_version = 1")
            elif version != SCHEMA_VERSION:
                raise SchemaError("unsupported schema version")
            elif not {"inventory", "reservations", "ledger", "tenant_clock"} <= {
                row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }:
                raise SchemaError("incomplete schema")

    @contextmanager
    def _connection(self):
        with closing(sqlite3.connect(self.path, timeout=10, isolation_level=None)) as db:
            db.execute("PRAGMA foreign_keys = ON")
            yield db

    @contextmanager
    def _write(self):
        with self._connection() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _now(self, db, tenant):
        now = _integer(self.clock())
        prior = db.execute("SELECT last FROM tenant_clock WHERE tenant=?", (tenant,)).fetchone()
        if prior and now < prior[0]:
            raise ClockRegression("trusted clock moved backwards")
        db.execute(
            "INSERT INTO tenant_clock VALUES (?, ?) ON CONFLICT(tenant) "
            "DO UPDATE SET last=excluded.last", (tenant, now)
        )
        return now

    def seed(self, tenant, resource, total):
        """Create a resource pool; resizing and replenishment are not modeled."""
        _ids(tenant, resource)
        _integer(total)
        with self._write() as db:
            if db.execute("SELECT 1 FROM inventory WHERE tenant=? AND resource=?",
                          (tenant, resource)).fetchone():
                raise Conflict("resource already exists")
            db.execute("INSERT INTO inventory VALUES (?, ?, ?, ?)",
                       (tenant, resource, total, total))

    @staticmethod
    def _get(db, tenant, request):
        row = db.execute(
            "SELECT resource,quantity,ttl,created,expires,state,resolved "
            "FROM reservations WHERE tenant=? AND request=?", (tenant, request)
        ).fetchone()
        return Reservation(*row) if row else None

    @staticmethod
    def _transition(db, tenant, request, current, action, now):
        if current.state != "HELD":
            return current
        state = "EXPIRED" if now >= current.expires else action
        if state not in ("CONFIRMED", "CANCELLED", "EXPIRED"):
            raise AssertionError("invalid transition")
        changed = db.execute(
            "UPDATE reservations SET state=?, resolved=? "
            "WHERE tenant=? AND request=? AND state='HELD'", (state, now, tenant, request)
        ).rowcount
        if changed != 1:
            raise sqlite3.IntegrityError("reservation transition lost")
        if state != "CONFIRMED":
            changed = db.execute(
                "UPDATE inventory SET available=available+? "
                "WHERE tenant=? AND resource=? AND total-available>=?",
                (current.quantity, tenant, current.resource, current.quantity)
            ).rowcount
            if changed != 1:
                raise sqlite3.IntegrityError("inventory conservation violated")
        db.execute("INSERT INTO ledger VALUES (?, ?, 2, ?, ?)", (tenant, request, state, now))
        return Reservation(current.resource, current.quantity, current.ttl,
                           current.created, current.expires, state, now)

    def _expire(self, db, tenant, now):
        rows = db.execute(
            "SELECT request,resource,quantity,ttl,created,expires,state,resolved "
            "FROM reservations WHERE tenant=? AND state='HELD' AND expires<=?",
            (tenant, now)
        ).fetchall()
        for request, *fields in rows:
            self._transition(db, tenant, request, Reservation(*fields), "EXPIRED", now)
        return len(rows)

    def hold(self, tenant, request, resource, quantity=1, ttl=60):
        """Replay the same immutable request, including its recorded terminal result."""
        _ids(tenant, request, resource)
        _integer(quantity, 1)
        _integer(ttl, 1, 3600)
        with self._write() as db:
            now = self._now(db, tenant)
            current = self._get(db, tenant, request)
            if current and (current.resource, current.quantity, current.ttl) != (resource, quantity, ttl):
                raise Conflict("idempotency key already bound")
            if current:
                if current.state == "HELD" and now >= current.expires:
                    return self._transition(db, tenant, request, current, "EXPIRED", now)
                return current
            if now > MAX_INTEGER - ttl:
                raise InvalidInput("expiry outside integer range")
            self._expire(db, tenant, now)
            if db.execute(
                "UPDATE inventory SET available=available-? "
                "WHERE tenant=? AND resource=? AND available>=?",
                (quantity, tenant, resource, quantity)
            ).rowcount != 1:
                raise Unavailable("resource unavailable")
            db.execute(
                "INSERT INTO reservations VALUES (?, ?, ?, ?, ?, ?, ?, 'HELD', NULL)",
                (tenant, request, resource, quantity, ttl, now, now + ttl)
            )
            db.execute("INSERT INTO ledger VALUES (?, ?, 1, 'HELD', ?)", (tenant, request, now))
            return Reservation(resource, quantity, ttl, now, now + ttl, "HELD", None)

    def _finish(self, tenant, request, action):
        _ids(tenant, request)
        with self._write() as db:
            current = self._get(db, tenant, request)
            if not current:
                raise NotFound("reservation not found")
            now = self._now(db, tenant)
            return self._transition(db, tenant, request, current, action, now)

    def confirm(self, tenant, request):
        return self._finish(tenant, request, "CONFIRMED")

    def cancel(self, tenant, request):
        return self._finish(tenant, request, "CANCELLED")

    def expire(self, tenant):
        _ids(tenant)
        with self._write() as db:
            return self._expire(db, tenant, self._now(db, tenant))

    def inventory(self, tenant, resource):
        """Single-statement snapshot; expired but unswept holds remain HELD."""
        _ids(tenant, resource)
        with self._connection() as db:
            row = db.execute(
                """SELECT i.total,i.available,
                   COALESCE(SUM(CASE WHEN r.state='HELD' THEN r.quantity ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN r.state='CONFIRMED' THEN r.quantity ELSE 0 END),0)
                   FROM inventory i LEFT JOIN reservations r
                   ON i.tenant=r.tenant AND i.resource=r.resource
                   WHERE i.tenant=? AND i.resource=?
                   GROUP BY i.tenant,i.resource,i.total,i.available""", (tenant, resource)
            ).fetchone()
            if not row:
                raise NotFound("resource not found")
            return Inventory(*row)

    def history(self, tenant, request):
        _ids(tenant, request)
        with self._connection() as db:
            rows = db.execute(
                "SELECT state,at FROM ledger WHERE tenant=? AND request=? ORDER BY seq",
                (tenant, request)
            ).fetchall()
            if not rows:
                raise NotFound("reservation not found")
            return tuple(rows)

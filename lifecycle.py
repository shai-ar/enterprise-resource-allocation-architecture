"""Tenant-scoped reservation lifecycle, using an isolated versioned SQLite store."""
from contextlib import contextmanager, closing
from dataclasses import dataclass
import sqlite3

SCHEMA_VERSION = 1
MAX_INT = (1 << 63) - 1
STATES = ("HELD", "CONFIRMED", "EXPIRED", "CANCELLED")


class Conflict(ValueError):
    """The request key or requested transition conflicts with durable state."""


class Unavailable(ValueError):
    """The selected resource has no available capacity."""


class NotFound(ValueError):
    """The tenant-scoped reservation does not exist."""


class SchemaError(ValueError):
    """The database must be a dedicated compatible lifecycle store."""


@dataclass(frozen=True)
class Reservation:
    resource: str
    state: str
    expires: int


def identifier(value):
    if type(value) is not str or not value.strip() or len(value) > 128:
        raise ValueError("invalid identifier")
    return value


def bounded_integer(value, minimum=0, maximum=MAX_INT):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("invalid integer")
    return value


class Lifecycle:
    """Trusted tenant and clock supplied by the caller, not by an HTTP client."""

    def __init__(self, path, clock):
        self.path = path
        self.clock = clock
        with self._transaction() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            tables = {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )}
            if version == 0 and not tables:
                db.execute("""CREATE TABLE pools(
                    tenant TEXT NOT NULL, resource TEXT NOT NULL,
                    capacity INTEGER NOT NULL CHECK(typeof(capacity)='integer' AND capacity>=0),
                    available INTEGER NOT NULL CHECK(typeof(available)='integer' AND available BETWEEN 0 AND capacity),
                    PRIMARY KEY(tenant,resource))""")
                db.execute("""CREATE TABLE requests(
                    tenant TEXT NOT NULL, request TEXT NOT NULL, resource TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('HELD','CONFIRMED','EXPIRED','CANCELLED')),
                    expires INTEGER NOT NULL CHECK(typeof(expires)='integer' AND expires>=0),
                    PRIMARY KEY(tenant,request),
                    FOREIGN KEY(tenant,resource) REFERENCES pools(tenant,resource))""")
                db.execute("""CREATE TABLE journal(
                    sequence INTEGER PRIMARY KEY, tenant TEXT NOT NULL,
                    request TEXT NOT NULL, previous TEXT,
                    state TEXT NOT NULL, delta INTEGER NOT NULL CHECK(delta IN (-1,0,1)),
                    at INTEGER NOT NULL,
                    FOREIGN KEY(tenant,request) REFERENCES requests(tenant,request))""")
                db.execute("CREATE INDEX request_expiry ON requests(tenant,resource,state,expires)")
                db.execute("PRAGMA user_version=1")
            elif version != SCHEMA_VERSION or tables != {"pools", "requests", "journal"}:
                raise SchemaError("unsupported or legacy database; use a new lifecycle store")

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.execute("PRAGMA foreign_keys=ON")
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db

    def _now(self):
        return bounded_integer(self.clock())

    def seed(self, tenant, resource, capacity):
        tenant, resource = identifier(tenant), identifier(resource)
        capacity = bounded_integer(capacity)
        with self._transaction() as db:
            db.execute("INSERT INTO pools VALUES(?,?,?,?)", (tenant, resource, capacity, capacity))

    @staticmethod
    def _get(db, tenant, request):
        row = db.execute("SELECT resource,state,expires FROM requests WHERE tenant=? AND request=?",
                         (tenant, request)).fetchone()
        return Reservation(*row) if row else None

    @staticmethod
    def _event(db, tenant, request, previous, state, delta, now):
        db.execute("INSERT INTO journal(tenant,request,previous,state,delta,at) VALUES(?,?,?,?,?,?)",
                   (tenant, request, previous, state, delta, now))

    def _change(self, db, tenant, request, old, target, now):
        if old.state != "HELD":
            raise Conflict("terminal reservation")
        if db.execute("UPDATE requests SET state=? WHERE tenant=? AND request=? AND state='HELD'",
                      (target, tenant, request)).rowcount != 1:
            raise Conflict("reservation changed")
        delta = int(target in {"EXPIRED", "CANCELLED"})
        if delta:
            if db.execute("""UPDATE pools SET available=available+1
                             WHERE tenant=? AND resource=? AND available<capacity""",
                          (tenant, old.resource)).rowcount != 1:
                raise sqlite3.IntegrityError("inventory conservation failure")
        self._event(db, tenant, request, old.state, target, delta, now)
        return Reservation(old.resource, target, old.expires)

    def _expire_pool(self, db, tenant, resource, now):
        expired = db.execute("""SELECT request,resource,state,expires FROM requests
                                WHERE tenant=? AND resource=? AND state='HELD' AND expires<=?
                                ORDER BY expires,request""", (tenant, resource, now)).fetchall()
        for key, *row in expired:
            self._change(db, tenant, key, Reservation(*row), "EXPIRED", now)
        return len(expired)

    def hold(self, tenant, request, resource, ttl):
        tenant, request, resource = map(identifier, (tenant, request, resource))
        ttl = bounded_integer(ttl, 1, 3600)
        with self._transaction() as db:
            now = self._now()
            if now > MAX_INT - ttl:
                raise ValueError("expiry overflow")
            old = self._get(db, tenant, request)
            if old:
                if old.resource != resource:
                    raise Conflict("request key already bound")
                if old.state == "HELD" and old.expires <= now:
                    return self._change(db, tenant, request, old, "EXPIRED", now)
                return old
            self._expire_pool(db, tenant, resource, now)
            if db.execute("""UPDATE pools SET available=available-1
                             WHERE tenant=? AND resource=? AND available>0""",
                          (tenant, resource)).rowcount != 1:
                raise Unavailable("resource unavailable")
            db.execute("INSERT INTO requests VALUES(?,?,?,'HELD',?)",
                       (tenant, request, resource, now + ttl))
            self._event(db, tenant, request, None, "HELD", -1, now)
            return Reservation(resource, "HELD", now + ttl)

    def _finish(self, tenant, request, target):
        tenant, request = map(identifier, (tenant, request))
        with self._transaction() as db:
            now = self._now()
            old = self._get(db, tenant, request)
            if old is None:
                raise NotFound("reservation not found")
            if old.state in (target, "EXPIRED"):
                return old
            if old.state != "HELD":
                raise Conflict("terminal reservation")
            final = "EXPIRED" if old.expires <= now else target
            return self._change(db, tenant, request, old, final, now)

    def confirm(self, tenant, request):
        return self._finish(tenant, request, "CONFIRMED")

    def cancel(self, tenant, request):
        return self._finish(tenant, request, "CANCELLED")

    def expire(self, tenant, resource):
        tenant, resource = map(identifier, (tenant, resource))
        with self._transaction() as db:
            return self._expire_pool(db, tenant, resource, self._now())

    def snapshot(self, tenant, resource):
        """One consistent read of capacity, availability and active obligations."""
        tenant, resource = map(identifier, (tenant, resource))
        with self._transaction() as db:
            pool = db.execute("SELECT capacity,available FROM pools WHERE tenant=? AND resource=?",
                              (tenant, resource)).fetchone()
            if pool is None:
                raise NotFound("resource not found")
            counts = dict(db.execute("""SELECT state,count(*) FROM requests
                                        WHERE tenant=? AND resource=? GROUP BY state""",
                                     (tenant, resource)))
            held, confirmed = counts.get("HELD", 0), counts.get("CONFIRMED", 0)
            return {"capacity": pool[0], "available": pool[1], "held": held,
                    "confirmed": confirmed, "conserved": pool[0] == pool[1] + held + confirmed}

    def history(self, tenant, request):
        tenant, request = map(identifier, (tenant, request))
        with self._transaction() as db:
            if self._get(db, tenant, request) is None:
                raise NotFound("reservation not found")
            return db.execute("""SELECT previous,state,delta,at FROM journal
                                 WHERE tenant=? AND request=? ORDER BY sequence""",
                              (tenant, request)).fetchall()

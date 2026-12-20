"""Tenant-scoped reservation lifecycle, using an isolated versioned SQLite store."""
from contextlib import contextmanager, closing
from dataclasses import dataclass
import sqlite3

SCHEMA_VERSION = 2
MAX_INT = (1 << 63) - 1
STATES = ("HELD", "CONFIRMED", "EXPIRED", "CANCELLED")


class Conflict(ValueError):
    """The request key or requested transition conflicts with durable state."""


class Unavailable(ValueError):
    """The selected resource has no available capacity."""


class NotFound(ValueError):
    """The tenant-scoped reservation does not exist."""


class ClockRegression(ValueError):
    """The trusted clock is earlier than the last committed tenant timestamp."""


class SchemaError(ValueError):
    """The database must be a dedicated compatible lifecycle store."""


@dataclass(frozen=True)
class Reservation:
    resource: str
    state: str
    expires: int
    quantity: int = 1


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
        if not path or str(path) == ":memory:" or not callable(clock):
            raise ValueError("file-backed database and trusted clock required")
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
                version = 1
                tables = {"pools", "requests", "journal"}
            if version == 1 and tables == {"pools", "requests", "journal"}:
                self._upgrade_v1(db)
            elif version != SCHEMA_VERSION or tables != {"pools", "requests", "journal", "tenant_clock"}:
                raise SchemaError("unsupported or legacy database; use the explicit migration reference")

    @staticmethod
    def _upgrade_v1(db):
        """Atomic migration of the merged v1 schema; preserve every existing row."""
        columns = {
            "pools": ["tenant", "resource", "capacity", "available"],
            "requests": ["tenant", "request", "resource", "state", "expires"],
            "journal": ["sequence", "tenant", "request", "previous", "state", "delta", "at"],
        }
        for table, names in columns.items():
            # The table names are constants; use the table-valued pragma to bind.
            actual = [r[0] for r in db.execute("SELECT name FROM pragma_table_info(?) ORDER BY cid", (table,))]
            if actual != names:
                raise SchemaError("incompatible version-1 schema")
        if db.execute("PRAGMA foreign_key_check").fetchone():
            raise SchemaError("version-1 foreign-key violation")
        mismatch = db.execute("""SELECT 1 FROM pools p LEFT JOIN requests r
             ON p.tenant=r.tenant AND p.resource=r.resource
             GROUP BY p.tenant,p.resource,p.capacity,p.available
             HAVING p.capacity != p.available + SUM(CASE WHEN r.state IN ('HELD','CONFIRMED') THEN 1 ELSE 0 END)
             LIMIT 1""").fetchone()
        if mismatch:
            raise SchemaError("version-1 inventory conservation failure")
        db.execute("""ALTER TABLE requests ADD COLUMN quantity INTEGER NOT NULL DEFAULT 1
                      CHECK(typeof(quantity)='integer' AND quantity>0)""")
        db.execute("""CREATE TABLE journal_v2(
            sequence INTEGER PRIMARY KEY, tenant TEXT NOT NULL, request TEXT NOT NULL,
            previous TEXT, state TEXT NOT NULL,
            delta INTEGER NOT NULL CHECK(typeof(delta)='integer'),
            at INTEGER NOT NULL CHECK(typeof(at)='integer' AND at>=0),
            FOREIGN KEY(tenant,request) REFERENCES requests(tenant,request))""")
        db.execute("INSERT INTO journal_v2 SELECT * FROM journal")
        db.execute("DROP TABLE journal")
        db.execute("ALTER TABLE journal_v2 RENAME TO journal")
        db.execute("""CREATE TABLE tenant_clock(
            tenant TEXT PRIMARY KEY NOT NULL,
            last INTEGER NOT NULL CHECK(typeof(last)='integer' AND last>=0))""")
        db.execute("INSERT INTO tenant_clock SELECT tenant,MAX(at) FROM journal GROUP BY tenant")
        db.execute("PRAGMA user_version=2")

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.execute("PRAGMA foreign_keys=ON")
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db

    def _now(self, db, tenant):
        now = bounded_integer(self.clock())
        prior = db.execute("SELECT last FROM tenant_clock WHERE tenant=?", (tenant,)).fetchone()
        if prior and now < prior[0]:
            raise ClockRegression("trusted clock moved backwards")
        db.execute("""INSERT INTO tenant_clock VALUES(?,?)
                      ON CONFLICT(tenant) DO UPDATE SET last=excluded.last""", (tenant, now))
        return now

    def seed(self, tenant, resource, capacity):
        tenant, resource = identifier(tenant), identifier(resource)
        capacity = bounded_integer(capacity)
        with self._transaction() as db:
            db.execute("INSERT INTO pools VALUES(?,?,?,?)", (tenant, resource, capacity, capacity))

    @staticmethod
    def _get(db, tenant, request):
        row = db.execute("SELECT resource,state,expires,quantity FROM requests WHERE tenant=? AND request=?",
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
        delta = old.quantity if target in {"EXPIRED", "CANCELLED"} else 0
        if delta:
            if db.execute("""UPDATE pools SET available=available+?
                             WHERE tenant=? AND resource=? AND capacity-available>=?""",
                          (delta, tenant, old.resource, delta)).rowcount != 1:
                raise sqlite3.IntegrityError("inventory conservation failure")
        self._event(db, tenant, request, old.state, target, delta, now)
        return Reservation(old.resource, target, old.expires, old.quantity)

    def _expire_pool(self, db, tenant, resource, now):
        expired = db.execute("""SELECT request,resource,state,expires,quantity FROM requests
                                WHERE tenant=? AND resource=? AND state='HELD' AND expires<=?
                                ORDER BY expires,request""", (tenant, resource, now)).fetchall()
        for key, *row in expired:
            self._change(db, tenant, key, Reservation(*row), "EXPIRED", now)
        return len(expired)

    def hold(self, tenant, request, resource, ttl, *, quantity=1):
        tenant, request, resource = map(identifier, (tenant, request, resource))
        ttl = bounded_integer(ttl, 1, 3600)
        quantity = bounded_integer(quantity, 1)
        with self._transaction() as db:
            now = self._now(db, tenant)
            old = self._get(db, tenant, request)
            if old:
                if old.resource != resource or old.quantity != quantity:
                    raise Conflict("request key already bound")
                if old.state == "HELD" and old.expires <= now:
                    return self._change(db, tenant, request, old, "EXPIRED", now)
                return old
            if now > MAX_INT - ttl:
                raise ValueError("expiry overflow")
            self._expire_pool(db, tenant, resource, now)
            if db.execute("""UPDATE pools SET available=available-?
                             WHERE tenant=? AND resource=? AND available>=?""",
                          (quantity, tenant, resource, quantity)).rowcount != 1:
                raise Unavailable("resource unavailable")
            db.execute("INSERT INTO requests(tenant,request,resource,state,expires,quantity) VALUES(?,?,?,'HELD',?,?)",
                       (tenant, request, resource, now + ttl, quantity))
            self._event(db, tenant, request, None, "HELD", -quantity, now)
            return Reservation(resource, "HELD", now + ttl, quantity)

    def _finish(self, tenant, request, target):
        tenant, request = map(identifier, (tenant, request))
        with self._transaction() as db:
            now = self._now(db, tenant)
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
            return self._expire_pool(db, tenant, resource, self._now(db, tenant))

    def snapshot(self, tenant, resource):
        """One consistent read of capacity, availability and active obligations."""
        tenant, resource = map(identifier, (tenant, resource))
        with self._transaction() as db:
            pool = db.execute("SELECT capacity,available FROM pools WHERE tenant=? AND resource=?",
                              (tenant, resource)).fetchone()
            if pool is None:
                raise NotFound("resource not found")
            counts = dict(db.execute("""SELECT state,sum(quantity) FROM requests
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

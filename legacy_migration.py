"""Offline, non-destructive import of standalone booking and hold databases."""
from collections import Counter
from contextlib import closing
from pathlib import Path
import sqlite3

from lifecycle import Conflict, SchemaError, bounded_integer, identifier


def _read(path, expected):
    uri = Path(path).resolve(strict=True).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        if db.execute("PRAGMA user_version").fetchone()[0] != 0:
            raise SchemaError("expected standalone version-0 source")
        tables = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT GLOB 'sqlite_*'")}
        if tables != set(expected):
            raise SchemaError("unexpected legacy tables")
        for table, columns in expected.items():
            actual = [r[0] for r in db.execute("SELECT name FROM pragma_table_info(?) ORDER BY cid", (table,))]
            if actual != columns:
                raise SchemaError("unexpected legacy columns")
        if "inventory" in tables:
            return (db.execute("SELECT tenant,room,available FROM inventory").fetchall(),
                    db.execute("SELECT tenant,request,room FROM reservations").fetchall())
        return (db.execute("SELECT id,available FROM stock").fetchall(),
                db.execute("SELECT id,item,expires FROM holds").fetchall())


def import_legacy(target, *, bookings=None, holds=None, hold_tenant=None):
    """Import quiesced snapshots into an empty v2 target, or change nothing."""
    sources = [Path(p).resolve(strict=True) for p in (bookings, holds) if p is not None]
    if not sources or len(set(sources)) != len(sources) or Path(target.path).resolve() in sources:
        raise ValueError("distinct source and target paths required")
    if holds is not None:
        hold_tenant = identifier(hold_tenant)
    elif hold_tenant is not None:
        raise ValueError("hold tenant without hold source")
    pools, requests = {}, {}

    def add_pool(tenant, resource, available):
        key = (identifier(tenant), identifier(resource))
        if key in pools:
            raise Conflict("legacy resource collision")
        pools[key] = bounded_integer(available)

    def add_request(tenant, request, resource, state, expires=None):
        key = (identifier(tenant), identifier(request))
        resource = identifier(resource)
        if key in requests or (tenant, resource) not in pools:
            raise Conflict("legacy request collision or missing resource")
        requests[key] = (resource, state, expires)

    if bookings is not None:
        stock, reservations = _read(bookings, {
            "inventory": ["tenant", "room", "available"],
            "reservations": ["tenant", "request", "room"]})
        for row in stock:
            add_pool(*row)
        for tenant, request, resource in reservations:
            add_request(tenant, request, resource, "CONFIRMED")
    if holds is not None:
        stock, reservations = _read(holds, {"stock": ["id", "available"],
                                            "holds": ["id", "item", "expires"]})
        for resource, available in stock:
            add_pool(hold_tenant, resource, available)
        for request, resource, expires in reservations:
            add_request(hold_tenant, request, resource, "HELD", bounded_integer(expires))

    counts = Counter((tenant, resource) for (tenant, _), (resource, _, _) in requests.items())
    capacities = {key: bounded_integer(available + counts[key]) for key, available in pools.items()}
    with target._transaction() as db:
        if any(db.execute(query).fetchone() for query in (
            "SELECT 1 FROM pools LIMIT 1", "SELECT 1 FROM requests LIMIT 1",
            "SELECT 1 FROM journal LIMIT 1", "SELECT 1 FROM tenant_clock LIMIT 1")):
            raise Conflict("migration target must be empty")
        now = bounded_integer(target.clock())
        final = {}
        released = Counter()
        for key, (resource, state, expires) in requests.items():
            if state == "CONFIRMED":
                expires = now  # historical deadline unavailable; terminal placeholder
            elif expires <= now:
                state = "EXPIRED"
                released[(key[0], resource)] += 1
            final[key] = (resource, state, expires)
        for (tenant, resource), available in pools.items():
            db.execute("INSERT INTO pools VALUES(?,?,?,?)",
                       (tenant, resource, capacities[(tenant, resource)],
                        available + released[(tenant, resource)]))
        for (tenant, request), (resource, state, expires) in final.items():
            db.execute("""INSERT INTO requests(tenant,request,resource,state,expires,quantity)
                          VALUES(?,?,?,?,?,1)""", (tenant, request, resource, state, expires))
            # Initial imported state, not an invented historical transition.
            target._event(db, tenant, request, None, state, 0 if state == "EXPIRED" else -1, now)
        for tenant in sorted({key[0] for key in pools}):
            db.execute("INSERT INTO tenant_clock VALUES(?,?)", (tenant, now))
    return {"pools": len(pools), "requests": len(requests), "expired": sum(released.values())}

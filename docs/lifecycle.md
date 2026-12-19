# ADR-002: Tenant-scoped reservation lifecycle

## Decision

Use a dedicated SQLite v1 store with tenant/resource capacity, tenant/request idempotency, and an append-only-by-API transition journal. Each write takes an immediate transaction; the trusted clock is sampled under that lock. The transaction contains the state change, inventory delta and journal event. A retry of an existing key returns its state without extending the deadline or creating another event. A request key remains bound to its resource even after expiry; retention is deliberately indefinite.

| Transition | Inventory delta |
|---|---:|
| New → HELD | -1 |
| HELD → CONFIRMED | 0 |
| HELD → CANCELLED | +1 |
| HELD → EXPIRED | +1 |

At or after the deadline, confirmation/cancellation of a held record returns EXPIRED. Confirmed and cancelled records are terminal; contradictory transitions raise Conflict. A replay of an expired record returns EXPIRED. Unavailable, NotFound, Conflict and SchemaError are domain errors; malformed inputs raise ValueError. Missing and other tenants' reservations are indistinguishable.

## Reproduce

Run `python -m unittest -v test_lifecycle` or `python -m lifecycle_demo` from the repository root. Tests use synthetic capacity and an injected clock; no network, external service, or real inventory. The snapshot reports capacity = available + held + confirmed. Journal records give the transition sequence and inventory delta, while fault injection checks rollback when event insertion fails.

## Migration and risks

Version 1 initializes a new dedicated store transactionally and rejects unrelated legacy stores or unknown versions. The existing independent booking and hold schemas differ in identity semantics; do not copy their rows automatically. Explicit mapping, reconciliation and a controlled offline migration are future work. Back up the legacy databases; rollback of this reference is simply to stop using the separate store. No destructive migration.

SQLite serializes writers, and tenant-scoped expiry can process many rows. Production options include bounded expiry jobs, row-level locks in PostgreSQL, idempotency retention policies, and external event publication using a transactional outbox. The journal is not tamper-proof against database administrators. Authentication, clock integrity/monotonicity, distributed failover, backup restore, workload benchmarks and deployment are outside this model.

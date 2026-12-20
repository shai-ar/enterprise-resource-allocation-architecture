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

The original version 1 reference initialized a new dedicated store and rejected unrelated legacy stores or unknown versions. The existing independent booking and hold schemas differ in identity semantics; do not copy their rows automatically. Version 2 below adds the explicit offline import and atomic v1 upgrade. No destructive source migration.

SQLite serializes writers, and tenant-scoped expiry can process many rows. Production options include bounded expiry jobs, row-level locks in PostgreSQL, idempotency retention policies, and external event publication using a transactional outbox. The journal is not tamper-proof against database administrators. Authentication, clock integrity/monotonicity, distributed failover, backup restore, workload benchmarks and deployment are outside this model.

## Version 2 and explicit legacy import

The version-2 extension atomically upgrades the merged version-1 schema. It validates expected columns, foreign-key integrity and conservation before migration; existing reservations receive quantity 1 and existing journal entries are retained. The tenant clock watermark is initialized from committed journal times. Subsequent mutations reject clock regression within each tenant, including after restart. A failed operation rolls back the watermark together with its state changes. The original positional TTL API remains: `hold(tenant, request, resource, ttl, quantity=2)` reserves two units, rejects a changed quantity under the same key and retains the original deadline. Journal deltas and snapshots count units, not requests.

The standalone `legacy_migration.import_legacy` reads quiesced version-0 source databases in read-only mode and imports them into a new empty lifecycle store. The unscoped hold source requires an explicit tenant mapping. Pools and request-key collisions, dangling references, invalid capacity and nonempty targets block the entire import. Capacity is reconstructed from available units plus outstanding requests; elapsed holds become expired. Imported journal entries describe initial migrated state at import time, not invented historical event times. Deleted legacy holds cannot be recovered, and prior booking deadlines are unknown (terminal placeholder equals import time). Keep independent backups, quiesce source writes, and review mapping before selecting a target. The original source databases are not modified; this is not a live cross-database migration.

Run `python -m unittest -v test_migration` and `python -m domain_examples`. Six synthetic scenarios illustrate travel, inventory, compute quota, administration, licenses and approval-capacity decisions. This uses ideas from the alternative lifecycle proposal [PR #12](https://github.com/shai-ar/enterprise-resource-allocation-architecture/pull/12) without replacing the merged public API. The earlier Version 1 discussion above describes the historical baseline. After v2 upgrade, a v1 executable is not compatible; rollback requires restoring a pre-upgrade backup, not merely reverting code. Authentication, operational recovery, retention and very large expiry batches remain separate production concerns.

# ADR-002: Tenant-scoped reservation lifecycle

## Decision

Use a dedicated, versioned SQLite store with tenant/resource capacity, tenant/request idempotency, and an append-only-by-API transition journal. Each write takes an immediate transaction; the trusted clock is sampled under that lock. The transaction contains the state change, inventory delta and journal event. A retry of an existing key returns its state without extending the deadline or creating another event. A request key remains bound to its resource even after expiry; retention is deliberately indefinite.

| Transition | Inventory delta |
|---|---:|
| New → HELD | −quantity |
| HELD → CONFIRMED | 0 |
| HELD → CANCELLED | +quantity |
| HELD → EXPIRED | +quantity |

At or after the deadline, confirmation/cancellation of a held record returns EXPIRED. Confirmed and cancelled records are terminal; contradictory transitions raise Conflict. A replay of an expired record returns EXPIRED. Unavailable, NotFound, Conflict and SchemaError are domain errors; malformed inputs raise ValueError. Missing and other tenants' reservations are indistinguishable.

## Reproduce

Run `python -m unittest -v test_lifecycle` or `python -m lifecycle_demo` from the repository root. Tests use synthetic capacity and an injected clock; no network, external service, or real inventory. The snapshot reports capacity = available + held + confirmed. Journal records give the transition sequence and inventory delta, while fault injection checks rollback when event insertion fails.

## Migration and risks

The original version 1 reference initialized a new dedicated store and rejected unrelated legacy stores or unknown versions. The existing independent booking and hold schemas differ in identity semantics; do not copy their rows automatically. Version 2 below adds the explicit offline import and atomic v1 upgrade. No destructive source migration.

SQLite serializes writers, and tenant-scoped expiry can process many rows. Production options include bounded expiry jobs, row-level locks in PostgreSQL, idempotency retention policies, and external event publication using a transactional outbox. The journal is not tamper-proof against database administrators. Authentication, clock integrity/monotonicity, distributed failover, backup restore, workload benchmarks and deployment are outside this model.

## Version 2 and explicit legacy import

The version-2 extension atomically upgrades the merged version-1 schema. Before migration it checks columns, declared types, primary/composite foreign keys, foreign-key integrity, inventory conservation, the initial and terminal event chain for every reservation, and timestamp/delta consistency. Missing, duplicate, orphaned or contradictory events reject the entire upgrade; valid rows retain their historical values and receive quantity 1. Custom v1 views, triggers or journal indexes require explicit migration handling rather than silent removal. A v2 reopen validates schema layout and keys; this is not a comprehensive semantic integrity scan of an arbitrary externally modified v2 database. The tenant clock watermark is initialized from committed journal times. Subsequent mutations reject clock regression within each tenant, including after restart. A failed operation rolls back the watermark together with its state changes. The original positional TTL API remains: `hold(tenant, request, resource, ttl, quantity=2)` reserves two units, rejects a changed quantity under the same key and retains the original deadline. Journal deltas and snapshots count units, not requests.

The standalone `legacy_migration.import_legacy` reads quiesced version-0 source databases in read-only mode and imports them into a new empty lifecycle store. The unscoped hold source requires an explicit tenant mapping. Pools and request-key collisions, dangling references, invalid capacity and nonempty targets block the entire import. Capacity is reconstructed from available units plus outstanding requests; elapsed holds become expired. Imported journal entries describe initial migrated state at import time, not invented historical event times. Deleted legacy holds cannot be recovered, and prior booking deadlines are unknown (terminal placeholder equals import time). Keep independent backups, quiesce source writes, and review mapping before selecting a target. The original source databases are not modified; this is not a live cross-database migration.

Run `python -m unittest -v test_migration test_lifecycle_hardening` and `python -m domain_examples`. Six synthetic scenarios illustrate travel, inventory, compute quota, administration, licenses and approval-capacity decisions. This uses ideas from the alternative lifecycle proposal [PR #12](https://github.com/shai-ar/enterprise-resource-allocation-architecture/pull/12) without replacing the merged public API. The earlier Version 1 discussion above describes the historical baseline. After v2 upgrade, a v1 executable is not compatible; rollback requires restoring a pre-upgrade backup, not merely reverting code. Authentication, operational recovery, retention and very large expiry batches remain separate production concerns.

## Hardening regression contract

Snapshots aggregate only active HELD and CONFIRMED obligations, so indefinitely retained CANCELLED/EXPIRED quantities cannot cause integer overflow even when repeated full-capacity reservations are released. Snapshot and history use deferred read transactions; they read a consistent committed view without requesting the single writer reservation. They can still wait on an exclusive lock, and no throughput claim is made. Sweeping a nonexistent pool returns zero without advancing a tenant's clock watermark.

A new lifecycle database must be empty of user-defined objects. Schema discovery treats the reserved SQLite prefix literally (not as a wildcard), so an unrelated table such as `sqliteXscratch` cannot be ignored. Legacy import also refuses unexpected tables with that prefix. Schema and migration rejection leave source databases unchanged, and the upgrade transaction rolls back without changing the version or adding columns.

The hardening suite reproduces corruption, historical overflow and read-lock regressions against separate real SQLite connections. The public v2 API and schema version remain unchanged. Production authorization, bounded sweeps, full database integrity/backup procedures and external durability are separate work.

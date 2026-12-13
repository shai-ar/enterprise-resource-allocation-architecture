# ADR-001: SQLite transactions for reference reservation invariants

**Status:** Accepted for the educational reference implementation.

## Context

Inventory is a scarce shared resource. Concurrent booking and hold requests must not oversell it. A retry should not consume more inventory, while a changed request using the same idempotency key must be rejected. Some operations need to expire previously held stock.

## Decision

For this deliberately small reference system, use SQLite with `BEGIN IMMEDIATE` and conditional inventory updates. Place every related mutation within a single transaction and use uniqueness constraints for idempotency. Validate identifiers before starting transactions, use parameterized SQL, and treat tenant identity in `booking.py` as trusted upstream input. Keep `booking.py` and `holds.py` independent to avoid implying an unimplemented atomic hold-to-booking transition.

## Consequences

- **Positive:** Atomic decrement plus reservation/hold creation, bounded one-writer behavior, no external infrastructure, deterministic local concurrency tests, and exact replay semantics.
- **Costs:** Contending writers serialize; throughput and lock waits may worsen under load. A SQLite file alone does not provide high availability, multi-region durability or distributed transactions.
- **Threats:** Callers supplying their own tenant or time values can violate expected authorization and expiry policies. Neither module offers authentication, rate limiting, payment handling or a privacy/security boundary.

## Alternatives evaluated

- **PostgreSQL:** Transactional row-level locking / conditional updates would scale concurrent writes better but requires a running database and migration/operations discipline.
- **Optimistic concurrency:** Version columns and compare-and-swap updates could reduce lock duration but add retry logic and conflict handling.
- **Redis TTL:** Suitable for ephemeral caches, not a source of truth for inventory absent an explicitly designed durable reconciliation strategy.
- **Outbox and saga:** Appropriate when confirmation/payment/notification span services; unnecessary for this local transaction-only model.

## Next architectural milestone

Introduce a tenant-scoped durable inventory ledger and an explicit state machine (`HELD -> CONFIRMED | EXPIRED | CANCELLED`), with authorization, trusted database clock, cancellation, schema migrations, idempotency retention policy, and auditable recovery. Prove correctness before adding an HTTP service or UI.

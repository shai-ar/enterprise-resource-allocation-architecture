# Expiring inventory holds: transaction and threat model

This standalone synthetic SQLite component models temporary inventory holds. It is **not integrated** with `booking.py` and is not a production booking, payment, or authentication service.

## State machine

```mermaid
stateDiagram-v2
    [*] --> Available
    Available --> Held: hold succeeds / decrement inventory
    Held --> Held: same active idempotency key / no change
    Held --> Available: expires / increment inventory once
    Held --> [*]: confirmation (future work)
```

A live hold is identified by its key and item. Replaying a live key for the same item returns success without extending its expiry or consuming additional stock. Replaying the key for a different item raises `ValueError("idempotency conflict")`. Expired keys can be reused after their old inventory is returned. Calls with no available capacity return `False` and do not create a hold. Expiry is inclusive (`expires <= now`).

## Consistency guarantees and failure behavior

- `BEGIN IMMEDIATE` serializes SQLite writers. Each hold checks the active idempotency key, decrements inventory conditionally, and inserts the hold in **one transaction**.
- Expired holds are released inside the *same* transaction before a new hold is evaluated. Rollback restores both expiry cleanup and any inventory mutation on error.
- A `CHECK (available >= 0)` constraint and conditional decrement prevent negative inventory. `PRIMARY KEY` prevents two live records with the same hold key. `expire()` deletes and returns each expired hold once.
- The caller supplies `now` for deterministic testing, but **must** use a trusted, nondecreasing clock in a real system. Different callers with inconsistent clocks may release holds prematurely. SQLite single-writer transactions reduce concurrency, and database availability/locking behavior requires operational monitoring.

## Security boundaries and non-goals

No tenant or user authentication is implemented. A caller with access to this API can inspect or affect any modeled item, so it must **never** be deployed as a multi-tenant endpoint. The hold key is a synthetic idempotency identifier, not a credential. Resource quotas, rate limits, per-tenant authorization, cancellation, confirmation, payment integration, expiration workers, observability and disaster recovery are future work.

## Run the evidence

```sh
python -m unittest discover -v
```

Tests exercise concurrent writers, no overselling, live retries, key conflicts, expiry restoration, key reuse and persistence after restart. Each concurrent test uses a real on-disk SQLite database and distinct connections; it does not simulate distributed network faults or PostgreSQL isolation.

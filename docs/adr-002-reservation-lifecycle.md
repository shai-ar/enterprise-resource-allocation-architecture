# ADR-002: Tenant-scoped durable reservation lifecycle

**Status:** Proposed reference implementation for [issue #8](https://github.com/shai-ar/enterprise-resource-allocation-architecture/issues/8); maintainer review required.

## Decision and invariants

Use one file-backed SQLite database for inventory, reservations and a transition ledger. The original booking and holds examples remain separate and unchanged. Each request carries a tenant-scoped immutable identifier, resource, quantity and TTL.

```mermaid
stateDiagram-v2
    [*] --> HELD: debit capacity and record intent
    HELD --> CONFIRMED: before expiry / no additional debit
    HELD --> CANCELLED: before expiry / restore once
    HELD --> EXPIRED: at or after deadline / restore once
    CONFIRMED --> [*]
    CANCELLED --> [*]
    EXPIRED --> [*]
```

For each tenant/resource, total = available + held quantities + confirmed quantities. Restoration occurs only on the first successful cancellation or expiry. Confirmation consumes already-held capacity; it does not debit twice. Confirmed quantities remain allocated indefinitely in this model; fulfillment, returns and replenishment are outside its scope.

Each transition and its ledger entry commit in a single `BEGIN IMMEDIATE` transaction. Parameterized queries bind every reservation and resource access to the trusted tenant supplied by the caller. Unique keys, foreign keys, type/range checks and a conditional update enforce the local transaction contract. History has at most two ordered entries per reservation. It is not a tamper-proof audit trail; direct database access bypasses the application.

## Replay, expiry and failure contract

- Exact replay retains the same key, original deadline and recorded state; changing resource, quantity or TTL raises `Conflict`. Terminal keys are retained indefinitely rather than reused. This differs intentionally from the standalone holds example.
- Expiry is inclusive: at `now >= expires`, a HELD reservation becomes EXPIRED, even when requested confirmation or cancellation races with the sweep.
- Terminal outcomes are immutable. Repeated or competing terminal calls return the actual recorded outcome, not the requested action; clients must inspect `state`.
- A trusted injected clock returns integer seconds inside the write transaction. The per-tenant last committed time prevents backward jumps across restarts. Clock jumps forward, drift and synchronization are deployment risks; callers must never accept client timestamps as a direct clock source.
- Failed holds do not bind keys; transaction errors undo all mutations, including opportunistic expiry cleanup. An explicit tenant sweep can clean up separately after an unsuccessful allocation.
- An absent or inaccessible reservation produces the same `NotFound` response. Insufficient/unknown inventory produces `Unavailable`. Invalid input, conflict and clock regression are distinct domain failures. SQLite lock timeout and other database failures remain infrastructure exceptions; a caller must retry the entire operation only when safe.
- Snapshot reads report committed state, including unswept expired holds. No background expiry worker is supplied. Expiry sweeps are currently tenant-wide and unbounded; large tenants require measured, bounded sweep batches.

## Data migration and rollback

Schema version 1 initializes transactionally in an empty database. A nonempty unversioned, incomplete version-1 or unsupported-version database is rejected. Legacy booking and holds do not have a safe one-to-one mapping: holds lack tenants and historic capacity is not recorded. Do not copy their rows blindly. An explicit migration with tenant mapping, capacity reconciliation, verified backups, dry-run checks and a cutover/rollback plan remains required. Keep the original databases unchanged. This first reference uses a new file, so rollback is reverting application use to the prior independent examples; it does not downgrade version 1.

## Reproduce

From the repository root, Python 3.11+ with SQLite:

```sh
python -m unittest discover -v
python domain_examples.py
```

Tests cover replay, deadline races, tenant isolation, restart, schema rejection, integer bounds, real separate-connection contention, inventory conservation and injected failures at both reservation and ledger inserts. Run the new tests alone with `python -m unittest test_lifecycle -v`.

## Enterprise application map

These are synthetic workflow analogues, not deployments, certifications or independent production references. Portfolio study links are pinned to revision `58eea18b2925721c6b8e429b7b4e75e0733b3687`; the runnable examples are in this repository.

| Domain | Example in [domain_examples.py](../domain_examples.py) | Portfolio concept | What production still needs |
|---|---|---|---|
| Travel | Confirm a two-seat hold; replay a lost response | [P001 concurrent transactions](https://github.com/shai-ar/engineering-portfolio/blob/58eea18b2925721c6b8e429b7b4e75e0733b3687/lessons/001-concurrent-transactions/README.md) | Supplier reconciliation, passenger privacy, payment saga |
| Retail | Release abandoned checkout at expiry | [M04 database engineering / P010 SQLite isolation](https://github.com/shai-ar/engineering-portfolio/blob/58eea18b2925721c6b8e429b7b4e75e0733b3687/lessons/010-sqlite-isolation/README.md) | Warehouse consistency, replenishment, fulfillment outbox |
| Cloud/platform | Reject excess synthetic GPU quota | [M02 concurrency](https://github.com/shai-ar/engineering-portfolio/blob/58eea18b2925721c6b8e429b7b4e75e0733b3687/lessons/013-engineering-workshop/097-concurrency.md) | Admission control, fair scheduling, distributed quota reconciliation |
| Healthcare administration | Cancel synthetic room slot; isolate organizations | [M09 object ownership](https://github.com/shai-ar/engineering-portfolio/blob/58eea18b2925721c6b8e429b7b4e75e0733b3687/lessons/013-engineering-workshop/102-policy.md) | Identity, authorization, privacy controls, operational validation; no clinical decisions |
| Software licensing | Reject changed entitlement quantity under same key | [P001 retry contract](https://github.com/shai-ar/engineering-portfolio/blob/58eea18b2925721c6b8e429b7b4e75e0733b3687/lessons/001-concurrent-transactions/README.md) | Entitlement expiry/revocation, licensing policy, billing integration |
| Finance operations | Expired synthetic review slot rejects late approval | [M10 recovery and sizing](https://github.com/shai-ar/engineering-portfolio/blob/58eea18b2925721c6b8e429b7b4e75e0733b3687/lessons/013-engineering-workshop/177-capacity.md) | Approval segregation, audit retention, regulated controls; no funds movement |

## Non-goals and review gates

This is trusted-caller, single-file, single-writer educational code. It does not authenticate tenants, authorize subjects, encrypt data, prove distributed exactly-once effects, provide high availability, implement import/migration of legacy data, or validate compliance with any industry regulation. Production work needs authenticated tenant binding, limits, monitoring, bounded cleanup, retention, recovery drills, access-controlled/tamper-evident audit export and external consistency mechanisms. Do not deploy the example as a multi-tenant HTTP service.

AI-assisted implementation and documentation; maintainer review and CI at the submitted revision remain required.

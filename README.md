# Enterprise Resource Allocation Architecture

How should a service allocate scarce capacity when requests race, clients retry and temporary claims expire? This reference tests those decisions using synthetic resources and SQLite. The design applies to compute quotas, software licenses and inventory pools.

[Engineering Portfolio](https://github.com/shai-ar/engineering-portfolio) · [Architecture decisions](https://github.com/shai-ar/engineering-portfolio/blob/main/docs/resource-allocation.md) · [Engineering lessons](https://github.com/shai-ar/engineering-portfolio/tree/main/lessons) · [Transaction ADR](docs/adr-001-transactional-inventory.md)

## Run the reference

Use Python 3.11+ with SQLite. The tests need only the standard library.

```sh
python -m unittest discover -v
```

## Allocation guarantees

| Operation | Invariant | Evidence |
|---|---|---|
| [Durable allocation](booking.py) | A tenant and request key identify one allocation. A retry consumes no additional capacity. A changed target conflicts. | [Replay and isolation](test_booking.py) · [Concurrent writers](test_booking_concurrency.py) |
| [Temporary hold](holds.py) | A retry preserves the deadline. Expiry returns capacity once. A failed insert rolls back the decrement. | [Expiry and rollback](test_holds.py) · [State machine](docs/holds.md) |

## Transaction boundaries

```mermaid
flowchart LR
    Client[Trusted caller] --> Allocation[Durable allocation]
    Client --> Hold[Temporary hold]
    Allocation --> A[(Tenant inventory and requests)]
    Hold --> B[(Capacity and deadlines)]
```

Each model uses a separate database. A conditional update guards the last unit and a uniqueness constraint protects the request key. SQLite serializes writers, which simplifies rollback but limits concurrent writes across unrelated resources. The original `Booking.reserve` interface calls the target a `room`. It represents a resource identifier in the synthetic model.

## Enterprise integration decisions

The original booking and hold models retain separate databases. The integrated lifecycle supports tenant-scoped atomic confirmation, cancellation and expiry. [Issue #8](https://github.com/shai-ar/enterprise-resource-allocation-architecture/issues/8) tracks the reference implementation and migration evidence. Production authentication and retention policies remain separate.

Before selecting a deployment architecture, measure contention and recovery under expected load. Row-level locking can isolate independent resource pools. A transactional outbox can coordinate downstream events with local commits. Distributed failover, authentication and external delivery remain outside the tests.

## Integrated tenant-scoped lifecycle

[Lifecycle implementation](lifecycle.py) · [Regression tests](test_lifecycle.py) · [ADR-002](docs/lifecycle.md). Run `python -m lifecycle_demo` for a synthetic hold, confirmation and expiry. The original reference merged in [PR #13](https://github.com/shai-ar/enterprise-resource-allocation-architecture/pull/13), with [30 passing tests and security checks](https://github.com/shai-ar/enterprise-resource-allocation-architecture/actions/runs/50550743888) at revision `4c4b836`. Version 2 supports quantity-aware holds, durable per-tenant clock validation, an atomic v1 upgrade and [explicit offline legacy import](legacy_migration.py). Run `python -m unittest -v test_migration` and `python -m domain_examples` for six synthetic resource-allocation scenarios. [Migration and rollback contract](docs/lifecycle.md). Legacy database files are not changed. The [hardening regressions](test_lifecycle_hardening.py) check historical quantity overflow, read-lock isolation, schema identity and rejection of corrupt migration history.

## Responsible development

[Rights notice](NOTICE.md) · [Security policy](SECURITY.md) · [Contribution policy](CONTRIBUTING.md) · [Credential-management policy](docs/credential-management.md).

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

A shared allocation service needs verified identity, tenant isolation for holds, a trusted clock and a retention policy for request keys. [Issue 8](https://github.com/shai-ar/enterprise-resource-allocation-architecture/issues/8) tracks atomic confirmation and cancellation across the two models. A hold currently cannot be converted to a durable allocation in one transaction.

Before selecting a deployment architecture, measure contention and recovery under expected load. Row-level locking can isolate independent resource pools. A transactional outbox can coordinate downstream events with local commits. Distributed failover, authentication and external delivery remain outside the tests.

## Integrated tenant-scoped lifecycle (review candidate)

[Lifecycle implementation](lifecycle.py) · [Regression tests](test_lifecycle.py) · [ADR-002](docs/lifecycle.md). Run `python -m lifecycle_demo` for a synthetic hold, confirmation and expiry. The isolated v1 database rejects legacy schemas rather than guessing how to migrate identities. This candidate addresses issue #8; maintainer review and CI remain required. It does not modify the existing booking or holds databases.

## Responsible development

[Rights notice](NOTICE.md) · [Security policy](SECURITY.md) · [Contribution policy](CONTRIBUTING.md) · [Credential-management policy](docs/credential-management.md).

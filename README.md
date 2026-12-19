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
| [Integrated lifecycle](lifecycle.py) | Tenant-scoped request keys, atomic terminal transitions, quantity conservation and a durable transition history. | [Lifecycle tests](test_lifecycle.py) · [ADR-002](docs/adr-002-reservation-lifecycle.md) |

## Transaction boundaries

```mermaid
flowchart LR
    Client[Trusted caller] --> Allocation[Durable allocation]
    Client --> Hold[Temporary hold]
    Allocation --> A[(Tenant inventory and requests)]
    Hold --> B[(Capacity and deadlines)]
```

The original models use separate databases. The integrated lifecycle uses a fresh, versioned database with a common reservation and inventory transaction boundary. A conditional update guards the last unit and a uniqueness constraint protects the request key. SQLite serializes writers, which simplifies rollback but limits concurrent writes across unrelated resources. The original `Booking.reserve` interface calls the target a `room`. It represents a resource identifier in the synthetic model.

## Enterprise integration decisions

A shared allocation service needs verified identity, a trusted clock and a retention policy for request keys. The integrated lifecycle demonstrates atomic confirmation, cancellation and expiry for new databases, addressing part of [issue 8](https://github.com/shai-ar/enterprise-resource-allocation-architecture/issues/8). Legacy conversion, authenticated authorization and production deployment remain open. The standalone models are unchanged.

Run `python domain_examples.py` for six synthetic travel, retail, cloud, healthcare administration, licensing and finance-operations examples. See the [domain mapping and limits](docs/adr-002-reservation-lifecycle.md#enterprise-application-map).

Before selecting a deployment architecture, measure contention and recovery under expected load. Row-level locking can isolate independent resource pools. A transactional outbox can coordinate downstream events with local commits. Distributed failover, authentication and external delivery remain outside the tests.

## Responsible development

[Rights notice](NOTICE.md) · [Security policy](SECURITY.md) · [Contribution policy](CONTRIBUTING.md) · [Credential-management policy](docs/credential-management.md).

# Secure Travel Architecture

Part of the [Engineering Portfolio](https://github.com/shai-ar/engineering-portfolio). See the [engineering lessons](https://github.com/shai-ar/engineering-portfolio/tree/main/lessons) and [related case study](https://github.com/shai-ar/engineering-portfolio/blob/main/docs/travel.md) for the learning path, shared evidence and reproduction. This repository retains the original domain reference implementation and its tests.

**A runnable, synthetic reference for transaction-safe reservations and expiring inventory holds.** Designed to demonstrate concurrency engineering, idempotent API semantics, security-conscious development and explicit architectural trade-offs — not to provide a production travel platform.

```sh
python -m unittest discover -v
```

Python 3.11+ and the standard library are sufficient for running the models and tests. The GitHub Actions pipeline runs the tests and Bandit static analysis of both application modules.

## What the repository demonstrates

| Component | Invariant | Evidence |
| --- | --- | --- |
| `booking.py` | An inventory decrement and new reservation commit atomically; tenant-scoped retry returns the prior reservation without a second decrement. Changed retry input conflicts. | [`test_booking.py`](test_booking.py), [`test_booking_concurrency.py`](test_booking_concurrency.py) |
| `holds.py` | A live hold key is idempotent; a key conflict is rejected; expiry restores inventory once; writers never oversell stock. | [`test_holds.py`](test_holds.py) |
| CI | Automated tests and static security analysis of both application modules. | [Regression and security](.github/workflows/ci.yml), [secret audit](.github/workflows/secret-audit.yml) |

## Architecture

```mermaid
flowchart LR
    Caller[Trusted synthetic caller] --> Booking[Booking model]
    Caller --> Holds[Hold model]
    Booking --> DB1[(SQLite booking database)]
    Holds --> DB2[(SQLite holds database)]
```

The models are intentionally **independent**, and there is no shared hold-to-booking confirmation transaction. `BEGIN IMMEDIATE` serializes concurrent writers, while conditional SQL updates and uniqueness constraints enforce inventory and idempotency invariants. [ADR-001](docs/adr-001-transactional-inventory.md) records why this approach was selected and what it cannot guarantee. See the [holds state machine and threat model](docs/holds.md).

## Key limitations

This is not a multi-tenant security boundary: the booking module trusts tenant identity supplied by its caller, while the hold module has no tenant dimension. Neither implements user authentication, authorization, trusted distributed clocks, payments, rate limiting, encryption, audit trails, HTTP APIs or HA/DR. No real guest or payment information is stored. PostgreSQL row-level locking and an outbox/saga design are future alternatives for larger distributed systems.

## Responsible development

[Rights notice](NOTICE.md) · [Security policy](SECURITY.md) · [Contribution policy](CONTRIBUTING.md) · [Credential-management policy](docs/credential-management.md).

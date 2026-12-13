# Secure Travel Architecture

Synthetic reservation reference implementation. SQLite transactions bind inventory decrement and reservation creation atomically; tenant-scoped idempotency prevents duplicate bookings and rejects changed requests. Run `python -m unittest discover -v` with Python 3.11+. CI runs Bandit.

## Design decisions
BEGIN IMMEDIATE serializes writers; parameterized SQL prevents interpolation of user input. Trusted tenant identity is supplied upstream. Tests cover replay across restart, sold-out inventory, cross-tenant access and conflicting requests. No payment or personal data is used.

## Alternatives and limitations
PostgreSQL row locks or optimistic concurrency support larger deployments; outbox and saga patterns address distributed payments and notifications. Inventory holds, expiry, cancellation, dates, authentication, rate limiting, encryption, audit logs, concurrent load tests and disaster recovery remain extensions. SQLite is a single-writer baseline, not a production travel platform.

[Source](booking.py) | [Tests](test_booking.py) | [CI](.github/workflows/ci.yml)

## Rights and responsible contributions

[Rights notice](NOTICE.md) · [Security policy](SECURITY.md) · [Contribution policy](CONTRIBUTING.md).

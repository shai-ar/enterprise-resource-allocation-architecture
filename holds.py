"""Transactional, idempotent inventory holds for synthetic travel inventory.

This standalone reference model intentionally omits authentication and tenant identity.
A single SQLite writer serializes inventory mutations; the clock is supplied
by the caller to make expiry behavior deterministic in tests.
"""

import sqlite3

MAX_SQLITE_INTEGER = (1 << 63) - 1


class Holds:
    """Reserve capacity temporarily without overselling or leaking stock on retry."""

    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        try:
            self._initialize()
        except BaseException:
            self.db.close()
            raise

    def _initialize(self):
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.executescript(
            "CREATE TABLE IF NOT EXISTS stock("
            "id TEXT PRIMARY KEY, available INTEGER NOT NULL CHECK(available >= 0));"
            "CREATE TABLE IF NOT EXISTS holds("
            "id TEXT PRIMARY KEY, item TEXT NOT NULL, expires INTEGER NOT NULL, "
            "FOREIGN KEY(item) REFERENCES stock(id));"
        )
        self.db.execute("CREATE INDEX IF NOT EXISTS holds_expiry ON holds(expires)")

    @staticmethod
    def _identifier(value):
        return isinstance(value, str) and 0 < len(value) <= 128

    @staticmethod
    def _clock(value):
        return type(value) is int and 0 <= value <= MAX_SQLITE_INTEGER

    def _release_expired(self, now):
        """Release expired holds inside an existing write transaction."""
        rows = self.db.execute(
            "SELECT id, item FROM holds WHERE expires <= ?", (now,)
        ).fetchall()
        for key, item in rows:
            self.db.execute("DELETE FROM holds WHERE id = ?", (key,))
            changed = self.db.execute(
                "UPDATE stock SET available = available + 1 "
                "WHERE id = ? AND available < ?", (item, MAX_SQLITE_INTEGER)
            ).rowcount
            if changed != 1:
                raise sqlite3.IntegrityError("cannot restore held inventory")
        return len(rows)

    def seed(self, item, count):
        if not self._identifier(item) or not self._clock(count):
            raise ValueError("invalid stock")
        with self.db:
            self.db.execute("INSERT INTO stock VALUES (?, ?)", (item, count))

    def hold(self, key, item, now, ttl):
        """Return True for a live hold, False when sold out.

        A repeated active key for the same item is a successful replay and never
        changes inventory. Reusing an active key for another item is rejected.
        Expired keys may be reused after their stock is restored atomically.
        """
        if (not self._identifier(key) or not self._identifier(item)
                or not self._clock(now) or type(ttl) is not int
                or not 0 < ttl <= 3600 or now > MAX_SQLITE_INTEGER - ttl):
            raise ValueError("invalid hold")
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._release_expired(now)
            old = self.db.execute(
                "SELECT item FROM holds WHERE id = ?", (key,)
            ).fetchone()
            if old:
                if old[0] != item:
                    raise ValueError("idempotency conflict")
                self.db.commit()
                return True
            changed = self.db.execute(
                "UPDATE stock SET available = available - 1 "
                "WHERE id = ? AND available > 0", (item,)
            ).rowcount
            if changed != 1:
                self.db.commit()
                return False
            self.db.execute(
                "INSERT INTO holds(id, item, expires) VALUES (?, ?, ?)",
                (key, item, now + ttl),
            )
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def expire(self, now):
        if not self._clock(now):
            raise ValueError("invalid clock")
        self.db.execute("BEGIN IMMEDIATE")
        try:
            count = self._release_expired(now)
            self.db.commit()
            return count
        except BaseException:
            self.db.rollback()
            raise

    def close(self):
        self.db.close()

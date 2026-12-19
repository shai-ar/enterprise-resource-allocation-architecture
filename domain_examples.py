"""Runnable synthetic scenarios. Use no customer, patient or production data."""
from pathlib import Path
from tempfile import TemporaryDirectory

from lifecycle import Lifecycle, Unavailable, Conflict, NotFound


def examples():
    with TemporaryDirectory() as work:
        clock = [100]
        db = Lifecycle(Path(work) / "examples.sqlite", lambda: clock[0])

        # Travel: two seats, one checkout hold, lost confirmation response.
        db.seed("travel", "flight-001", 2)
        db.hold("travel", "checkout", "flight-001", 2, 60)
        first = db.confirm("travel", "checkout")
        assert db.confirm("travel", "checkout") == first
        print("Travel:", first.state, db.inventory("travel", "flight-001"))

        # Retail: abandoned baskets free inventory at the exact deadline.
        db.seed("retail", "sku-01", 3)
        db.hold("retail", "basket", "sku-01", 3, 10)
        clock[0] = 110
        assert db.expire("retail") == 1
        db.hold("retail", "replacement", "sku-01", 1, 10)
        print("Retail:", db.inventory("retail", "sku-01"))

        # Cloud: over-quota requests fail without reducing remaining capacity.
        db.seed("cloud", "gpu-quota", 8)
        db.hold("cloud", "job-a", "gpu-quota", 6, 30)
        try:
            db.hold("cloud", "job-b", "gpu-quota", 3, 30)
        except Unavailable:
            pass
        else:
            raise AssertionError("excess quota unexpectedly granted")
        print("Cloud:", db.inventory("cloud", "gpu-quota"))

        # Healthcare administration: a synthetic scheduling slot is cancelled;
        # separate organizations cannot inspect one another's request records.
        db.seed("clinic-a", "room-slot", 1)
        db.seed("clinic-b", "room-slot", 1)
        db.hold("clinic-a", "slot", "room-slot", 1, 20)
        try:
            db.history("clinic-b", "slot")
        except NotFound:
            pass
        else:
            raise AssertionError("cross-organization lookup unexpectedly succeeded")
        db.cancel("clinic-a", "slot")
        print("Scheduling:", db.inventory("clinic-a", "room-slot"))

        # License pools: changing quantity under a replay key is rejected.
        db.seed("licenses", "development", 4)
        db.hold("licenses", "assignment", "development", 2, 20)
        try:
            db.hold("licenses", "assignment", "development", 3, 20)
        except Conflict:
            pass
        else:
            raise AssertionError("changed request unexpectedly accepted")
        print("Licenses:", db.inventory("licenses", "development"))

        # Finance operations: synthetic approval capacity, not a balance
        # or funds transfer. A late approval must not acquire a released slot.
        db.seed("finance", "approval-slots", 1)
        db.hold("finance", "review", "approval-slots", 1, 5)
        clock[0] = 115
        result = db.confirm("finance", "review")
        assert result.state == "EXPIRED"
        print("Finance operations:", result.state, db.inventory("finance", "approval-slots"))


if __name__ == "__main__":
    examples()

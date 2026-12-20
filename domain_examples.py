"""Six synthetic resource-allocation scenarios, no external data/services."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json

from lifecycle import Conflict, Lifecycle, NotFound, Unavailable


def examples():
    with TemporaryDirectory() as work:
        clock = [100]
        db = Lifecycle(Path(work) / "examples.db", lambda: clock[0])
        outcomes = {}
        db.seed("travel", "seats", 2)
        db.hold("travel", "checkout", "seats", 60, quantity=2)
        first = db.confirm("travel", "checkout")
        outcomes["travel"] = {"replay": db.confirm("travel", "checkout") == first,
                              **db.snapshot("travel", "seats")}
        db.seed("retail", "sku", 3)
        db.hold("retail", "basket", "sku", 10, quantity=3)
        clock[0] = 110
        db.expire("retail", "sku")
        db.hold("retail", "replacement", "sku", 10)
        outcomes["retail"] = db.snapshot("retail", "sku")
        db.seed("cloud", "gpu", 8)
        db.hold("cloud", "job-a", "gpu", 30, quantity=6)
        denied = False
        try:
            db.hold("cloud", "job-b", "gpu", 30, quantity=3)
        except Unavailable:
            denied = True
        outcomes["cloud"] = {"overquota_denied": denied, **db.snapshot("cloud", "gpu")}
        db.seed("clinic-a", "slot", 1)
        db.seed("clinic-b", "slot", 1)
        db.hold("clinic-a", "request", "slot", 20)
        denied = False
        try:
            db.history("clinic-b", "request")
        except NotFound:
            denied = True
        db.cancel("clinic-a", "request")
        outcomes["scheduling"] = {"other_tenant_denied": denied, **db.snapshot("clinic-a", "slot")}
        db.seed("licenses", "development", 4)
        db.hold("licenses", "assignment", "development", 20, quantity=2)
        denied = False
        try:
            db.hold("licenses", "assignment", "development", 20, quantity=3)
        except Conflict:
            denied = True
        outcomes["licenses"] = {"changed_quantity_denied": denied,
                                **db.snapshot("licenses", "development")}
        db.seed("finance", "approval-slots", 1)
        db.hold("finance", "review", "approval-slots", 5)
        clock[0] = 115
        outcome = db.confirm("finance", "review")
        outcomes["finance"] = {"late_confirmation": outcome.state,
                               **db.snapshot("finance", "approval-slots")}
        return outcomes


if __name__ == "__main__":
    print(json.dumps(examples(), indent=2, sort_keys=True))

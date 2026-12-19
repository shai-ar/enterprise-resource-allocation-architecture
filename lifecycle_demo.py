"""Run an isolated, synthetic lifecycle example."""
from pathlib import Path
from tempfile import TemporaryDirectory

from lifecycle import Lifecycle


def main():
    with TemporaryDirectory() as directory:
        now = [100]
        model = Lifecycle(str(Path(directory) / "capacity.db"), lambda: now[0])
        model.seed("demo", "compute", 2)
        model.hold("demo", "first", "compute", 10)
        model.hold("demo", "second", "compute", 10)
        model.confirm("demo", "first")
        now[0] = 110
        model.expire("demo", "compute")
        print(model.snapshot("demo", "compute"))
        print(model.history("demo", "second"))


if __name__ == "__main__":
    main()

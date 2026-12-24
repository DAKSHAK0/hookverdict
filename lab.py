"""Replay local deliveries and compare committed SQLite rows to a fixed outcome."""

import argparse
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import sqlite3

from scenario_file import load_case

from order_service import Event, HANDLERS, initialize


@dataclass(frozen=True)
class Scenario:
    deliveries: tuple[tuple[int, Event], ...]
    expected: tuple[str, int, str]

    def timeline(self) -> list[tuple[int, Event]]:
        return sorted(self.deliveries, key=lambda item: item[0])


CREATE = Event("evt-1", "order-1", 1, "created")
SHIP = Event("evt-2", "order-1", 2, "shipped")

SCENARIOS = {
    "duplicate": Scenario(((0, CREATE), (1, CREATE)), ("order-1", 1, "created")),
    "delayed": Scenario(((0, CREATE), (5, SHIP), (3600, CREATE)),
                        ("order-1", 2, "shipped")),
    "out-of-order": Scenario(((0, SHIP), (5, CREATE)), ("order-1", 2, "shipped")),
}

QUERY = "SELECT order_id, version, status FROM orders ORDER BY rowid"


def replay(fixture: str, scenario: Scenario) -> list[tuple[str, int, str]]:
    handler = HANDLERS[fixture]
    with closing(sqlite3.connect(":memory:")) as db:
        initialize(db, fixture)
        for _, event in scenario.timeline():
            with db:
                handler(db, event)
        return db.execute(QUERY).fetchall()


def check(fixture: str, name: str, scenario: Scenario) -> bool:
    rows = replay(fixture, scenario)
    passed = rows == [scenario.expected]
    result = "PASS" if passed else "FAIL"
    print(f"{result} {fixture}/{name} deliveries={len(scenario.deliveries)} orders={len(rows)}")
    if not passed:
        for second, event in scenario.timeline():
            print(f"  +{second}s {event.event_id} {event.order_id} v{event.version} {event.status}")
        print(f"  SQL: {QUERY}")
        print(f"  expected 1 row: {[scenario.expected]}")
        print(f"  actual {len(rows)} row(s): {rows}")
    return passed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", choices=HANDLERS, default="correct")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--file", type=Path, help="local JSON scenario")
    selection.add_argument("--scenario", choices=[*SCENARIOS, "all"], default="all")
    args = parser.parse_args()
    if args.file:
        try:
            scenario = Scenario(*load_case(args.file))
        except (OSError, ValueError, RecursionError) as exc:
            parser.error(f"{args.file}: {exc}")
        return 0 if check(args.fixture, "custom", scenario) else 1
    names = SCENARIOS if args.scenario == "all" else [args.scenario]
    results = [check(args.fixture, name, SCENARIOS[name]) for name in names]
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())

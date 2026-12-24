"""Replay local deliveries and compare committed SQLite rows to a fixed outcome."""

import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict, dataclass
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import sys
from threading import Barrier, BrokenBarrierError

from scenario_file import load_case

from order_service import Event, HANDLERS, initialize


@dataclass(frozen=True)
class Scenario:
    deliveries: tuple[tuple[int, Event], ...]
    expected: tuple[str, int, str]
    concurrent: bool = False
    lost_ack: bool = False

    def __post_init__(self):
        if self.lost_ack:
            attempts = self.timeline()
            if (self.concurrent or len(attempts) != 2 or attempts[0][0] == attempts[1][0]
                    or attempts[0][1] != attempts[1][1]):
                raise ValueError("lost acknowledgement requires two identical sequential deliveries")
        if self.concurrent and len({second for second, _ in self.deliveries}) != 1:
            raise ValueError("concurrent deliveries require a single timestamp")

    def timeline(self) -> list[tuple[int, Event]]:
        return sorted(self.deliveries, key=lambda item: item[0])


CREATE = Event("evt-1", "order-1", 1, "created")
SHIP = Event("evt-2", "order-1", 2, "shipped")

SCENARIOS = {
    "duplicate": Scenario(((0, CREATE), (1, CREATE)), ("order-1", 1, "created")),
    "delayed": Scenario(((0, CREATE), (5, SHIP), (3600, CREATE)),
                        ("order-1", 2, "shipped")),
    "out-of-order": Scenario(((0, SHIP), (5, CREATE)), ("order-1", 2, "shipped")),
    "concurrent": Scenario(((0, CREATE), (0, CREATE)), ("order-1", 1, "created"),
                           concurrent=True),
    "lost-ack": Scenario(((0, CREATE), (30, CREATE)), ("order-1", 1, "created"),
                         lost_ack=True),
}

QUERY = "SELECT order_id, version, status FROM orders ORDER BY rowid"


def replay_concurrent(fixture: str, scenario: Scenario) -> list[tuple[str, int, str]]:
    workers = len(scenario.deliveries)
    start = Barrier(workers, timeout=5)
    with TemporaryDirectory() as folder:
        path = Path(folder) / "orders.sqlite"
        with closing(sqlite3.connect(path)) as db:
            initialize(db, fixture)

        def deliver(event: Event) -> None:
            with closing(sqlite3.connect(path)) as connection:
                start.wait()
                with connection:
                    HANDLERS[fixture](connection, event)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(deliver, event) for _, event in scenario.deliveries]
            for future in futures:
                future.result()  # A failed worker must never count as deduplication.

        with closing(sqlite3.connect(path)) as reader:
            return reader.execute(QUERY).fetchall()


class ReplayMismatch(Exception):
    """A committed checkpoint or write count violated the scenario."""

    def __init__(self, message, rows, checkpoint, retry_writes=None):
        super().__init__(message)
        self.rows = rows
        self.checkpoint = checkpoint
        self.retry_writes = retry_writes


def replay_lost_ack(fixture: str, scenario: Scenario) -> list[tuple[str, int, str]]:
    (_, first), (second, retry) = scenario.timeline()
    handler = HANDLERS[fixture]
    with TemporaryDirectory() as folder:
        path = Path(folder) / "orders.sqlite"
        with closing(sqlite3.connect(path)) as writer:
            initialize(writer, fixture)
            with writer:
                handler(writer, first)

        # Drop the acknowledgement after commit. The retry has no session state.
        with closing(sqlite3.connect(path)) as worker:
            before = worker.execute(QUERY).fetchall()
            if before != [scenario.expected]:
                raise ReplayMismatch(
                    f"before retry expected {[scenario.expected]}, got {before}",
                    before, "before_retry",
                )
            with worker:
                handler(worker, retry)
            writes = worker.total_changes

        with closing(sqlite3.connect(path)) as reader:
            rows = reader.execute(QUERY).fetchall()
        if writes and rows == before:
            raise ReplayMismatch(f"+{second}s {retry.event_id} after lost ack: "
                                 f"expected 0 retry writes, got {writes}, rows={rows}",
                                 rows, "after_retry", writes)
        return rows


def replay(fixture: str, scenario: Scenario) -> list[tuple[str, int, str]]:
    if scenario.lost_ack:
        return replay_lost_ack(fixture, scenario)
    if scenario.concurrent:
        return replay_concurrent(fixture, scenario)
    handler = HANDLERS[fixture]
    with closing(sqlite3.connect(":memory:")) as db:
        initialize(db, fixture)
        for _, event in scenario.timeline():
            with db:
                handler(db, event)
        return db.execute(QUERY).fetchall()


@dataclass
class Outcome:
    status: str
    rows: list[tuple[str, int, str]] | None
    error: dict | None = None


def filesystem_reason(exc: OSError) -> str:
    # Both str(exc) and custom strerror text can contain local paths.
    if exc.errno is None:
        return type(exc).__name__
    return f"[Errno {exc.errno}] {os.strerror(exc.errno)}"


def evaluate(fixture: str, scenario: Scenario, *, json_mode=False) -> Outcome:
    try:
        rows = replay(fixture, scenario)
    except ReplayMismatch as exc:
        return Outcome("assertion_failed", exc.rows, {
            "type": "ReplayMismatch", "message": str(exc),
            "checkpoint": exc.checkpoint, "retry_writes": exc.retry_writes,
        })
    except (OSError, sqlite3.Error, BrokenBarrierError, RuntimeError) as exc:
        message = str(exc)
        if json_mode and isinstance(exc, OSError):
            message = f"Temporary storage unavailable: {filesystem_reason(exc)}"
        return Outcome("runtime_error", None, {"type": type(exc).__name__, "message": message})
    return Outcome("pass" if rows == [scenario.expected] else "assertion_failed", rows)


def print_outcome(fixture: str, name: str, scenario: Scenario, outcome: Outcome):
    if outcome.status == "runtime_error":
        error = outcome.error
        print(f"ERROR {fixture}/{name}: {error['type']}: {error['message']}", file=sys.stderr)
        return
    if outcome.error:
        print(f"FAIL {fixture}/{name} {outcome.error['message']}")
        return
    rows = outcome.rows
    passed = outcome.status == "pass"
    result = "PASS" if passed else "FAIL"
    print(f"{result} {fixture}/{name} deliveries={len(scenario.deliveries)} orders={len(rows)}")
    if not passed:
        if scenario.lost_ack:
            print("  First commit verified, acknowledgement lost, retry delivered.")
        for second, event in scenario.timeline():
            print(f"  +{second}s {event.event_id} {event.order_id} v{event.version} {event.status}")
        print(f"  SQL: {QUERY}")
        print(f"  expected 1 row: {[scenario.expected]}")
        print(f"  actual {len(rows)} row(s): {rows}")


TABLE_FORMAT = "{:<8}  {:<12}  {:>8}  {:>8}  {:<6}  {}"


def print_table_row(fixture, name, scenario, outcome):
    # Only report counts and fixed labels, never data or exception text.
    rows = outcome.rows
    observed = "-" if rows is None else len(rows)
    verdict = {"pass": "PASS", "assertion_failed": "FAIL", "runtime_error": "ERROR"}
    if rows is None:
        detail = "replay unavailable"
    elif outcome.error:
        detail = ("first commit" if outcome.error["checkpoint"] == "before_retry"
                  else "retry wrote data")
    elif len(rows) != 1:
        detail = "row count"
    else:
        fields = ("order_id", "version", "status")
        detail = ", ".join(field for field, expected, actual in zip(fields, scenario.expected, rows[0])
                           if expected != actual) or "-"
    print(TABLE_FORMAT.format(fixture, name, 1, observed, verdict[outcome.status], detail))


def json_result(name, scenario, outcome):
    def order(row):
        return dict(zip(("order_id", "version", "status"), row))

    return {
        "scenario": name,
        "status": outcome.status,
        "expected": [order(scenario.expected)],
        "committed": None if outcome.rows is None else [order(row) for row in outcome.rows],
        "schedule": [{"at": at, **asdict(event)} for at, event in scenario.timeline()],
        "error": outcome.error,
    }


class LabParser(argparse.ArgumentParser):
    def error(self, message):
        # argparse can include arbitrary arguments and paths in its diagnostics.
        safe = "Invalid arguments. See --help."
        for flag in ("--file", "--scenario", "--fixture", "--json", "--table"):
            if message.startswith(f"argument {flag}:"):
                safe = f"Check the value for {flag}. See --help."
                break
        self.input_error(message, safe)

    def input_error(self, message, json_message):
        # Parsing can fail before argparse has visited the output flag.
        options = [arg.partition("=")[0] for arg in sys.argv[1:]]
        if any(option in ("--j", "--js", "--jso", "--json") for option in options):
            print(json.dumps({"version": 1, "status": "input_error", "results": [],
                              "error": {"type": "InputError", "message": json_message}}))
            self.exit(2)
        if "--table" in self._option_string_actions and any(
            option.startswith("--t") and "--table".startswith(option) for option in options
        ):
            self.exit(2, f"Input error: {json_message}\n")
        super().error(message)


class SelectOnce(argparse.Action):
    """Prevent a later selector from silently replacing the first one."""

    def __call__(self, parser, namespace, values, option_string=None):
        if getattr(namespace, self.dest) is not None:
            message = f"{self.option_strings[0]} may only be used once. Run each selection separately."
            parser.input_error(message, message)
        setattr(namespace, self.dest, values)


def main() -> int:
    parser = LabParser(description=__doc__)
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--table", action="store_true",
                        help="compare row counts and outcomes without payload values")
    output.add_argument("--json", action="store_true",
                        help="emit one JSON report with expected and committed rows and failure status")
    parser.add_argument("--fixture", choices=HANDLERS, action=SelectOnce,
                        help="use at most once (default: correct)")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument(
        "--file", type=Path, action="append",
        help="one local JSON scenario per invocation (use --file once)",
    )
    selection.add_argument(
        "--scenario", choices=[*SCENARIOS, "all"], action=SelectOnce,
        help="use at most once (default: all). Concurrent and lost-ack cases "
             "require a writable temporary directory for SQLite.",
    )
    args = parser.parse_args()
    args.fixture = args.fixture or "correct"
    args.scenario = args.scenario or "all"
    if args.file:
        if len(args.file) > 1:
            message = "--file may only be used once. Run each scenario file separately."
            parser.input_error(message, message)
        path = args.file[0]
        try:
            scenario = Scenario(*load_case(path))
        except (OSError, ValueError, RecursionError) as exc:
            if args.table:
                parser.input_error(str(exc), "Check --file access and the UTF-8 JSON scenario schema.")
            reason = filesystem_reason(exc) if isinstance(exc, OSError) else str(exc)
            parser.input_error(f"{path}: {exc}", f"--file: {reason}")
        cases = {"custom": scenario}
    else:
        cases = SCENARIOS if args.scenario == "all" else {args.scenario: SCENARIOS[args.scenario]}

    if args.table:
        print(TABLE_FORMAT.format("FIXTURE", "SCENARIO", "EXPECTED", "OBSERVED", "RESULT", "DETAIL"))
    results = []
    status = "pass"
    for name, case in cases.items():
        outcome = evaluate(args.fixture, case, json_mode=args.json)
        if outcome.status == "runtime_error" or status == "pass":
            status = outcome.status
        if args.json:
            results.append(json_result(name, case, outcome))
        elif args.table:
            print_table_row(args.fixture, name, case, outcome)
        else:
            print_outcome(args.fixture, name, case, outcome)
    if args.json:
        print(json.dumps({"version": 1, "fixture": args.fixture, "status": status,
                          "results": results, "error": None}))
    return 0 if status == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())

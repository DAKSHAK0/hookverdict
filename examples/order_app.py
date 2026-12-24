"""Tiny order projection with a transactional event ledger and a local HTTP demo."""

from http.client import HTTPException
import json
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory


def check_ledger(db):
    """Reject the old ID-only schema without touching the caller's transaction."""
    columns = [row[1].lower() for row in db.execute("PRAGMA table_info(events)")]
    if columns == ["event_id"]:
        raise RuntimeError(
            "ID-only event ledger lacks the original payload needed to detect conflicts. "
            "Keep this database intact. Start a fresh demo with python3 -m examples.order_app"
        )


def initialize(db):
    # Check before executescript, which can commit pending work.
    check_ledger(db)
    db.executescript("""
        CREATE TABLE events (
            event_id TEXT PRIMARY KEY NOT NULL,
            payload TEXT NOT NULL
        );
        CREATE TABLE orders (
            order_id TEXT PRIMARY KEY NOT NULL,
            version INTEGER NOT NULL,
            status TEXT NOT NULL
        );
    """)


def receive(db, event):
    """Call inside one transaction. The HTTP adapter commits before responding."""
    check_ledger(db)
    payload = json.dumps(event, sort_keys=True, allow_nan=False)
    receipt = db.execute("""
        INSERT INTO events (event_id, payload) VALUES (?, ?) ON CONFLICT(event_id) DO NOTHING
    """, (event["event_id"], payload))
    if receipt.rowcount == 0:
        # Compare with this event's receipt, even if the order has since advanced.
        original, = db.execute(
            "SELECT payload FROM events WHERE event_id = ?", (event["event_id"],)
        ).fetchone()
        return "duplicate" if original == payload else "conflict"
    db.execute("""
        INSERT INTO orders VALUES (:order_id, :version, :status)
        ON CONFLICT(order_id) DO UPDATE
        SET version = excluded.version, status = excluded.status
        WHERE excluded.version > orders.version
    """, event)
    return "accepted"


def naive_receive(db, event):
    """Before: replacing rows hides duplicate writes and lets old snapshots win."""
    check_ledger(db)
    db.execute("INSERT OR REPLACE INTO events VALUES (?, ?)",
               (event["event_id"], json.dumps(event, sort_keys=True)))
    db.execute("INSERT OR REPLACE INTO orders VALUES (:order_id, :version, :status)", event)


def _attempts():
    from dataclasses import asdict
    from lab import CREATE, SHIP

    # Expected facts are independent of the callback and checked after every POST.
    shipped, created = asdict(SHIP), asdict(CREATE)
    first = {"evt-2": shipped}
    both = {"evt-1": created, **first}
    return [
        ("first", shipped, 204, 2, first),
        ("duplicate", shipped, 204, 0, first),
        ("late", created, 204, 1, both),
        ("conflict", dict(shipped, status="cancelled"), 409, 0, both),
    ]


def _order_checks(orders):
    # A missing, extra or unrelated row cannot verify the expected order's fields.
    identity = len(orders) == 1 and orders[0][0] == "order-1"
    return {
        "order_identity_ok": identity,
        "order_version_ok": identity and orders[0][1] == 2,
        "order_status_ok": identity and orders[0][2] == "shipped",
    }


def _replay(receiver, results=None, *, field_checks=False):
    from examples.local_receiver import loopback_post

    passed = True
    with TemporaryDirectory() as folder:
        path = Path(folder) / "orders.sqlite"
        with closing(sqlite3.connect(path)) as db:
            initialize(db)
        for label, event, expected_status, expected_writes, expected_events in _attempts():
            status, writes = loopback_post(path, receiver, event, quiet_errors=results is not None)
            with closing(sqlite3.connect(path)) as reader:
                receipts = reader.execute("SELECT event_id, payload FROM events")
                events = {key: json.loads(value) for key, value in receipts}
                orders = reader.execute("SELECT order_id, version, status FROM orders").fetchall()

            ledger_ok = events == expected_events
            checks = _order_checks(orders)
            order_ok = all(checks.values())
            details = checks if field_checks else {}
            ok = status == expected_status and writes == expected_writes and ledger_ok and order_ok
            if results is not None:
                results.append({
                    "scenario": label, "status": "pass" if ok else "assertion_failed",
                    "http_status": status, "expected_http_status": expected_status,
                    "writes": writes, "expected_writes": expected_writes,
                    "ledger_ok": ledger_ok, "order_ok": order_ok, **details,
                })
            else:
                suffix = "".join(f" {name}={value}" for name, value in details.items())
                print(f"{'PASS' if ok else 'FAIL'} {label} HTTP={status} writes={writes}/{expected_writes} "
                      f"ledger={'ok' if ledger_ok else 'mismatch'} order={'ok' if order_ok else 'mismatch'}{suffix}")
            passed = passed and ok
    return passed


def demo(receiver, *, json_mode=False, baseline=None, field_checks=False):
    if not json_mode and baseline is None:
        return _replay(receiver, field_checks=field_checks)

    results = []
    error = None
    try:
        passed = _replay(receiver, results, field_checks=field_checks)
        status = "pass" if passed else "assertion_failed"
    except (OSError, sqlite3.Error, HTTPException, RuntimeError, ValueError):
        passed = False
        status = "runtime_error"
        error = {"type": "DemoError", "message": "Order demo interrupted. Check local SQLite and loopback access."}
    report = {"version": 2 if field_checks else 1, "report": "order_summary", "status": status,
              "results": results, "error": error}
    if baseline is not None:
        from examples.order_baseline import changes

        diff = None if error else changes(baseline, results, field_checks=field_checks)
        passed = passed and not diff
        report.update(report="order_comparison", changes=diff, current_status=status)
        if diff:
            report["status"] = "assertion_failed"
        if not json_mode:
            print(f"Current: {status}")
            if error:
                print(error["message"])
            elif not diff:
                print("MATCH")
            else:
                for item in diff:
                    print(f"DRIFT {item['scenario']} {item['field']} "
                          f"{item['baseline']} -> {item['current']}")
    if json_mode:
        print(json.dumps(report))
    return passed


if __name__ == "__main__":
    from lab import LabParser, SelectOnce
    from examples.order_baseline import load_baseline

    parser = LabParser(description=__doc__)
    # Preserve the former unambiguous argparse abbreviation.
    parser.add_argument("--before", "--b", action="store_true", help="run the deliberately faulty callback")
    parser.add_argument("--json", action="store_true", help="emit database verdicts without payloads")
    parser.add_argument("--field-checks", action="store_true",
                        help="show order identity, version and status checks (v2 summary)")
    parser.add_argument("--baseline", action=SelectOnce, type=Path, metavar="FILE",
                        help="compare with a saved --json summary and fail on drift")
    args = parser.parse_args()
    baseline = None
    if args.baseline is not None:
        try:
            baseline = load_baseline(args.baseline, _attempts(), field_checks=args.field_checks)
        except (OSError, ValueError, RecursionError):
            source = "v2 from --json --field-checks" if args.field_checks else "v1 from --json alone"
            message = f"Use a readable, complete order_summary {source} as the baseline."
            parser.input_error(message, message)
    passed = demo(naive_receive if args.before else receive, json_mode=args.json,
                  baseline=baseline, field_checks=args.field_checks)
    raise SystemExit(0 if passed else 1)

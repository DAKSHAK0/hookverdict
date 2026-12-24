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


def _replay(receiver, results=None):
    from dataclasses import asdict
    from examples.local_receiver import loopback_post
    from lab import CREATE, SHIP

    # Expected facts are independent of the callback and checked after every POST.
    shipped, created = asdict(SHIP), asdict(CREATE)
    first = {"evt-2": shipped}
    both = {"evt-1": created, **first}
    attempts = [
        ("first", shipped, 204, 2, first),
        ("duplicate", shipped, 204, 0, first),
        ("late", created, 204, 1, both),
        ("conflict", dict(shipped, status="cancelled"), 409, 0, both),
    ]
    passed = True
    with TemporaryDirectory() as folder:
        path = Path(folder) / "orders.sqlite"
        with closing(sqlite3.connect(path)) as db:
            initialize(db)
        for label, event, expected_status, expected_writes, expected_events in attempts:
            status, writes = loopback_post(path, receiver, event, quiet_errors=results is not None)
            with closing(sqlite3.connect(path)) as reader:
                receipts = reader.execute("SELECT event_id, payload FROM events")
                events = {key: json.loads(value) for key, value in receipts}
                orders = reader.execute("SELECT order_id, version, status FROM orders").fetchall()

            ledger_ok = events == expected_events
            order_ok = orders == [("order-1", 2, "shipped")]
            ok = status == expected_status and writes == expected_writes and ledger_ok and order_ok
            if results is not None:
                results.append({
                    "scenario": label, "status": "pass" if ok else "assertion_failed",
                    "http_status": status, "expected_http_status": expected_status,
                    "writes": writes, "expected_writes": expected_writes,
                    "ledger_ok": ledger_ok, "order_ok": order_ok,
                })
            else:
                print(f"{'PASS' if ok else 'FAIL'} {label} HTTP={status} writes={writes}/{expected_writes} "
                      f"ledger={'ok' if ledger_ok else 'mismatch'} order={'ok' if order_ok else 'mismatch'}")
            passed = passed and ok
    return passed


def demo(receiver, *, json_mode=False):
    if not json_mode:
        return _replay(receiver)

    results = []
    error = None
    try:
        passed = _replay(receiver, results)
        status = "pass" if passed else "assertion_failed"
    except (OSError, sqlite3.Error, HTTPException, RuntimeError, ValueError):
        passed = False
        status = "runtime_error"
        error = {"type": "DemoError", "message": "Order demo interrupted. Check local SQLite and loopback access."}
    print(json.dumps({
        "version": 1, "report": "order_summary", "status": status,
        "results": results, "error": error,
    }))
    return passed


if __name__ == "__main__":
    from lab import LabParser

    parser = LabParser(description=__doc__)
    parser.add_argument("--before", action="store_true", help="run the deliberately faulty callback")
    parser.add_argument("--json", action="store_true", help="emit database verdicts without payloads")
    args = parser.parse_args()
    raise SystemExit(0 if demo(naive_receive if args.before else receive, json_mode=args.json) else 1)

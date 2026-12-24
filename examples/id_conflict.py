"""Check two synthetic requests against a first-write-wins event ID policy."""

import argparse
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory


def receive(db, request):
    inserted = db.execute("""
        INSERT INTO events (event_id, amount_cents) VALUES (:event_id, :amount_cents)
        ON CONFLICT(event_id) DO NOTHING
    """, request)
    if inserted.rowcount:
        return "accepted"
    original, = db.execute(
        "SELECT amount_cents FROM events WHERE event_id = :event_id", request
    ).fetchone()
    return "duplicate" if original == request["amount_cents"] else "conflict"


HTTP_STATUS = {"accepted": 201, "duplicate": 204, "conflict": 409}


def check_policy(receiver, *, loopback=False):
    if loopback:
        from examples.local_receiver import loopback_post

    passed = True
    for retry_amount, expected in [(1200, "duplicate"), (1500, "conflict")]:
        with TemporaryDirectory() as folder:
            path = Path(folder) / "events.sqlite"
            with closing(sqlite3.connect(path)) as db:
                db.execute("""CREATE TABLE events (
                    event_id TEXT PRIMARY KEY, amount_cents INTEGER NOT NULL
                )""")

            requests = [(1200, "accepted"), (retry_amount, expected)]
            for attempt, (amount, decision) in enumerate(requests, 1):
                request = {"event_id": "evt-1", "amount_cents": amount}
                if loopback:
                    status, writes = loopback_post(path, receiver, request, statuses=HTTP_STATUS)
                    actual = f"HTTP {status}"
                    decision = f"HTTP {HTTP_STATUS[decision]}"
                else:
                    with closing(sqlite3.connect(path)) as writer:
                        with writer:
                            actual = receiver(writer, request)
                        writes = writer.total_changes
                with closing(sqlite3.connect(path)) as reader:
                    rows = reader.execute("SELECT event_id, amount_cents FROM events").fetchall()

                expected_writes = 1 if attempt == 1 else 0
                if actual != decision or rows != [("evt-1", 1200)] or writes != expected_writes:
                    print(f"FAIL {expected} attempt={attempt} evt-1 amount_cents={amount}")
                    print(f"  expected {decision}, writes={expected_writes}, rows=[('evt-1', 1200)]")
                    print(f"  actual {actual}, writes={writes}, rows={rows}")
                    passed = False
                    break
            else:
                detail = f" retry_http={status}" if loopback else ""
                print(f"PASS {expected} evt-1 retry_cents={retry_amount} committed_cents=1200 writes=0{detail}")
    return passed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loopback", action="store_true", help="deliver via disposable local HTTP")
    raise SystemExit(0 if check_policy(receive, loopback=parser.parse_args().loopback) else 1)

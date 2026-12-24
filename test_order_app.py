from contextlib import closing
from dataclasses import asdict
from pathlib import Path
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from examples.local_receiver import loopback_post
from examples.order_app import initialize, naive_receive, receive
from lab import CREATE, SHIP


class OrderAppTests(unittest.TestCase):
    def test_id_only_ledger_is_preserved(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "legacy.sqlite"
            with closing(sqlite3.connect(path)) as db:
                db.executescript("""
                    CREATE TABLE events (event_id TEXT PRIMARY KEY NOT NULL);
                    CREATE TABLE orders (
                        order_id TEXT PRIMARY KEY NOT NULL,
                        version INTEGER NOT NULL, status TEXT NOT NULL
                    );
                    INSERT INTO events VALUES ('evt-1');
                    INSERT INTO orders VALUES ('order-1', 1, 'created');
                """)
            original = path.read_bytes()
            for callback, args in [(initialize, ()), (receive, (asdict(CREATE),)),
                                   (naive_receive, (asdict(SHIP),))]:
                with self.subTest(callback=callback.__name__):
                    with closing(sqlite3.connect(path)) as db:
                        if callback is initialize:
                            db.execute("UPDATE orders SET version = 2")
                        changes = db.total_changes
                        with self.assertRaisesRegex(
                            RuntimeError, r"ID-only.*payload.*python3 -m examples\.order_app"
                        ):
                            callback(db, *args)
                        self.assertEqual(db.total_changes, changes)
                        if callback is initialize:
                            self.assertTrue(db.in_transaction)
                            db.rollback()
                    self.assertEqual(path.read_bytes(), original)

    def test_before_and_after_over_http(self):
        for args, code, duplicate, late in [
            (["--before"], 1, "FAIL duplicate HTTP=204 writes=2/0 ledger=ok order=ok",
             "FAIL late HTTP=204 writes=2/1 ledger=ok order=mismatch"),
            ([], 0, "PASS duplicate HTTP=204 writes=0/0 ledger=ok order=ok",
             "PASS late HTTP=204 writes=1/1 ledger=ok order=ok"),
        ]:
            with self.subTest(args=args):
                result = subprocess.run(
                    [sys.executable, "-m", "examples.order_app", *args],
                    cwd=Path(__file__).resolve().parent, capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertEqual(result.stderr, "")
                self.assertEqual(result.stdout.splitlines(), [
                    "PASS first HTTP=204 writes=2/2 ledger=ok order=ok", duplicate, late,
                    ("FAIL conflict HTTP=204 writes=2/0 ledger=mismatch order=mismatch" if args
                     else "PASS conflict HTTP=409 writes=0/0 ledger=ok order=ok"),
                ])

    def test_conflicts_use_original_receipt_after_order_advances(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "orders.sqlite"
            with closing(sqlite3.connect(path)) as db:
                initialize(db)
            first, shipped = asdict(CREATE), asdict(SHIP)
            for event in (first, shipped):
                self.assertEqual(loopback_post(path, receive, event), (204, 2))

            for retry, code in [
                (dict(shipped, event_id=first["event_id"]), 409),
                (dict(first, order_id="order-2"), 409),
                (dict(first, version=3), 409),
                (dict(first, status="cancelled"), 409),
                (dict(first, amount_cents=1500), 409),
                (dict(reversed(list(first.items()))), 204),
            ]:
                with self.subTest(retry=retry):
                    self.assertEqual(loopback_post(path, receive, retry), (code, 0))
                    with closing(sqlite3.connect(path)) as db:
                        receipts = db.execute("SELECT event_id, payload FROM events")
                        self.assertEqual({key: json.loads(value) for key, value in receipts},
                                         {"evt-1": first, "evt-2": shipped})
                        self.assertEqual(db.execute("SELECT * FROM orders").fetchall(),
                                         [("order-1", 2, "shipped")])

    def test_rollback_does_not_consume_an_event(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "orders.sqlite"
            with closing(sqlite3.connect(path)) as db:
                initialize(db)
                # This connection alone fails after the ledger write.
                db.execute("""
                    CREATE TEMP TRIGGER fail_order BEFORE INSERT ON orders
                    WHEN EXISTS (SELECT 1 FROM events WHERE event_id = 'evt-1')
                    BEGIN SELECT RAISE(ABORT, 'synthetic order failure'); END
                """)
                with self.assertRaisesRegex(sqlite3.IntegrityError, "synthetic order failure"):
                    with db:
                        receive(db, asdict(CREATE))

            with closing(sqlite3.connect(path)) as reader:
                self.assertEqual(reader.execute("SELECT * FROM events").fetchall(), [])
                self.assertEqual(reader.execute("SELECT * FROM orders").fetchall(), [])

            for event, writes, ids, order in [
                (CREATE, 2, [("evt-1",)], ("order-1", 1, "created")),
                (CREATE, 0, [("evt-1",)], ("order-1", 1, "created")),
                (SHIP, 2, [("evt-1",), ("evt-2",)], ("order-1", 2, "shipped")),
            ]:
                self.assertEqual(loopback_post(path, receive, asdict(event)), (204, writes))
                with closing(sqlite3.connect(path)) as reader:
                    events = reader.execute("SELECT event_id FROM events ORDER BY event_id").fetchall()
                    self.assertEqual(events, ids)
                    self.assertEqual(reader.execute("SELECT * FROM orders").fetchall(), [order])

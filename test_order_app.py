from contextlib import closing
from dataclasses import asdict
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from examples.local_receiver import loopback_post
from examples.order_app import initialize, receive
from lab import CREATE, SHIP


class OrderAppTests(unittest.TestCase):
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
                ])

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
                    events = reader.execute("SELECT * FROM events ORDER BY event_id").fetchall()
                    self.assertEqual(events, ids)
                    self.assertEqual(reader.execute("SELECT * FROM orders").fetchall(), [order])

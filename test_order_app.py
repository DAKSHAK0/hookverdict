from contextlib import closing, redirect_stderr, redirect_stdout
from io import StringIO
from dataclasses import asdict
from pathlib import Path
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from examples.local_receiver import loopback_post
from examples.order_app import demo, initialize, naive_receive, receive
from lab import CREATE, SHIP


class OrderAppTests(unittest.TestCase):
    def run_json(self, *args, code):
        process = subprocess.run(
            [sys.executable, "-m", "examples.order_app", "--json", *args],
            cwd=Path(__file__).resolve().parent, capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(process.returncode, code)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def test_distinct_committed_mismatches(self):
        from examples.order_baseline import changes

        def replay(statement, detailed):
            def faulty(db, event):
                decision = receive(db, event)
                if decision == "accepted":
                    db.execute(statement)
                return decision

            with redirect_stdout(StringIO()) as out:
                self.assertFalse(demo(faulty, json_mode=True, field_checks=detailed))
            self.assertNotIn("private-marker", out.getvalue())
            return json.loads(out.getvalue())["results"]

        version = "UPDATE orders SET version=99"
        status = "UPDATE orders SET status='private-marker'"
        self.assertEqual(replay(version, False), replay(status, False))
        before, after = replay(version, True), replay(status, True)
        self.assertEqual(changes(before, after, field_checks=True), [
            {"scenario": scenario, "field": field, "baseline": old, "current": new}
            for scenario in ("first", "duplicate", "late", "conflict")
            for field, old, new in [("order_version_ok", False, True),
                                    ("order_status_ok", True, False)]
        ])

    def test_field_baseline_cli(self):
        flag = "--field-checks"
        good = self.run_json(flag, code=0)
        self.assertEqual(good["version"], 2)
        keys = {"order_identity_ok", "order_version_ok", "order_status_ok"}
        plain = self.run_json(code=0)
        for row, standard in zip(good["results"], plain["results"], strict=True):
            self.assertEqual(row, {**standard, **dict.fromkeys(keys, True)})
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "private-marker.json"
            args = ("--baseline", str(path))
            path.write_text(json.dumps(good), encoding="utf-8")
            self.assertEqual(self.run_json(flag, *args, code=0)["changes"], [])
            drift = self.run_json(flag, "--before", *args, code=1)
            self.assertEqual(drift["version"], 2)
            self.assertEqual([(d["scenario"], d["field"]) for d in drift["changes"]
                              if d["field"] in keys], [
                ("late", "order_version_ok"), ("late", "order_status_ok"),
                ("conflict", "order_status_ok"),
            ])
            self.assertIn("v1", self.run_json(*args, code=2)["error"]["message"])
            path.write_text(json.dumps(plain), encoding="utf-8")
            self.assertIn("v2", self.run_json(flag, *args, code=2)["error"]["message"])
            for edit in [dict(order_status_ok=1), dict(order_version_ok=False),
                         dict(order_identity_ok=False), dict(order_status_ok="private-marker")]:
                rows = good["results"]
                invalid = dict(good, results=[dict(rows[0], **edit), *rows[1:]])
                path.write_text(json.dumps(invalid), encoding="utf-8")
                report = self.run_json(flag, *args, code=2)
                self.assertEqual(report["status"], "input_error")
                self.assertNotIn("private-marker", str(report))

    def test_order_checks_require_one_expected_order(self):
        from examples.order_app import _order_checks

        expected = ("order-1", 2, "shipped")
        other = ("other", 2, "shipped")
        for rows in ([], [other], [expected, other]):
            self.assertFalse(any(_order_checks(rows).values()))

    def test_baseline_comparison(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "private-marker.json"
            good = self.run_json(code=0)
            path.write_text(json.dumps(good), encoding="utf-8")
            args = ("--baseline", str(path))
            match = self.run_json(*args, code=0)
            self.assertEqual(match, dict(good, report="order_comparison",
                                         changes=[], current_status="pass"))

            bad = self.run_json("--before", code=1)
            drift = self.run_json(*args, "--before", code=1)
            self.assertEqual(drift["status"], "assertion_failed")
            self.assertEqual(drift["results"], bad["results"])
            self.assertEqual(drift["changes"], [
                {"scenario": label, "field": field, "baseline": old, "current": new}
                for label, field, old, new in [
                    ("duplicate", "writes", 0, 2),
                    ("late", "writes", 1, 2), ("late", "order_ok", True, False),
                    ("conflict", "http_status", 409, 204), ("conflict", "writes", 0, 2),
                    ("conflict", "ledger_ok", True, False), ("conflict", "order_ok", True, False),
                ]
            ])
            self.assertNotIn("private-marker", str(drift))
            self.assertEqual(json.loads(path.read_text()), good)

            path.write_text(json.dumps(bad), encoding="utf-8")
            same = self.run_json(*args, "--b", code=1)
            self.assertEqual(same["changes"], [])
            self.assertEqual(same["status"], "assertion_failed")
            fixed = self.run_json(*args, code=1)
            self.assertEqual(fixed["current_status"], "pass")
            self.assertEqual(fixed["status"], "assertion_failed")
            self.assertEqual(fixed["changes"][0]["current"], 0)

    def test_invalid_baselines(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "private-marker.json"
            args = ("--baseline", str(path))
            good = self.run_json(code=0)
            rows = good["results"]
            for value in [None, "invalid", '{"version":1,' + json.dumps(good)[1:],
                          json.dumps(dict(good, results=rows[:-1])),
                          json.dumps(dict(good, results=rows[::-1])),
                          json.dumps(dict(good, version=True)),
                          json.dumps(dict(good, status="assertion_failed")),
                          json.dumps(dict(good, payload="private-marker"))]:
                if value is not None:
                    path.write_text(value, encoding="utf-8")
                report = self.run_json(*args, code=2)
                self.assertEqual(report["status"], "input_error")
                self.assertEqual(report["results"], [])
                self.assertNotIn("private-marker", str(report))
            for change in [dict(writes=False), dict(order_ok=1), dict(expected_writes=2),
                           dict(status="assertion_failed"), dict(ledger_ok=False)]:
                altered = [rows[0], dict(rows[1], **change), *rows[2:]]
                path.write_text(json.dumps(dict(good, results=altered)), encoding="utf-8")
                self.assertEqual(self.run_json(*args, code=2)["status"], "input_error")
            path.write_text(json.dumps(good), encoding="utf-8")
            self.assertEqual(self.run_json(*args, *args, code=2)["status"], "input_error")

    def test_json_database_verdicts(self):
        for before in (False, True):
            with self.subTest(before=before):
                report = self.run_json(*(["--before"] if before else []), code=int(before))
                expected = []
                for index, label in enumerate(("first", "duplicate", "late", "conflict")):
                    http = 409 if label == "conflict" else 204
                    writes = (2, 0, 1, 0)[index]
                    expected.append({
                        "scenario": label,
                        "status": "assertion_failed" if before and index else "pass",
                        "http_status": 204 if before else http, "expected_http_status": http,
                        "writes": 2 if before else writes, "expected_writes": writes,
                        "ledger_ok": not before or index < 3, "order_ok": not before or index < 2,
                    })
                # Exact allowlist prevents accidental inclusion of raw receipts or rows.
                self.assertEqual(report, {
                    "version": 1, "report": "order_summary", "results": expected,
                    "status": "assertion_failed" if before else "pass", "error": None,
                })

    def test_json_invalid_argument_is_private(self):
        report = self.run_json("--private-marker", code=2)
        self.assertEqual(report["status"], "input_error")
        self.assertEqual(report["results"], [])
        self.assertNotIn("private-marker", str(report))

    def test_json_wrong_conflict_response_alone_fails(self):
        def ignores_conflict(db, event):
            receive(db, event)

        with redirect_stdout(StringIO()) as out:
            self.assertFalse(demo(ignores_conflict, json_mode=True))
        report = json.loads(out.getvalue())
        self.assertEqual(report["status"], "assertion_failed")
        self.assertEqual(report["results"][-1], {
            "scenario": "conflict", "status": "assertion_failed",
            "http_status": 204, "expected_http_status": 409,
            "writes": 0, "expected_writes": 0, "ledger_ok": True, "order_ok": True,
        })

    def test_json_callback_error_is_private(self):
        def broken(db, event):
            receive(db, event)
            if event["version"] == 1:
                raise sqlite3.OperationalError("private-marker")

        with redirect_stdout(StringIO()) as out, redirect_stderr(StringIO()) as err:
            self.assertFalse(demo(broken, json_mode=True))
        self.assertEqual(err.getvalue(), "")
        self.assertNotIn("private-marker", out.getvalue())
        report = json.loads(out.getvalue())
        self.assertEqual(report["status"], "runtime_error")
        self.assertEqual(report["error"]["type"], "DemoError")
        self.assertEqual([r["scenario"] for r in report["results"]], ["first", "duplicate"])

        baseline = self.run_json(code=0)["results"]
        with redirect_stdout(StringIO()) as out, redirect_stderr(StringIO()) as err:
            self.assertFalse(demo(broken, json_mode=True, baseline=baseline))
        self.assertEqual(err.getvalue(), "")
        comparison = json.loads(out.getvalue())
        self.assertEqual(comparison, dict(report, report="order_comparison",
                                          current_status="runtime_error", changes=None))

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

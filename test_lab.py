from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
from pathlib import Path
import json
import sqlite3
import tempfile
import subprocess
import sys
import unittest
from threading import Barrier
from unittest.mock import patch

from order_service import correct, initialize

from lab import ReplayMismatch, CREATE, SHIP, SCENARIOS, Scenario, main, replay


def cli(*args):
    return subprocess.run(
        [sys.executable, str(Path(__file__).with_name("lab.py")), *args],
        capture_output=True, text=True, timeout=10,
    )


class OutcomeTests(unittest.TestCase):
    def test_duplicate(self):
        case = SCENARIOS["duplicate"]
        self.assertEqual(case.deliveries, ((0, CREATE), (1, CREATE)))
        self.assertEqual(replay("correct", case), [("order-1", 1, "created")])
        self.assertEqual(replay("buggy", case), [("order-1", 1, "created")] * 2)

    def test_lost_ack_after_process_restart(self):
        # Each invocation exits before the next one starts. Only SQLite persists.
        worker = """
import sqlite3
import sys
from contextlib import closing
from lab import SCENARIOS
from order_service import HANDLERS

_, event = SCENARIOS["lost-ack"].timeline()[int(sys.argv[2])]
with closing(sqlite3.connect(sys.argv[1])) as db:
    with db:
        HANDLERS["correct"](db, event)
    print(db.total_changes)
"""
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "orders.sqlite"
            with closing(sqlite3.connect(path)) as db:
                initialize(db, "correct")

            for attempt, expected_changes in enumerate((1, 0)):
                with self.subTest(attempt=attempt):
                    result = subprocess.run(
                        [sys.executable, "-c", worker, str(path), str(attempt)],
                        cwd=Path(__file__).resolve().parent,
                        capture_output=True, text=True, timeout=10,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.strip(), str(expected_changes))
                    with closing(sqlite3.connect(path)) as reader:
                        rows = reader.execute("SELECT order_id, version, status FROM orders")
                        self.assertEqual(rows.fetchall(), [("order-1", 1, "created")])

    def test_lost_ack_reopens_after_commit(self):
        case = SCENARIOS["lost-ack"]
        self.assertEqual(case.timeline(), [(0, CREATE), (30, CREATE)])
        attempts = []

        def observe(db, event):
            attempts.append((db, event, db.execute("SELECT * FROM orders").fetchall()))
            correct(db, event)

        with patch.dict("order_service.HANDLERS", correct=observe):
            self.assertEqual(replay("correct", case), [case.expected])
        first, retry = attempts
        self.assertIsNot(first[0], retry[0])
        self.assertEqual(first[1:], (CREATE, []))
        self.assertEqual(retry[1:], (CREATE, [case.expected]))

        result = cli("--scenario", "lost-ack", "--fixture", "buggy")
        self.assertEqual(result.returncode, 1)
        self.assertIn("First commit verified", result.stdout)
        self.assertIn("actual 2 row(s)", result.stdout)

    def test_lost_ack_rejects_missing_first_commit(self):
        def rollback(db, event):
            correct(db, event)
            db.rollback()

        with patch.dict("order_service.HANDLERS", correct=rollback):
            with self.assertRaisesRegex(ReplayMismatch, "before retry"):
                replay("correct", SCENARIOS["lost-ack"])

    def test_lost_ack_detects_rewrite_of_identical_row(self):
        def overwrite(db, event):
            db.execute("INSERT OR REPLACE INTO orders VALUES (?, ?, ?)",
                       (event.order_id, event.version, event.status))

        with patch.dict("order_service.HANDLERS", correct=overwrite):
            with self.assertRaisesRegex(ReplayMismatch, "expected 0 retry writes, got 1"):
                replay("correct", SCENARIOS["lost-ack"])

    def test_concurrent_duplicate(self):
        case = SCENARIOS["concurrent"]
        self.assertEqual(case.deliveries, ((0, CREATE), (0, CREATE)))
        connections = []
        ready = Barrier(2, timeout=3)

        def observe(db, event):
            connections.append(db)
            ready.wait()
            correct(db, event)

        with patch.dict("order_service.HANDLERS", correct=observe):
            self.assertEqual(replay("correct", case), [("order-1", 1, "created")])
        self.assertIsNot(connections[0], connections[1])
        self.assertEqual(replay("buggy", case), [("order-1", 1, "created")] * 2)

    def test_concurrent_rejects_mixed_times(self):
        with self.assertRaisesRegex(ValueError, "single timestamp"):
            replace(SCENARIOS["delayed"], concurrent=True)

    def test_concurrent_worker_error_is_not_a_pass(self):
        second = replace(CREATE, event_id="second")
        case = replace(SCENARIOS["concurrent"], deliveries=((0, CREATE), (0, second)))

        def fail_second(db, event):
            if event == second:
                raise RuntimeError("delivery failed")
            correct(db, event)

        with patch.dict("order_service.HANDLERS", correct=fail_second):
            with self.assertRaisesRegex(RuntimeError, "delivery failed"):
                replay("correct", case)

    def test_unwritable_temp_directory(self):
        out, err = StringIO(), StringIO()
        with (
            patch.object(sys, "argv", ["lab.py", "--scenario", "concurrent"]),
            patch("lab.TemporaryDirectory", side_effect=PermissionError("temp unavailable")),
            redirect_stdout(out), redirect_stderr(err),
        ):
            self.assertEqual(main(), 1)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("ERROR correct/concurrent: PermissionError: temp unavailable", err.getvalue())

    def test_late_retry(self):
        case = SCENARIOS["delayed"]
        self.assertEqual(case.deliveries, ((0, CREATE), (5, SHIP), (3600, CREATE)))
        self.assertEqual(replay("correct", case), [("order-1", 2, "shipped")])
        self.assertEqual(replay("buggy", case),
                         [("order-1", 2, "shipped"), ("order-1", 1, "created")])

    def test_stale_single_row(self):
        case = SCENARIOS["out-of-order"]
        self.assertEqual(replay("correct", case), [("order-1", 2, "shipped")])
        self.assertEqual(replay("buggy", case), [("order-1", 1, "created")])

    def test_virtual_time_and_stable_ties(self):
        case = Scenario(((9, SHIP), (0, CREATE), (9, CREATE)), SCENARIOS["delayed"].expected)
        self.assertEqual(case.timeline(), [(0, CREATE), (9, SHIP), (9, CREATE)])

    def test_default_cli(self):
        result = cli()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), [
            "PASS correct/duplicate deliveries=2 orders=1",
            "PASS correct/delayed deliveries=3 orders=1",
            "PASS correct/out-of-order deliveries=2 orders=1",
            "PASS correct/concurrent deliveries=2 orders=1",
            "PASS correct/lost-ack deliveries=2 orders=1",
        ])

    def test_failure_cli(self):
        result = cli("--fixture", "buggy")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout.count("FAIL "), 5)
        self.assertIn("+3600s evt-1", result.stdout)
        self.assertIn("expected 1 row: [('order-1', 2, 'shipped')]", result.stdout)
        self.assertIn("actual 1 row(s): [('order-1', 1, 'created')]", result.stdout)
        self.assertEqual(result.stdout, cli("--fixture", "buggy").stdout)

    def test_single_scenario(self):
        result = cli("--fixture", "buggy", "--scenario", "duplicate")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout.count("FAIL "), 1)
        self.assertIn("FAIL buggy/duplicate deliveries=2 orders=2", result.stdout)

    def test_repeated_selectors_are_input_errors(self):
        for flag, first, second in [
            ("--fixture", "buggy", "correct"),
            ("--fixture", "correct", "buggy"),
            ("--fixture", "correct", "correct"),
            ("--scenario", "lost-ack", "duplicate"),
            ("--scenario", "all", "all"),
        ]:
            with self.subTest(flag=flag, first=first, second=second):
                message = f"{flag} may only be used once"
                text = cli(flag, first, flag, second)
                self.assertEqual(text.returncode, 2)
                self.assertEqual(text.stdout, "")
                self.assertIn(message, text.stderr)
                result = cli(f"{flag}={first}", f"{flag}={second}", "--json")
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stderr, "")
                report = json.loads(result.stdout)
                self.assertEqual(report["status"], "input_error")
                self.assertEqual(report["results"], [])
                self.assertIn(message, report["error"]["message"])

    def test_repeated_fixture_rejected_before_file_access(self):
        result = cli("--fixture", "buggy", "--file", "missing.json", "--fixture=correct")
        self.assertEqual(result.returncode, 2)
        self.assertIn("--fixture may only be used once", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_invalid_scenario(self):
        self.assertEqual(cli("--scenario", "unknown").returncode, 2)


class CustomTests(unittest.TestCase):
    example = Path(__file__).parent / "examples" / "return.json"

    def test_custom(self):
        result = cli("--file", self.example)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "PASS correct/custom deliveries=4 orders=1\n")
        result = cli("--file", self.example, "--fixture", "buggy")
        self.assertEqual(result.returncode, 1)
        self.assertIn("('demo-42', 2, 'shipped')", result.stdout)

    def test_schema_errors(self):
        original = self.example.read_text()
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "bad.json"
            for raw in [
                "{", '{"order_id":"x",' + original[1:],
                original.replace('"at": 0', '"at": -1'),
                original.replace('"version": 3', '"version": true'),
                original.replace('"version": 3', '"version": 9223372036854775808'),
                original.replace('"id": "c"', '"id": "a"'),
                original.replace('"returned"', '"other"', 1).replace('"version": 3', '"version": 2'),
                original.replace('"at": 6', '"time": 6'),
                json.dumps(dict(json.loads(original), deliveries=[])),
            ]:
                with self.subTest(raw=raw):
                    path.write_text(raw)
                    result = cli("--file", path)
                    self.assertEqual(result.returncode, 2)
                    self.assertIn("error:", result.stderr)
                    self.assertEqual(result.stdout, "")

    def test_independent_expectation(self):
        data = json.loads(self.example.read_text())
        data["expected"]["status"] = "lost"
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "case.json"
            path.write_text(json.dumps(data))
            result = cli("--file", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("'lost'", result.stdout)

    def test_repeated_file_cannot_hide_failing_scenario(self):
        data = json.loads(self.example.read_text())
        data["expected"]["status"] = "lost"
        with tempfile.TemporaryDirectory() as folder:
            failing = Path(folder) / "failing.json"
            failing.write_text(json.dumps(data))
            self.assertEqual(cli("--file", failing).returncode, 1)
            self.assertEqual(cli("--file", self.example).returncode, 0)
            for args in [
                ("--file", failing, "--file", self.example),
                (f"--file={self.example}", f"--file={failing}"),
                ("--file", self.example, "--file", self.example),
            ]:
                with self.subTest(args=args):
                    result = cli(*args)
                    self.assertEqual(result.returncode, 2)
                    self.assertEqual(result.stdout, "")
                    self.assertIn("--file may only be used once", result.stderr)


class JsonTests(unittest.TestCase):
    def test_custom_rows_and_schedule(self):
        for fixture, code, status, version in [
            ("correct", 0, "pass", 3), ("buggy", 1, "assertion_failed", 2),
        ]:
            with self.subTest(fixture=fixture):
                result = cli("--json", "--fixture", fixture, "--file", CustomTests.example)
                self.assertEqual(result.returncode, code)
                self.assertEqual(result.stderr, "")
                report = json.loads(result.stdout)
                self.assertEqual((report["version"], report["status"]), (1, status))
                case, = report["results"]
                self.assertEqual(case["status"], status)
                self.assertEqual(case["expected"], [
                    {"order_id": "demo-42", "version": 3, "status": "returned"}
                ])
                self.assertEqual(case["committed"][0]["version"], version)
                self.assertEqual([item["at"] for item in case["schedule"]], [0, 6, 9, 60])

    def test_input_errors(self):
        for args in [("--scenario", "unknown"), ("--file", __file__),
                     ("--file", CustomTests.example, "--scenario", "all"),
                     ("--scenario", "all", "--file", CustomTests.example),
                     ("--file", "missing", "--file", CustomTests.example)]:
            with self.subTest(args=args):
                result = cli(*args, "--json")
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stderr, "")
                report = json.loads(result.stdout)
                self.assertEqual(report["status"], "input_error")
                self.assertEqual(report["results"], [])
                self.assertTrue(report["error"]["message"])

    def run_failure(self, *args):
        out, err = StringIO(), StringIO()
        with (patch.object(sys, "argv", ["lab.py", "--json", *args]),
              redirect_stdout(out), redirect_stderr(err)):
            self.assertEqual(main(), 1)
        self.assertEqual(err.getvalue(), "")
        return json.loads(out.getvalue())

    def test_invocation_errors_do_not_echo_paths_in_json(self):
        for path in ["/synthetic/返品 café/input.json", r"C:\synthetic\orders\input.json"]:
            for args in [("--json", "--fiel", path), ("--fixture", path, "--json"),
                         ("--json", f"--scenario={path}"), (f"--fiel={path}", "--json"),
                         ("--json", "--", path), ("--json", "--file", path, path),
                         (f"--json={path}",)]:
                with self.subTest(args=args):
                    result = cli(*args)
                    self.assertEqual(result.returncode, 2)
                    self.assertEqual(result.stderr, "")
                    report = json.loads(result.stdout)
                    self.assertEqual(report["status"], "input_error")
                    self.assertEqual(report["results"], [])
                    self.assertNotIn("synthetic", result.stdout)
                    self.assertIn("--help", report["error"]["message"])

    def test_missing_value_and_plain_argparse_diagnostics(self):
        result = cli("--file", "--json")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stderr, "")
        report = json.loads(result.stdout)
        self.assertEqual(report["status"], "input_error")
        self.assertIn("--file", report["error"]["message"])
        plain = cli("--fiel", "/synthetic/input.json")
        self.assertEqual(plain.returncode, 2)
        self.assertEqual(plain.stdout, "")
        self.assertIn("--fiel /synthetic/input.json", plain.stderr)
        help_result = cli("--help")
        self.assertEqual(help_result.returncode, 0)
        self.assertIn("usage:", help_result.stdout)

    def test_abbreviated_json_flag_on_parse_error(self):
        result = cli("--scenario", "unknown", "--js")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)["status"], "input_error")

    def test_unicode_scenario_path_in_ci(self):
        from examples.ci_report import run_report

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "返送-🧪.json"
            path.write_bytes(CustomTests.example.read_bytes())
            code, report = run_report("--file", path)
            self.assertEqual(code, 0)
            case, = report["results"]
            self.assertEqual(case["scenario"], "custom")
            self.assertEqual(case["committed"], case["expected"])
            path.write_text("{")
            for bad in (path.with_suffix(".missing"), path):
                code, report = run_report("--file", bad)
                self.assertEqual((code, report["status"]), (2, "input_error"))
                message = report["error"]["message"]
                self.assertIn("--file", message)
                serialized = json.dumps(report, ensure_ascii=False)
                self.assertNotIn(folder, serialized)
                self.assertNotIn(bad.name, serialized)
                self.assertIn(str(bad), cli("--file", bad).stderr)

    def test_storage_path_only_in_plain_diagnostic(self):
        with tempfile.TemporaryDirectory() as folder:
            blocker = Path(folder) / "返送-🧪.json"
            blocker.touch()
            # A regular file cannot hold the temporary SQLite directory.
            with patch.object(tempfile, "tempdir", str(blocker)):
                report = self.run_failure("--scenario", "lost-ack")
                err = StringIO()
                with (patch.object(sys, "argv", ["lab.py", "--scenario", "lost-ack"]),
                      redirect_stderr(err)):
                    self.assertEqual(main(), 1)
            self.assertIn(str(blocker), err.getvalue())
            case, = report["results"]
            self.assertEqual(report["status"], "runtime_error")
            self.assertIsNone(case["committed"])
            self.assertEqual(case["error"]["type"], "NotADirectoryError")
            self.assertIn("storage", case["error"]["message"])
            self.assertNotIn(folder, json.dumps(report, ensure_ascii=False))
            self.assertNotIn(blocker.name, json.dumps(report, ensure_ascii=False))

    def test_storage_error(self):
        def read_only(db, event):
            db.execute("PRAGMA query_only = ON")
            correct(db, event)

        with patch.dict("order_service.HANDLERS", correct=read_only):
            report = self.run_failure("--file", str(CustomTests.example))
        self.assertEqual(report["status"], "runtime_error")
        case, = report["results"]
        self.assertEqual(case["status"], "runtime_error")
        self.assertIsNone(case["committed"])
        self.assertEqual(case["error"]["type"], "OperationalError")
        self.assertIn("readonly", case["error"]["message"])

    def test_mixed_results(self):
        with patch("lab.TemporaryDirectory", side_effect=PermissionError("no storage")):
            report = self.run_failure("--fixture", "buggy")
        self.assertEqual(report["status"], "runtime_error")
        self.assertEqual([case["status"] for case in report["results"]],
                         ["assertion_failed"] * 3 + ["runtime_error"] * 2)
        self.assertEqual(len(report["results"][0]["committed"]), 2)

    def test_lost_ack_checkpoint(self):
        def overwrite(db, event):
            db.execute("INSERT OR REPLACE INTO orders VALUES (?, ?, ?)",
                       (event.order_id, event.version, event.status))

        for handler, checkpoint, writes in [(overwrite, "after_retry", 1),
                                             (lambda db, event: None, "before_retry", None)]:
            with patch.dict("order_service.HANDLERS", correct=handler):
                report = self.run_failure("--scenario", "lost-ack")
            case, = report["results"]
            self.assertEqual(case["status"], "assertion_failed")
            self.assertEqual(case["committed"], case["expected"] if writes else [])
            self.assertEqual(case["error"]["checkpoint"], checkpoint)
            self.assertEqual(case["error"]["retry_writes"], writes)


class TableTests(unittest.TestCase):
    def test_all_scenarios(self):
        for fixture, code, verdict in [("correct", 0, "PASS"), ("buggy", 1, "FAIL")]:
            result = cli("--table", "--fixture", fixture)
            self.assertEqual(result.returncode, code)
            self.assertEqual(result.stderr, "")
            header, *rows = [line.split() for line in result.stdout.splitlines()]
            self.assertEqual(header, "FIXTURE SCENARIO EXPECTED OBSERVED RESULT DETAIL".split())
            self.assertEqual([row[1] for row in rows], list(SCENARIOS))
            for row in rows:
                observed = "2" if fixture == "buggy" and row[1] != "out-of-order" else "1"
                self.assertEqual(row[:5], [fixture, row[1], "1", observed, verdict])
            if fixture == "buggy":
                self.assertIn("version, status", result.stdout)
                self.assertIn("row count", result.stdout)

    def test_custom_values_and_paths_stay_private(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "private.json"
            data = json.loads(CustomTests.example.read_text())
            data["order_id"] = "private-order"
            data["deliveries"][0]["id"] = "private-event"
            data["expected"]["status"] = "private-status"
            path.write_text(json.dumps(data))
            result = cli("--table", "--file", path)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stderr, "")
            self.assertEqual(result.stdout.splitlines()[1].split(),
                             ["correct", "custom", "1", "1", "FAIL", "status"])
            for args in [("--table", "--file", str(path) + ".missing"),
                         ("--fiel", path, "--tab")]:
                result = cli(*args)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, "")
                self.assertNotIn("private", result.stderr)
                self.assertNotIn(folder, result.stderr)

            path.write_bytes(b"\xff")
            invalid = cli("--table", "--file", path)
            self.assertEqual(invalid.returncode, 2)
            self.assertIn("UTF-8", invalid.stderr)
            self.assertNotIn("0xff", invalid.stderr)

    def test_json_and_table_are_exclusive(self):
        for args in [("--json", "--table"), ("--table", "--json")]:
            result = cli(*args)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(json.loads(result.stdout)["status"], "input_error")
            self.assertEqual(result.stderr, "")

    def test_checkpoint_and_runtime_failures(self):
        def rewrite(db, event):
            db.execute("INSERT OR REPLACE INTO orders VALUES (?, ?, ?)",
                       (event.order_id, event.version, event.status))

        for fault, expected in [
            (patch.dict("order_service.HANDLERS", correct=lambda db, event: None),
             "1 0 FAIL first commit"),
            (patch.dict("order_service.HANDLERS", correct=rewrite), "1 1 FAIL retry wrote data"),
            (patch("lab.TemporaryDirectory", side_effect=PermissionError("private-path")),
             "1 - ERROR replay unavailable"),
        ]:
            out, err = StringIO(), StringIO()
            with (fault, patch.object(sys, "argv", ["lab.py", "--table", "--scenario", "lost-ack"]),
                  redirect_stdout(out), redirect_stderr(err)):
                self.assertEqual(main(), 1)
            self.assertEqual(err.getvalue(), "")
            self.assertEqual(out.getvalue().splitlines()[1].split(),
                             ["correct", "lost-ack", *expected.split()])

from contextlib import redirect_stdout
from io import StringIO
import unittest

from examples.id_conflict import check_policy, receive


class EventIdTests(unittest.TestCase):
    def test_identical_and_conflicting_retries(self):
        output = StringIO()
        with redirect_stdout(output):
            self.assertTrue(check_policy(receive))
        self.assertIn("PASS duplicate", output.getvalue())
        self.assertIn("PASS conflict", output.getvalue())

    def test_silently_ignored_conflict(self):
        def ignore(db, request):
            return "accepted" if receive(db, request) == "accepted" else "duplicate"

        output = StringIO()
        with redirect_stdout(output):
            self.assertFalse(check_policy(ignore))
        self.assertIn("FAIL conflict attempt=2", output.getvalue())
        self.assertIn("actual duplicate, writes=0", output.getvalue())

    def test_overwrite_despite_conflict_response(self):
        def overwrite(db, request):
            decision = receive(db, request)
            if decision == "conflict":
                db.execute("UPDATE events SET amount_cents = :amount_cents", request)
            return decision

        output = StringIO()
        with redirect_stdout(output):
            self.assertFalse(check_policy(overwrite))
        self.assertIn("actual conflict, writes=1, rows=[('evt-1', 1500)]", output.getvalue())

    def test_identical_retry_must_not_rewrite_the_original(self):
        def rewrite(db, request):
            decision = receive(db, request)
            if decision == "duplicate":
                db.execute("UPDATE events SET amount_cents = amount_cents")
            return decision

        output = StringIO()
        with redirect_stdout(output):
            self.assertFalse(check_policy(rewrite))
        self.assertIn("FAIL duplicate attempt=2", output.getvalue())
        self.assertIn("actual duplicate, writes=1, rows=[('evt-1', 1200)]", output.getvalue())

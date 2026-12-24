from contextlib import redirect_stdout
from dataclasses import asdict
from io import StringIO
import unittest

from examples.local_receiver import check_receiver, receive
from lab import CREATE


class ReceiverTests(unittest.TestCase):
    def test_identical_posts_and_committed_first_order(self):
        attempts = []

        def local(db, payload):
            attempts.append((payload, db.execute("SELECT count(*) FROM orders").fetchone()[0]))
            receive(db, payload)

        with redirect_stdout(StringIO()):
            self.assertTrue(check_receiver(local))
        self.assertEqual(attempts, [(asdict(CREATE), 0), (asdict(CREATE), 1)])

    def test_retry_cannot_mask_missing_first_commit(self):
        attempts = []

        def only_on_retry(db, payload):
            attempts.append(payload)
            if len(attempts) == 2:
                receive(db, payload)

        output = StringIO()
        with redirect_stdout(output):
            self.assertFalse(check_receiver(only_on_retry))
        self.assertEqual(len(attempts), 2)
        self.assertIn("FAIL loopback/duplicate deliveries=2 orders=1", output.getvalue())
        self.assertIn("delivery 1", output.getvalue())
        self.assertIn("got []", output.getvalue())

    def test_successful_responses_can_hide_duplicate_rows(self):
        def insert_every_time(db, payload):
            db.execute("INSERT INTO orders VALUES (:order_id, :version, :status)", payload)

        output = StringIO()
        with redirect_stdout(output):
            self.assertFalse(check_receiver(insert_every_time))
        self.assertIn("FAIL loopback/duplicate deliveries=2 orders=2", output.getvalue())
        self.assertIn("delivery 2", output.getvalue())

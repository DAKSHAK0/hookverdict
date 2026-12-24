"""Exercise a local Python receiver with the built-in duplicate schedule."""

from contextlib import closing
from dataclasses import asdict
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Thread

from lab import QUERY, SCENARIOS


def receive(db, payload):
    """Sample callback. The adapter owns the transaction."""
    db.execute("""
        INSERT INTO orders (order_id, version, status)
        SELECT :order_id, :version, :status
        WHERE NOT EXISTS (SELECT 1 FROM orders WHERE order_id = :order_id)
    """, payload)


def check_receiver(receiver):
    case = SCENARIOS["duplicate"]
    with TemporaryDirectory() as folder:
        path = Path(folder) / "orders.sqlite"
        with closing(sqlite3.connect(path)) as db:
            # Leave duplicates possible so a broken receiver is observable.
            db.execute("CREATE TABLE orders (order_id TEXT, version INTEGER, status TEXT)")

        class Handler(BaseHTTPRequestHandler):
            def setup(self):
                self.request.settimeout(3)
                super().setup()

            def log_message(self, *args):
                pass

            def do_POST(self):
                # Only accept the exact synthetic event from this example.
                if self.path != "/orders" or self.headers.get("Content-Length") != str(len(body)):
                    self.send_error(400)
                    return
                request = self.rfile.read(len(body))
                if request != body:
                    self.send_error(400)
                    return
                with closing(sqlite3.connect(path)) as writer, writer:
                    receiver(writer, json.loads(request))
                self.send_response(204)
                self.end_headers()

        body = json.dumps(asdict(case.deliveries[0][1])).encode()
        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            try:
                for _, event in case.timeline():
                    with closing(HTTPConnection(*server.server_address, timeout=5)) as client:
                        client.request("POST", "/orders", json.dumps(asdict(event)).encode(),
                                       {"Content-Type": "application/json"})
                        with client.getresponse() as response:
                            if response.status != 204:
                                raise RuntimeError(f"receiver returned HTTP {response.status}")
            finally:
                server.shutdown()
                thread.join()

        with closing(sqlite3.connect(path)) as reader:
            rows = reader.execute(QUERY).fetchall()
        passed = rows == [case.expected]
        print(f"{'PASS' if passed else 'FAIL'} loopback/duplicate deliveries=2 orders={len(rows)}")
        if not passed:
            print(f"  expected {[case.expected]}, got {rows}")
        return passed


if __name__ == "__main__":
    raise SystemExit(0 if check_receiver(receive) else 1)

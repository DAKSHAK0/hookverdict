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


def loopback_post(path, receiver, payload, *, statuses=None, quiet_errors=False):
    """Send one exact synthetic payload and observe the committed write count."""
    route = "/orders" if statuses is None else "/events"
    body = json.dumps(payload).encode()

    class Server(HTTPServer):
        def handle_error(self, request, client_address):
            # JSON callers handle the disconnect without logging handler tracebacks.
            if not quiet_errors:
                super().handle_error(request, client_address)

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(3)
            super().setup()

        def log_message(self, *args):
            pass

        def do_POST(self):
            if self.path != route or self.headers.get("Content-Length") != str(len(body)):
                self.send_error(400)
                return
            request = self.rfile.read(len(body))
            if request != body:
                self.send_error(400)
                return
            with closing(sqlite3.connect(path)) as writer:
                with writer:
                    decision = receiver(writer, json.loads(request))
                writes = writer.total_changes
            if statuses is None:
                self.send_response(409 if decision == "conflict" else 204)
            else:
                self.send_response(statuses.get(decision, 500))
            self.send_header("X-SQLite-Changes", str(writes))
            self.end_headers()

    with Server(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            with closing(HTTPConnection(*server.server_address, timeout=5)) as client:
                client.request("POST", route, body, {"Content-Type": "application/json"})
                with client.getresponse() as response:
                    return response.status, int(response.getheader("X-SQLite-Changes", "-1"))
        finally:
            server.shutdown()
            thread.join()


def check_receiver(receiver):
    case = SCENARIOS["duplicate"]
    with TemporaryDirectory() as folder:
        path = Path(folder) / "orders.sqlite"
        with closing(sqlite3.connect(path)) as db:
            # Leave duplicates possible so a broken receiver is observable.
            db.execute("CREATE TABLE orders (order_id TEXT, version INTEGER, status TEXT)")

        snapshots = []
        for _, event in case.timeline():
            status, _ = loopback_post(path, receiver, asdict(event))
            if status != 204:
                raise RuntimeError(f"receiver returned HTTP {status}")
            # Read committed state before a retry can repair a missed write.
            with closing(sqlite3.connect(path)) as reader:
                snapshots.append(reader.execute(QUERY).fetchall())

        passed = all(rows == [case.expected] for rows in snapshots)
        result = "PASS" if passed else "FAIL"
        print(f"{result} loopback/duplicate deliveries={len(snapshots)} orders={len(snapshots[-1])}")
        for attempt, rows in enumerate(snapshots, start=1):
            if rows != [case.expected]:
                print(f"  delivery {attempt}: expected {[case.expected]}, got {rows}")
        return passed


if __name__ == "__main__":
    raise SystemExit(0 if check_receiver(receive) else 1)

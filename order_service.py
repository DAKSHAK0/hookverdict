"""Two synthetic handlers for full order snapshots."""

from dataclasses import dataclass
import sqlite3


@dataclass(frozen=True)
class Event:
    event_id: str
    order_id: str
    version: int
    status: str


def initialize(db: sqlite3.Connection, fixture: str) -> None:
    db.execute("""CREATE TABLE orders (
        order_id TEXT NOT NULL, version INTEGER NOT NULL, status TEXT NOT NULL
    )""")
    if fixture == "correct":
        db.execute("CREATE UNIQUE INDEX one_order ON orders(order_id)")


def correct(db: sqlite3.Connection, event: Event) -> None:
    db.execute("""
        INSERT INTO orders VALUES (?, ?, ?)
        ON CONFLICT(order_id) DO UPDATE
        SET version = excluded.version, status = excluded.status
        WHERE excluded.version > orders.version
    """, (event.order_id, event.version, event.status))


def buggy(db: sqlite3.Connection, event: Event) -> None:
    # Deliberate defects: every create inserts, and updates assume creation
    # already arrived. An update before creation silently affects zero rows.
    if event.version == 1:
        db.execute("INSERT INTO orders VALUES (?, ?, ?)",
                   (event.order_id, event.version, event.status))
    else:
        db.execute("UPDATE orders SET version = ?, status = ? WHERE order_id = ?",
                   (event.version, event.status, event.order_id))


HANDLERS = {"correct": correct, "buggy": buggy}

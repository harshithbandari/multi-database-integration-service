"""Append-only document events, with a single authoritative writer."""
from __future__ import annotations

import json
from contextlib import contextmanager
import sqlite3
import threading
from pathlib import Path

from .model import Cursor, entity_id, event, next_cursor, normalize


class SQLiteDocumentStore:
    """Local stand-in for MongoDB: stores full nested JSON, not normalized rows."""

    def __init__(self, path: str | Path):
        self.path = str(path)
        with self.connect() as connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    event_id INTEGER PRIMARY KEY,
                    updated_at TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    entity_id TEXT NOT NULL,
                    document TEXT NOT NULL
                )
            """)
            connection.execute("CREATE INDEX IF NOT EXISTS cursor_ix ON events(updated_at,event_id)")
            connection.execute("CREATE INDEX IF NOT EXISTS entity_ix ON events(kind,entity_id,event_id)")

    @contextmanager
    def connect(self):
        connection = sqlite3.connect(self.path, timeout=15)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    @staticmethod
    def _cursor(connection):
        row = connection.execute("SELECT updated_at,event_id FROM events ORDER BY event_id DESC LIMIT 1").fetchone()
        return Cursor(row["updated_at"], row["event_id"]) if row else Cursor()

    def latest_cursor(self) -> Cursor:
        with self.connect() as connection:
            return self._cursor(connection)

    def append(self, kind: str, payload: dict) -> dict:
        document = normalize(kind, payload)
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            if kind == "order" and not connection.execute(
                "SELECT 1 FROM events WHERE kind='customer' AND entity_id=? LIMIT 1",
                (document["customer_id"],),
            ).fetchone():
                raise ValueError("Order references an unknown customer")
            cursor = next_cursor(self._cursor(connection))
            item = event(kind, document, cursor)
            connection.execute("INSERT INTO events VALUES (?,?,?,?,?)", (
                cursor.event_id, cursor.updated_at, kind, item["entity_id"],
                json.dumps(document, sort_keys=True, separators=(",", ":")),
            ))
            return item

    def changes(self, after: Cursor, limit: int) -> list[dict]:
        with self.connect() as connection:
            rows = connection.execute(
                """SELECT event_id,updated_at,kind,entity_id,document
                FROM events WHERE updated_at > ? OR (updated_at=? AND event_id>?)
                ORDER BY updated_at,event_id LIMIT ?""",
                (after.updated_at, after.updated_at, after.event_id, limit),
            ).fetchall()
            return [{**dict(row), "document": json.loads(row["document"])} for row in rows]


class MongoDocumentStore:
    """MongoDB source; one REST writer process owns monotonic ordering.

    Each write is one atomic immutable event insertion. This deliberately
    avoids a current-document + event-log dual-write across collections.
    """
    def __init__(self, uri: str, database: str = "integration_source"):
        from pymongo import MongoClient

        self.client = MongoClient(uri, serverSelectionTimeoutMS=5000, retryWrites=True)
        self.collection = self.client[database]["document_events"]
        self.collection.create_index([("updated_at", 1), ("event_id", 1)], unique=True)
        self.collection.create_index([("kind", 1), ("entity_id", 1), ("event_id", -1)])
        self._lock = threading.Lock()

    def latest_cursor(self) -> Cursor:
        row = self.collection.find_one(sort=[("event_id", -1)])
        return Cursor(row["updated_at"], row["event_id"]) if row else Cursor()

    def append(self, kind: str, payload: dict) -> dict:
        document = normalize(kind, payload)
        with self._lock:
            if kind == "order" and not self.collection.find_one(
                {"kind": "customer", "entity_id": document["customer_id"]}, {"_id": 1}
            ):
                raise ValueError("Order references an unknown customer")
            cursor = next_cursor(self.latest_cursor())
            item = event(kind, document, cursor)
            # A sequence collision raises, rather than silently overwriting.
            self.collection.insert_one({"_id": cursor.event_id, **item})
            return item

    def changes(self, after: Cursor, limit: int) -> list[dict]:
        query = {"$or": [{"updated_at": {"$gt": after.updated_at}},
                         {"updated_at": after.updated_at, "event_id": {"$gt": after.event_id}}]}
        return list(self.collection.find(query, {"_id": 0})
                    .sort([("updated_at", 1), ("event_id", 1)]).limit(limit))

"""Normalized relational destination, with batch and watermark in one transaction."""
from __future__ import annotations

from contextlib import contextmanager
import sqlite3
from pathlib import Path

from .model import Cursor, EPOCH, entity_id, event_cursor, normalize

DDL = (
    """CREATE TABLE IF NOT EXISTS checkpoint (
       stream TEXT PRIMARY KEY, updated_at TEXT NOT NULL, event_id BIGINT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS customers (
       customer_id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL,
       street TEXT NOT NULL, city TEXT NOT NULL, region TEXT NOT NULL,
       postal_code TEXT NOT NULL, country TEXT NOT NULL,
       updated_at TEXT NOT NULL, event_id BIGINT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS orders (
       order_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL REFERENCES customers(customer_id),
       status TEXT NOT NULL CHECK(status IN ('pending','paid','shipped','cancelled')),
       total_cents BIGINT NOT NULL CHECK(total_cents >= 0),
       updated_at TEXT NOT NULL, event_id BIGINT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS order_items (
       order_id TEXT NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
       line_id TEXT NOT NULL, sku TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity > 0),
       unit_price_cents INTEGER NOT NULL CHECK(unit_price_cents >= 0),
       PRIMARY KEY(order_id,line_id))""",
    "CREATE INDEX IF NOT EXISTS orders_customer_ix ON orders(customer_id)",
)


class Warehouse:
    def __init__(self, path: str | Path | None = None, postgres_dsn: str | None = None):
        if not (path or postgres_dsn):
            raise ValueError("Specify a local warehouse path or PostgreSQL DSN")
        self.path, self.postgres_dsn = str(path) if path else None, postgres_dsn
        with self.transaction(write=True) as connection:
            for statement in DDL:
                self.execute(connection, statement)
            self.execute(connection, """INSERT INTO checkpoint(stream,updated_at,event_id)
                VALUES (?,?,?) ON CONFLICT(stream) DO NOTHING""", ("documents", EPOCH, 0))

    @contextmanager
    def transaction(self, write: bool = False):
        if self.postgres_dsn:
            import psycopg
            from psycopg.rows import dict_row

            connection = psycopg.connect(self.postgres_dsn, row_factory=dict_row, connect_timeout=5)
        else:
            connection = sqlite3.connect(self.path, timeout=15)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys=ON")
        try:
            if write and not self.postgres_dsn:
                connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def execute(self, connection, sql: str, params: tuple = ()):
        return connection.execute(sql.replace("?", "%s") if self.postgres_dsn else sql, params)

    def _checkpoint(self, connection, lock: bool = False) -> Cursor:
        query = "SELECT updated_at,event_id FROM checkpoint WHERE stream=?"
        if lock and self.postgres_dsn:
            query += " FOR UPDATE"
        row = self.execute(connection, query, ("documents",)).fetchone()
        return Cursor(row["updated_at"], row["event_id"])

    def checkpoint(self) -> Cursor:
        with self.transaction() as connection:
            return self._checkpoint(connection)

    def apply(self, events: list[dict]) -> int:
        """Apply strictly contiguous source events, skipping committed duplicates.

        Missing event IDs trigger rollback rather than skipping unseen data.
        A source reset requires an explicit destination rebuild, not overwriting
        an existing checkpoint.
        """
        count = 0
        with self.transaction(write=True) as connection:
            checkpoint = self._checkpoint(connection, lock=True)
            previous_in_page = None
            for item in events:
                cursor = event_cursor(item)
                if previous_in_page is not None and cursor <= previous_in_page:
                    raise ValueError("Change page must be strictly ordered")
                previous_in_page = cursor
                if cursor <= checkpoint:
                    continue
                if cursor.event_id != checkpoint.event_id + 1:
                    raise ValueError("Change-feed event sequence gap")
                kind = item["kind"]
                document = normalize(kind, item["document"])
                if entity_id(kind, document) != item["entity_id"]:
                    raise ValueError("Envelope and document IDs differ")
                if kind == "customer":
                    self._customer(connection, document, cursor)
                else:
                    self._order(connection, document, cursor)
                checkpoint = cursor
                count += 1
            self.execute(connection, """UPDATE checkpoint SET updated_at=?,event_id=?
                WHERE stream=?""", (checkpoint.updated_at, checkpoint.event_id, "documents"))
        return count

    def _customer(self, connection, p: dict, c: Cursor):
        a = p["address"]
        self.execute(connection, """
            INSERT INTO customers(customer_id,name,email,street,city,region,postal_code,country,updated_at,event_id)
            VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(customer_id) DO UPDATE SET
                name=excluded.name,email=excluded.email,street=excluded.street,city=excluded.city,
                region=excluded.region,postal_code=excluded.postal_code,country=excluded.country,
                updated_at=excluded.updated_at,event_id=excluded.event_id
        """, (p["customer_id"], p["name"], p["contact"]["email"],
              a["street"], a["city"], a["region"], a["postal_code"], a["country"], c.updated_at, c.event_id))

    def _order(self, connection, p: dict, c: Cursor):
        total = sum(i["quantity"] * i["unit_price_cents"] for i in p["items"])
        self.execute(connection, """
            INSERT INTO orders(order_id,customer_id,status,total_cents,updated_at,event_id)
            VALUES (?,?,?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET
                customer_id=excluded.customer_id,status=excluded.status,total_cents=excluded.total_cents,
                updated_at=excluded.updated_at,event_id=excluded.event_id
        """, (p["order_id"], p["customer_id"], p["status"], total, c.updated_at, c.event_id))
        # Whole-document update: removed items disappear in the normalized target.
        self.execute(connection, "DELETE FROM order_items WHERE order_id=?", (p["order_id"],))
        for i in p["items"]:
            self.execute(connection, """INSERT INTO order_items
                (order_id,line_id,sku,quantity,unit_price_cents) VALUES (?,?,?,?,?)""",
                (p["order_id"], i["line_id"], i["sku"], i["quantity"], i["unit_price_cents"]))

    def rows(self, table: str, limit: int = 100) -> list[dict]:
        key = {"customers": "customer_id", "orders": "order_id",
               "order_items": "order_id,line_id"}
        if table not in key:
            raise ValueError("Unknown warehouse table")
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        with self.transaction() as connection:
            return [dict(r) for r in self.execute(connection,
                f"SELECT * FROM {table} ORDER BY {key[table]} LIMIT ?", (limit,)).fetchall()]

    def summary(self) -> dict:
        with self.transaction() as connection:
            counts = {}
            for table in ("customers", "orders", "order_items"):
                counts[table] = self.execute(connection, f"SELECT COUNT(*) AS n FROM {table}").fetchone()["n"]
            counts["total_order_cents"] = self.execute(connection, "SELECT COALESCE(SUM(total_cents),0) AS n FROM orders").fetchone()["n"]
            return {"counts": {k: int(v) for k, v in counts.items()},
                    "checkpoint": self._checkpoint(connection).as_dict()}

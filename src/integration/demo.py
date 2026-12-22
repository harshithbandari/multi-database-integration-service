"""Deterministic synthetic records; a real HTTP demo without external databases."""
from __future__ import annotations

import threading
from tempfile import TemporaryDirectory
from pathlib import Path

from .api import IntegrationServer
from .source import SQLiteDocumentStore
from .sync import ChangeClient, sync_once
from .warehouse import Warehouse


def customer(n: int, name: str | None = None) -> dict:
    return {"customer_id": f"C{n:03}", "name": name or f"Demo Customer {n}",
            "contact": {"email": f"customer{n}@example.invalid"},
            "address": {"street": f"{n} Demo Avenue", "city": "Chicago",
                        "region": "IL", "postal_code": "60601", "country": "US"}}


def order(n: int, customer_n: int, status: str = "paid", items: int = 2) -> dict:
    return {"order_id": f"O{n:03}", "customer_id": f"C{customer_n:03}", "status": status,
            "items": [{"line_id": str(i), "sku": f"SKU-{i}", "quantity": n + i,
                       "unit_price_cents": 1000 + 200 * i} for i in range(1, items + 1)]}


def seed(client: ChangeClient) -> int:
    for n in range(1, 6):
        client.post_document("customer", customer(n))
    for n in range(1, 11):
        client.post_document("order", order(n, (n - 1) % 5 + 1))
    return 15


def run_demo() -> dict:
    with TemporaryDirectory(prefix="integration-demo-") as temporary:
        source = SQLiteDocumentStore(Path(temporary) / "source.sqlite")
        warehouse = Warehouse(Path(temporary) / "warehouse.sqlite")
        server = IntegrationServer(("127.0.0.1", 0), source, warehouse)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        client = ChangeClient(f"http://127.0.0.1:{server.server_port}")
        try:
            seeded = seed(client)
            first = sync_once(client, warehouse, limit=4)
            first_summary = warehouse.summary()
            client.post_document("customer", customer(1, "Demo Customer 1 Updated"))
            # Complete replacement: O001 now contains one item instead of two.
            client.post_document("order", order(1, 1, status="shipped", items=1))
            # Simulate worker restart with freshly opened target.
            warehouse = Warehouse(Path(temporary) / "warehouse.sqlite")
            second = sync_once(client, warehouse, limit=4)
            summary = warehouse.summary()
            third = sync_once(client, warehouse, limit=4)
            customers = warehouse.rows("customers")
            orders = warehouse.rows("orders")
            items = warehouse.rows("order_items")
            # Assertion results, not estimates; failure blocks this evidence artifact.
            checks = {
                "all_seed_events_applied": first["applied_events"] == seeded,
                "only_two_updates_applied_after_restart": second["applied_events"] == 2,
                "empty_replay": third["applied_events"] == 0,
                "customer_update_visible": customers[0]["name"] == "Demo Customer 1 Updated",
                "order_update_visible": orders[0]["status"] == "shipped",
                "removed_line_deleted": sum(i["order_id"] == "O001" for i in items) == 1,
                "five_customers_ten_orders_nineteen_items": (
                    summary["counts"]["customers"], summary["counts"]["orders"],
                    summary["counts"]["order_items"]) == (5, 10, 19),
                "checkpoint_matches_source": summary["checkpoint"] == source.latest_cursor().as_dict(),
                "order_totals_reconciled": all(o["total_cents"] == sum(
                    i["unit_price_cents"] * i["quantity"] for i in items if i["order_id"] == o["order_id"])
                    for o in orders),
            }
            assert all(checks.values()), checks
            return {"execution_mode": "local SQLite JSON source + HTTP REST + SQLite normalized destination",
                    "seeded_events": seeded, "initial_sync": first, "initial_summary": first_summary,
                    "incremental_sync": second, "no_change_sync": third, "final_summary": summary,
                    "checks": checks}
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

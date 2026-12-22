from __future__ import annotations

import io
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from integration.api import IntegrationServer
from integration.demo import customer, order, run_demo
from integration.model import Cursor
from integration.source import SQLiteDocumentStore
from integration.sync import ChangeClient, sync_once
from integration.warehouse import Warehouse


class LocalIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.directory = Path(self.temp.name)
        self.source = SQLiteDocumentStore(self.directory / "source.sqlite")
        self.warehouse = Warehouse(self.directory / "warehouse.sqlite")

    def tearDown(self):
        self.temp.cleanup()

    def test_end_to_end_http_demo(self):
        result = run_demo()
        self.assertTrue(all(result["checks"].values()))
        self.assertEqual(result["final_summary"]["counts"]["total_order_cents"], 178800)

    def test_idempotent_replay(self):
        self.source.append("customer", customer(1))
        self.source.append("order", order(1, 1))
        page = self.source.changes(Cursor(), 100)
        self.assertEqual(self.warehouse.apply(page), 2)
        self.assertEqual(self.warehouse.apply(page), 0)
        self.assertEqual(self.warehouse.summary()["counts"]["orders"], 1)
        self.assertEqual(self.warehouse.summary()["counts"]["order_items"], 2)

    def test_atomic_batch_rollback_with_foreign_key_failure(self):
        one = self.source.append("customer", customer(1))
        two = self.source.append("order", order(1, 1))
        two["document"]["customer_id"] = "DOES-NOT-EXIST"
        with self.assertRaises(sqlite3.IntegrityError):
            self.warehouse.apply([one, two])
        self.assertEqual(self.warehouse.checkpoint(), Cursor())
        self.assertEqual(self.warehouse.rows("customers"), [])
        # Fetch the original events again; clean retry succeeds.
        self.assertEqual(self.warehouse.apply(self.source.changes(Cursor(), 100)), 2)

    def test_sequence_gap_rejected(self):
        self.source.append("customer", customer(1))
        second = self.source.append("customer", customer(2))
        with self.assertRaisesRegex(ValueError, "sequence gap"):
            self.warehouse.apply([second])
        self.assertEqual(self.warehouse.checkpoint(), Cursor())

    def test_out_of_order_page_rolls_back(self):
        first = self.source.append("customer", customer(1))
        second = self.source.append("customer", customer(2))
        with self.assertRaises(ValueError):
            self.warehouse.apply([first, second, first])
        self.assertEqual(self.warehouse.checkpoint(), Cursor())

    def test_equal_timestamp_composite_cursor(self):
        one = self.source.append("customer", customer(1))
        two = self.source.append("customer", customer(2))
        # Explicitly construct timestamp collision; second event remains distinct.
        with sqlite3.connect(self.source.path) as connection:
            connection.execute("UPDATE events SET updated_at=? WHERE event_id=2", (one["updated_at"],))
        one_page = self.source.changes(Cursor(), 1)
        self.warehouse.apply(one_page)
        next_page = self.source.changes(self.warehouse.checkpoint(), 1)
        self.assertEqual(next_page[0]["event_id"], two["event_id"])
        self.assertEqual(next_page[0]["updated_at"], one["updated_at"])
        self.warehouse.apply(next_page)
        self.assertEqual(self.warehouse.checkpoint().event_id, 2)

    def test_reject_invalid_documents(self):
        with self.assertRaisesRegex(ValueError, "unknown customer"):
            self.source.append("order", order(1, 1))
        self.source.append("customer", customer(1))
        invalid = order(1, 1)
        invalid["items"][1]["line_id"] = invalid["items"][0]["line_id"]
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.source.append("order", invalid)
        invalid = order(1, 1)
        invalid["items"][0]["quantity"] = True
        with self.assertRaisesRegex(ValueError, "integer"):
            self.source.append("order", invalid)
        self.assertEqual(self.source.latest_cursor().event_id, 1)

    def test_concurrent_source_writes_are_monotonic(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(lambda n: self.source.append("customer", customer(n)), range(1, 31)))
        events = self.source.changes(Cursor(), 100)
        self.assertEqual([e["event_id"] for e in events], list(range(1, 31)))
        self.assertEqual(len({e["updated_at"] for e in events}), 30)
        self.assertEqual(self.warehouse.apply(events), 30)

    def test_retry_on_transient_http_error(self):
        delays = []
        failure = HTTPError("http://fake/changes", 503, "busy", {}, io.BytesIO())
        success = io.BytesIO(b'{"events":[]}')
        client = ChangeClient("http://fake", attempts=3, sleeper=delays.append)
        with patch("integration.sync.urlopen", side_effect=[failure, failure, success]) as mocked:
            self.assertEqual(client.fetch(Cursor(), 10), [])
        self.assertEqual(mocked.call_count, 3)
        self.assertEqual(delays, [0.25, 0.5])

    def test_nontransient_error_not_retried(self):
        bad_request = HTTPError("http://fake/changes", 400, "bad cursor", {}, io.BytesIO())
        client = ChangeClient("http://fake", attempts=3, sleeper=lambda _: None)
        with patch("integration.sync.urlopen", side_effect=bad_request) as mocked:
            with self.assertRaises(HTTPError):
                client.fetch(Cursor(), 10)
        self.assertEqual(mocked.call_count, 1)

    def test_failed_sync_writes_redacted_alert(self):
        class BrokenClient:
            def fetch(self, *_):
                raise RuntimeError("private-token-must-not-appear-in-alert")
        alerts = self.directory / "alerts.jsonl"
        with self.assertRaises(RuntimeError):
            sync_once(BrokenClient(), self.warehouse, alerts_path=alerts)
        incident = json.loads(alerts.read_text())
        self.assertEqual(incident["error_type"], "RuntimeError")
        self.assertEqual(incident["checkpoint"], Cursor().as_dict())
        self.assertNotIn("private-token", alerts.read_text())

    def test_auth_and_read_endpoints(self):
        server = IntegrationServer(("127.0.0.1", 0), self.source, self.warehouse, token="local-test")
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with self.assertRaises(HTTPError) as exc:
                ChangeClient(base).fetch(Cursor(), 100)
            self.assertEqual(exc.exception.code, 401)
            with urlopen(base + "/health") as response:
                self.assertEqual(json.load(response)["status"], "ok")
            client = ChangeClient(base, token="local-test")
            client.post_document("customer", customer(1))
            client.post_document("order", order(1, 1))
            sync_once(client, self.warehouse)
            req = Request(base + "/v1/warehouse/orders", headers={"Authorization": "Bearer local-test"})
            with urlopen(req) as response:
                self.assertEqual(json.load(response)["rows"][0]["customer_id"], "C001")
            # A checkpoint beyond the current source must fail rather than return no changes.
            with self.assertRaises(HTTPError) as exc:
                client.fetch(Cursor(self.source.latest_cursor().updated_at, 99), 100)
            self.assertEqual(exc.exception.code, 409)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()

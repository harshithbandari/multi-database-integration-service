"""Pull timestamp-ordered REST changes and commit them into the warehouse."""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .model import Cursor, event_cursor

LOG = logging.getLogger("integration.sync")


class ChangeClient:
    def __init__(self, base_url: str, token=None, attempts: int = 4,
                 timeout: float = 10, base_delay: float = 0.25, sleeper=time.sleep):
        if attempts < 1:
            raise ValueError("attempts must be positive")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.attempts, self.timeout, self.base_delay, self.sleeper = attempts, timeout, base_delay, sleeper

    def _headers(self) -> dict:
        return {"Authorization": "Bearer " + self.token} if self.token else {}

    def fetch(self, after: Cursor, limit: int) -> list[dict]:
        query = urlencode({"after_timestamp": after.updated_at, "after_id": after.event_id, "limit": limit})
        request = Request(self.base_url + "/v1/changes?" + query, headers=self._headers())
        for attempt in range(1, self.attempts + 1):
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    events = json.load(response)["events"]
                if not isinstance(events, list) or len(events) > limit:
                    raise ValueError("Invalid change-page response")
                if any(event_cursor(item) <= after for item in events):
                    raise ValueError("Change page contains events at or before requested cursor")
                return events
            except HTTPError as exc:
                if exc.code not in {408, 429, 500, 502, 503, 504} or attempt == self.attempts:
                    raise
                status = f"HTTP {exc.code}"
            except (URLError, TimeoutError, ConnectionError) as exc:
                if attempt == self.attempts:
                    raise
                status = type(exc).__name__
            delay = self.base_delay * (2 ** (attempt - 1))
            LOG.warning("fetch_retry attempt=%d delay_seconds=%.3f reason=%s", attempt, delay, status)
            self.sleeper(delay)
        raise RuntimeError("Unreachable retry state")

    def post_document(self, kind: str, payload: dict) -> dict:
        if kind not in {"customer", "order"}:
            raise ValueError("Unsupported document type")
        # POST is deliberately not retried; a timeout can leave acceptance ambiguous.
        request = Request(self.base_url + "/v1/" + ("customers" if kind == "customer" else "orders"),
                          data=json.dumps(payload).encode("utf-8"),
                          headers={"Content-Type": "application/json", **self._headers()}, method="POST")
        with urlopen(request, timeout=self.timeout) as response:
            return json.load(response)


def sync_once(client, warehouse, limit: int = 100, max_pages: int = 10000, alerts_path=None) -> dict:
    """Fetch complete pages until empty. All committed pages are independently replay-safe."""
    if not 1 <= limit <= 1000 or max_pages < 1:
        raise ValueError("Invalid page settings")
    processed = 0
    pages = 0
    try:
        for _ in range(max_pages):
            before = warehouse.checkpoint()
            events = client.fetch(before, limit)
            if not events:
                result = {"applied_events": processed, "pages": pages,
                          "checkpoint": warehouse.checkpoint().as_dict()}
                LOG.info("sync_complete applied=%d pages=%d", processed, pages)
                return result
            processed += warehouse.apply(events)
            pages += 1
        raise RuntimeError("Page limit reached; next run can resume from committed checkpoint")
    except Exception as exc:
        # Report without embedding payloads, credentials or a server response body.
        incident = {"severity": "error", "type": "sync_failure", "error_type": type(exc).__name__,
                    "applied_events": processed}
        try:
            incident["checkpoint"] = warehouse.checkpoint().as_dict()
        except Exception:
            incident["checkpoint"] = None
        LOG.error("sync_alert %s", json.dumps(incident, sort_keys=True))
        if alerts_path:
            path = Path(alerts_path)
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("a", encoding="utf-8") as handle:
                    handle.write(json.dumps(incident, sort_keys=True) + "\n")
            except OSError:
                LOG.error("alert_file_unavailable")
        raise

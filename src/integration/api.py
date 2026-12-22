"""Minimal localhost-first REST API shared by local and container deployments."""
from __future__ import annotations

import hmac
import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .model import Cursor, EPOCH

LOG = logging.getLogger("integration.api")


class IntegrationServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, source, warehouse=None, token=None):
        self.source, self.warehouse, self.token = source, warehouse, token
        super().__init__(address, Handler)


class Handler(BaseHTTPRequestHandler):
    server_version = "IntegrationAPI/1.0"

    def log_message(self, format, *args):
        # Avoid logging document bodies, credentials or customer attributes.
        LOG.info("http_request", extra={"method": self.command})

    def reply(self, status, data):
        content = json.dumps(data, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def authenticate(self):
        token = self.server.token
        supplied = self.headers.get("Authorization", "")
        if token and not hmac.compare_digest(supplied.encode("utf-8"), ("Bearer " + token).encode("utf-8")):
            self.reply(401, {"error": "Unauthorized"})
            return False
        return True

    @staticmethod
    def get_limit(query):
        limit = int(query.get("limit", ["100"])[0])
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        return limit

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path != "/health" and not self.authenticate():
            return
        try:
            query = parse_qs(parsed.query)
            if parsed.path == "/health":
                self.server.source.latest_cursor()
                if self.server.warehouse:
                    self.server.warehouse.checkpoint()
                self.reply(200, {"status": "ok"})
            elif parsed.path == "/v1/changes":
                cursor = Cursor(query.get("after_timestamp", [EPOCH])[0],
                                int(query.get("after_id", ["0"])[0]))
                high_water = self.server.source.latest_cursor()
                # The source was reset or the client is pointed at a different stream.
                if cursor.event_id > high_water.event_id or (
                    cursor.event_id == high_water.event_id and cursor != high_water
                ):
                    self.reply(409, {"error": "Cursor is incompatible with source"})
                    return
                events = self.server.source.changes(cursor, self.get_limit(query))
                self.reply(200, {"events": events})
            elif parsed.path == "/v1/warehouse/summary" and self.server.warehouse:
                self.reply(200, self.server.warehouse.summary())
            elif parsed.path.startswith("/v1/warehouse/") and self.server.warehouse:
                table = parsed.path.rsplit("/", 1)[-1]
                self.reply(200, {"rows": self.server.warehouse.rows(table, self.get_limit(query))})
            else:
                self.reply(404, {"error": "Not found"})
        except (ValueError, KeyError) as exc:
            self.reply(400, {"error": str(exc)})
        except Exception as exc:
            LOG.error("api_backend_failure type=%s", type(exc).__name__)
            self.reply(503, {"error": "Backend unavailable"})

    def do_POST(self):
        if not self.authenticate():
            return
        kinds = {"/v1/customers": "customer", "/v1/orders": "order"}
        if self.path not in kinds:
            self.reply(404, {"error": "Not found"})
            return
        try:
            if self.headers.get("Content-Type", "").split(";")[0] != "application/json":
                self.reply(415, {"error": "Content-Type must be application/json"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1_000_000:
                self.reply(413, {"error": "Payload size must be 1-1000000 bytes"})
                return
            payload = json.loads(self.rfile.read(length))
            item = self.server.source.append(kinds[self.path], payload)
            self.reply(201, item)
        except (ValueError, KeyError) as exc:
            self.reply(400, {"error": str(exc)})
        except Exception as exc:
            LOG.error("api_backend_failure type=%s", type(exc).__name__)
            self.reply(503, {"error": "Backend unavailable"})

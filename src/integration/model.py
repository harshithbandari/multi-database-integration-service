from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
EPOCH = "1970-01-01T00:00:00.000000Z"


@dataclass(frozen=True, order=True)
class Cursor:
    updated_at: str = EPOCH
    event_id: int = 0

    def __post_init__(self) -> None:
        # Fixed-width, canonical UTC makes lexicographic order chronological.
        parsed = datetime.strptime(self.updated_at, TIMESTAMP_FORMAT)
        if parsed.strftime(TIMESTAMP_FORMAT) != self.updated_at:
            raise ValueError("Timestamp must be canonical UTC with six fractional digits")
        if type(self.event_id) is not int or self.event_id < 0:
            raise ValueError("event_id must be a nonnegative integer")

    def as_dict(self) -> dict:
        return {"updated_at": self.updated_at, "event_id": self.event_id}


def next_cursor(previous: Cursor) -> Cursor:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    prev = datetime.strptime(previous.updated_at, TIMESTAMP_FORMAT)
    # Avoid reordering across clock adjustments. The event ID breaks ties.
    ts = max(now, prev + timedelta(microseconds=1))
    return Cursor(ts.strftime(TIMESTAMP_FORMAT), previous.event_id + 1)


def obj(value: Any, label: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be a JSON object")
    return value


def safe_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise ValueError(f"{label} must be a non-empty string of at most 256 characters")
    return value.strip()


def nonnegative_int(value: Any, label: str, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value <= 1_000_000_000:
        raise ValueError(f"{label} must be an integer between {minimum} and 1000000000")
    return value


def normalize(kind: str, payload: Any) -> dict:
    p = obj(payload, kind)
    if kind == "customer":
        contact = obj(p.get("contact"), "contact")
        addr = obj(p.get("address"), "address")
        return {
            "customer_id": safe_string(p.get("customer_id"), "customer_id"),
            "name": safe_string(p.get("name"), "name"),
            "contact": {"email": safe_string(contact.get("email"), "contact.email")},
            "address": {key: safe_string(addr.get(key), f"address.{key}")
                        for key in ("street", "city", "region", "postal_code", "country")},
        }
    if kind == "order":
        lines = p.get("items")
        if not isinstance(lines, list) or not 1 <= len(lines) <= 1000:
            raise ValueError("items must contain between 1 and 1000 entries")
        items = []
        seen = set()
        total = 0
        for line in lines:
            item = obj(line, "item")
            line_id = safe_string(item.get("line_id"), "line_id")
            if line_id in seen:
                raise ValueError("Duplicate line_id within order")
            seen.add(line_id)
            quantity = nonnegative_int(item.get("quantity"), "quantity", 1)
            unit_price_cents = nonnegative_int(item.get("unit_price_cents"), "unit_price_cents")
            total += quantity * unit_price_cents
            if total > 9_000_000_000_000_000:
                raise ValueError("order total exceeds supported range")
            items.append({"line_id": line_id, "sku": safe_string(item.get("sku"), "sku"),
                          "quantity": quantity, "unit_price_cents": unit_price_cents})
        status = safe_string(p.get("status"), "status").lower()
        if status not in {"pending", "paid", "shipped", "cancelled"}:
            raise ValueError("Unsupported order status")
        return {"order_id": safe_string(p.get("order_id"), "order_id"),
                "customer_id": safe_string(p.get("customer_id"), "customer_id"),
                "status": status, "items": items}
    raise ValueError(f"Unknown document type: {kind!r}")


def entity_id(kind: str, payload: dict) -> str:
    return payload[f"{kind}_id"]


def event(kind: str, payload: dict, cursor: Cursor) -> dict:
    return {**cursor.as_dict(), "kind": kind, "entity_id": entity_id(kind, payload),
            "document": payload}


def event_cursor(item: dict) -> Cursor:
    return Cursor(item["updated_at"], item["event_id"])

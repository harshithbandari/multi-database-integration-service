# Data contract and mapping

Every source event is immutable. POST accepts a complete new version of one logical entity; an event contains the canonical document, logical key, document kind, server-generated UTC timestamp and monotonically increasing integer event ID.

Example customer payload:

```json
{
  "customer_id": "C001",
  "name": "Demo Customer 1",
  "contact": {"email": "customer1@example.invalid"},
  "address": {
    "street": "1 Demo Avenue",
    "city": "Chicago",
    "region": "IL",
    "postal_code": "60601",
    "country": "US"
  }
}
```

Example order:

```json
{
  "order_id": "O001",
  "customer_id": "C001",
  "status": "paid",
  "items": [
    {"line_id": "1", "sku": "SKU-1", "quantity": 2, "unit_price_cents": 1200},
    {"line_id": "2", "sku": "SKU-2", "quantity": 3, "unit_price_cents": 1400}
  ]
}
```

The source stamps this envelope (illustrative timestamp):

```json
{
  "updated_at": "2026-01-01T12:00:00.000001Z",
  "event_id": 1,
  "kind": "customer",
  "entity_id": "C001",
  "document": {
    "customer_id": "C001",
    "name": "Demo Customer 1",
    "contact": {"email": "customer1@example.invalid"},
    "address": {"street": "1 Demo Avenue", "city": "Chicago", "region": "IL", "postal_code": "60601", "country": "US"}
  }
}
```

## Relational mapping

```mermaid
erDiagram
  CUSTOMERS ||--o{ ORDERS : places
  ORDERS ||--|{ ORDER_ITEMS : contains
  CUSTOMERS {
    text customer_id PK
    text name
    text email
    text street
    text city
    text region
    text postal_code
    text country
    text updated_at
    bigint event_id
  }
  ORDERS {
    text order_id PK
    text customer_id FK
    text status
    bigint total_cents
    text updated_at
    bigint event_id
  }
  ORDER_ITEMS {
    text order_id PK,FK
    text line_id PK
    text sku
    int quantity
    int unit_price_cents
  }
  CHECKPOINT {
    text stream PK
    text updated_at
    bigint event_id
  }
```

| Document JSON path | Destination | Rule |
|---|---|---|
| `customer_id` | customers.customer_id | Nonempty stable string |
| `name`, `contact.email` | customers.name, email | Flatten nested contact |
| `address.*` | customers.street, city, region, postal_code, country | Flatten address |
| `order_id` | orders.order_id | Nonempty stable string |
| `customer_id` | orders.customer_id | References existing customer |
| `status` | orders.status | pending, paid, shipped, or cancelled |
| `items[]` | order_items | One row per unique (order_id, line_id) |
| `items[].quantity * unit_price_cents` | orders.total_cents | Sum actual line values; integer cents |
| event metadata | customers/orders.updated_at and event_id | Provenance of latest version |

Updated timestamp is fixed-width UTC with 6 fractional digits (TEXT in demo and PostgreSQL; canonical encoding preserves lexical order). An event ID is a positive integer, increasing continuously from 1 for one source stream. If a payload has an unsupported field, the normalizer drops it; unknown kinds, noncanonical cursors or invalid required fields are rejected.

## Event ordering and reconciliation

An order may only be posted when a customer event exists. Batch SQL foreign keys enforce the same invariant at the destination. Every page is committed with the checkpoint, and gaps trigger rollback. A fully replaced order version deletes obsolete normalized lines in the same transaction. All synthetic monetary values are expressed in integer US cents; no rounding or floating-point conversion is needed.

Relational totals can be independently checked with:

```sql
SELECT o.order_id, o.total_cents, SUM(i.quantity * CAST(i.unit_price_cents AS BIGINT)) AS expected_cents
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
GROUP BY o.order_id, o.total_cents
HAVING o.total_cents <> SUM(i.quantity * CAST(i.unit_price_cents AS BIGINT));
```

A healthy destination returns no rows for that check.

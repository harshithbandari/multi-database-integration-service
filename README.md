# Multi-Database Integration Service

A reproducible data-engineering portfolio project that replicates nested customer and order documents from a MongoDB-style source through a REST change feed into normalized relational tables. The worker supports timestamp-based incremental ingestion, durable checkpoints, transaction rollback, retries, and incident alerts.

**Implementation status:** the local, zero-dependency SQLite-to-HTTP-to-SQLite demonstration and its tests were actually run. MongoDB and PostgreSQL adapters, Docker Compose, and a real-engine CI test are supplied, but Docker and the database binaries were unavailable in the development environment. Their execution is **not yet verified here**. All example data is synthetic.

## How it works

```mermaid
flowchart LR
  A[Customer / order JSON] --> B[REST intake API]
  B --> C[(MongoDB append-only events)]
  C --> D[REST change feed]
  D --> E[Python sync worker]
  E --> F[(PostgreSQL normalized tables)]
  E --> G[(Transactional watermark)]
  E -. retry exhaustion .-> H[Structured alert log]
  F --> I[Read-only warehouse API]
```

Local mode uses SQLite JSON-event storage and a separate normalized SQLite warehouse. The same mapping, REST client/server, pagination and checkpoint logic are executed. Production adapters replace the storage implementations, not the core sync loop.

## Quickstart — no external services

Python 3.11 or newer is sufficient.

```bash
# From the repository root
PYTHONPATH=src python -m integration demo
```

On PowerShell: set `$env:PYTHONPATH = "src"`, then run `python -m integration demo`.

The isolated demo starts a real localhost HTTP server, submits 5 customers and 10 orders (2 lines per order), synchronizes across 4 pages, submits two document updates, restarts the destination connection, synchronizes only those updates, and verifies the next replay applies zero events. It asserts counts, relationships, line deletion, totals, checkpoint consistency and state updates. Temporary database files are automatically removed.

### Actual local execution

| Measurement | Observed result |
|---|---:|
| Seed events applied | 15 |
| Initial fetch pages (batch size 4) | 4 |
| Incremental events applied after restart | 2 |
| Events applied on no-change replay | 0 |
| Final customer / order / order-item rows | 5 / 10 / 19 |
| Final reconciled order value | $1,788.00 |
| Automated checks inside demo | 9 passed |
| pytest results | 12 passed; 1 real-engine test skipped |

See [actual run output](examples/local_run.json) and [actual test report](examples/test_run.txt). These are not real customer data or cloud database performance results.

### Tests

```bash
python -m pip install -e '.[test]'
python -m pytest -q
# Alternatively, no dependencies:
PYTHONPATH=src python -m unittest discover -s tests -v
```

The tests cover end-to-end HTTP, ordered change pages, equal timestamps, concurrent source writes, restart/replay, malformed documents, referential integrity, transaction rollback, missing sequence detection, transient retries, permanent HTTP error handling, bearer authentication and redacted incident alerts.

## Run each service locally

Use separate terminals:

```bash
# Terminal 1: API (creates .run/source.sqlite and .run/warehouse.sqlite)
PYTHONPATH=src python -m integration serve

# Terminal 2: example data and synchronization
PYTHONPATH=src python -m integration seed
PYTHONPATH=src python -m integration sync --batch-size 4
PYTHONPATH=src python -m integration summary

curl http://127.0.0.1:8080/v1/warehouse/orders
```

Repeat `sync` without changes and it applies zero events. `seed` is intended for a fresh demo; re-seeding updates the same IDs and adds history, not duplicate relational keys.

## Optional real MongoDB + PostgreSQL stack

The Compose environment runs MongoDB 7, PostgreSQL 16, a Python REST API, and a worker that checks for changes every five seconds. The API is exposed only on localhost by default. Database ports are not exposed to the host.

```bash
cp .env.example .env
docker compose up --build -d --wait

# Re-use the running API container with its configured credentials:
docker compose exec -e SOURCE_API_URL=http://127.0.0.1:8080 api python -m integration seed
docker compose logs -f worker
```

After the worker completes:

```bash
docker compose exec api python -m integration summary
curl -H "Authorization: Bearer local-dev-token" http://127.0.0.1:8080/v1/warehouse/summary
docker compose down
```

The named volumes retain source events, destination rows, the checkpoint and worker alerts. To inspect the warehouse tables, use `docker compose exec postgres psql -U integration -d integration`, then query `customers`, `orders`, `order_items`, and `checkpoint`.

**Important:** the Compose credentials are deliberately insecure local-demo defaults; do not deploy them remotely. Follow [the operations and migration notes](docs/OPERATIONS.md) before deploying beyond localhost.

### Test actual databases

Set `TEST_POSTGRES_DSN` and `TEST_MONGODB_URI` to explicitly authorized, isolated test engines, then:

```bash
python -m pip install -e '.[test,databases]'
python -m pytest -q
```

The opt-in test creates uniquely named test namespaces, runs real MongoDB → HTTP → PostgreSQL replication, checks an incremental order update, and removes **only** its own test namespaces. The GitHub Actions workflow configures isolated service containers to run it automatically; a workflow file alone is not evidence that CI has passed.

## API endpoints

The optional `SYNC_API_TOKEN` applies bearer authentication to all data endpoints; the health check reports a status only.

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/v1/customers` | Append a full customer document version |
| POST | `/v1/orders` | Append a full order document version |
| GET | `/v1/changes?after_timestamp=…&after_id=…&limit=100` | Ordered events strictly after a composite cursor |
| GET | `/v1/warehouse/summary` | Checkpoint, counts and order totals |
| GET | `/v1/warehouse/customers` | Normalized customer rows |
| GET | `/v1/warehouse/orders` | Normalized orders |
| GET | `/v1/warehouse/order_items` | Normalized line items |
| GET | `/health` | Backend availability |

Use the initial cursor `1970-01-01T00:00:00.000000Z` and event ID 0 for a new target. A page contains an `events` list, ordered by `updated_at,event_id`, maximum page size 1,000. See [data contract and mapping](docs/DATA_CONTRACT.md) for payloads, examples, and entity relationship diagram.

## Reliability choices

- **Source of truth:** one authoritative MongoDB event collection, one REST writer instance. All supported writes go via REST and append immutable versions; destination tables are derived, not independently editable.
- **Timestamp change capture:** monotonically generated UTC timestamps and increasing event IDs provide deterministic cursor ordering. Timestamp collisions use the ID as a tiebreaker.
- **Incremental sync:** only events strictly after the checkpoint are requested; strict sequence-gap checks block silent loss.
- **Replay-safe loading:** relational primary keys and upserts prevent duplicate customers/orders; order items are replaced transactionally to match the complete latest document.
- **Atomicity:** target writes and checkpoint update commit in the same relational transaction; a partially failed page rolls back.
- **Failure handling:** HTTP timeouts and selected transient statuses trigger bounded 0.25/0.5/1s exponential retry delays; permanent errors fail without retry. The worker logs/records a redacted incident then can resume on the next poll from the last committed checkpoint.
- **Data quality:** validate types, IDs, currency amounts in cents, order status, duplicate item keys and foreign-key references.

## Limitations and next steps

This is a one-way integration, not bidirectional conflict resolution, native transaction-log CDC, or a streaming platform. The event feed captures API-owned writes; existing direct MongoDB document writes are **not** automatically captured. No hard-delete propagation or per-client POST idempotency key is implemented. The real MongoDB adapter supports only one writer process; scale-out needs a database-enforced ordering/transaction strategy. For larger deployments add partitioning and retention, backup/restore of source plus checkpoint together, schema evolution, proper authentication and TLS, external monitoring, dead-letter handling and explicit reconciliation jobs. See [operations](docs/OPERATIONS.md).

## Repository layout

```
src/integration/   REST API, model validation, source and warehouse adapters,
                   retrying worker, demo and CLI
tests/             local and opt-in real database tests
examples/          measured local run and test output
docs/              contract, architecture and operations
compose.yaml       optional database and service containers
.github/workflows/ local + real-engine CI jobs
```

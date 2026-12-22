# Operations and incident runbook

## Deployment assumptions

- Use the default local-only deployment to reproduce the project. The Docker stack is an **optional unverified runtime** until the real-engine test or Docker workflow has been executed successfully.
- MongoDB owns all intake. Only a single REST writer process is supported; it serializes new document event IDs with a lock. No one should insert or edit source event history directly.
- The worker performs one-way polling. SQL tables are derived state.
- Configure separate source and destination credentials with least privilege in production. Keep credentials outside the repository and never expose the included local demo defaults to the internet.
- External deployment requires TLS, proper service authentication, rate limits, database access controls, secret injection, and monitoring. The standard-library REST server is a portfolio demo, not a hardened public server.

## Configuration

| Variable | Default local mode | Purpose |
|---|---|---|
| SOURCE_DB | .run/source.sqlite | JSON event store for local mode |
| WAREHOUSE_DB | .run/warehouse.sqlite | Relational target for local mode |
| MONGODB_URI | unset | Switch source to MongoDB |
| MONGODB_DATABASE | integration_source | MongoDB event namespace |
| POSTGRES_DSN | unset | Switch target to PostgreSQL |
| SOURCE_API_URL | http://127.0.0.1:8080 | Worker REST API |
| SYNC_API_TOKEN | unset | Optional bearer token |
| ALERTS_PATH | .run/alerts.jsonl | Durable structured failure log |

## Failure handling

1. Read the worker log and structured alert file. The alert includes the exception class, applied event count for the run, and last committed checkpoint; it deliberately omits document content and secrets.
2. Check API `/health` and the selected database connectivity. For HTTP 401, correct credentials. For HTTP 409, verify the target cursor belongs to the source stream; do not edit it to suppress an error.
3. If the source event page has a gap or an invalid foreign key, inspect the source event sequence in a controlled database console. Identify the version that violated the mapping. Do not manually advance the checkpoint.
4. After the underlying fault is fixed, run `python -m integration sync` with the same target. Failed target pages roll back; already committed pages remain and should not be reloaded.
5. Compare counts, order totals, customer references, and the checkpoint against the authoritative source cursor. Local example reconciliation is in the test suite.
6. If the source was restored from a different backup, stop the worker and perform an explicit full target rebuild into a new database/schema, verify results, and redirect consumers only after review.

## Recovery limitations

POST returns after appending a source event. If the client loses the HTTP response, acceptance may be ambiguous: check source history before retrying. Repeating a logical customer/order version creates another event but upserts the same destination keys. True request-level idempotency would require an idempotency-key index.

Source history and the destination checkpoint must be backed up consistently; never prune history below the lagging consumer cursor. A production system needs a durable stream identity, backup drill, retention policy, schema versioning and instrumentation to measure ingestion lag. The local incident file is not a paging/email integration; forward redacted alert records into the organization's recognized alerting system if needed.

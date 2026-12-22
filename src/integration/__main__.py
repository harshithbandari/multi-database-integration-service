from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
import time

from .api import IntegrationServer
from .demo import run_demo, seed
from .source import MongoDocumentStore, SQLiteDocumentStore
from .sync import ChangeClient, sync_once
from .warehouse import Warehouse


def source_from_env():
    uri = os.getenv("MONGODB_URI")
    if uri:
        return MongoDocumentStore(uri, os.getenv("MONGODB_DATABASE", "integration_source"))
    path = Path(os.getenv("SOURCE_DB", ".run/source.sqlite"))
    path.parent.mkdir(parents=True, exist_ok=True)
    return SQLiteDocumentStore(path)


def warehouse_from_env():
    dsn = os.getenv("POSTGRES_DSN")
    if dsn:
        return Warehouse(postgres_dsn=dsn)
    path = Path(os.getenv("WAREHOUSE_DB", ".run/warehouse.sqlite"))
    path.parent.mkdir(parents=True, exist_ok=True)
    return Warehouse(path)


def main():
    parser = argparse.ArgumentParser(description="MongoDB document feed to PostgreSQL integration service")
    commands = parser.add_subparsers(dest="command", required=True)
    server = commands.add_parser("serve", help="Serve change feed, intake and warehouse read endpoints")
    server.add_argument("--host", default="127.0.0.1")
    server.add_argument("--port", type=int, default=8080)
    commands.add_parser("demo", help="Run isolated, verified local HTTP demo")
    commands.add_parser("seed", help="Send synthetic data to running source API")
    worker = commands.add_parser("sync", help="Run worker once or continuously")
    worker.add_argument("--batch-size", type=int, default=100)
    worker.add_argument("--watch", type=float, default=0, metavar="SECONDS")
    commands.add_parser("summary", help="Read warehouse counts and watermark")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # Request logs are intentionally quiet; warnings and sync summaries remain visible.
    logging.getLogger("integration.api").setLevel(logging.WARNING)
    token = os.getenv("SYNC_API_TOKEN")
    base_url = os.getenv("SOURCE_API_URL", "http://127.0.0.1:8080")

    if args.command == "demo":
        print(json.dumps(run_demo(), indent=2, sort_keys=True))
    elif args.command == "serve":
        api = IntegrationServer((args.host, args.port), source_from_env(), warehouse_from_env(), token)
        try:
            logging.info("serving port=%d", args.port)
            api.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            api.server_close()
    elif args.command == "seed":
        print(json.dumps({"seeded_events": seed(ChangeClient(base_url, token))}))
    elif args.command == "summary":
        print(json.dumps(warehouse_from_env().summary(), indent=2))
    elif args.command == "sync":
        if args.watch < 0:
            parser.error("--watch must be nonnegative")
        warehouse = warehouse_from_env()
        client = ChangeClient(base_url, token)
        while True:
            try:
                result = sync_once(client, warehouse, limit=args.batch_size,
                                   alerts_path=os.getenv("ALERTS_PATH", ".run/alerts.jsonl"))
                print(json.dumps(result), flush=True)
            except Exception:
                # One-shot command fails CI; watch mode alerts and retries next cycle.
                if not args.watch:
                    raise SystemExit(1)
            if not args.watch:
                break
            time.sleep(args.watch)


if __name__ == "__main__":
    main()

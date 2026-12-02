from __future__ import annotations

import argparse
import sys

from shelfsync.log import setup_logging


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="shelfsync", description="ShelfSync MVP command line")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("migrate", help="apply pending database migrations")
    sub.add_parser("api", help="run the HTTP API on port 8000")
    sub.add_parser("order-worker", help="apply queued webhook events to the ledger")
    sub.add_parser("push-worker", help="push queued deltas to channels")
    seed = sub.add_parser("seed", help="create channels, SKUs and listings")
    seed.add_argument("rest", nargs=argparse.REMAINDER, help="arguments passed to seed")
    key = sub.add_parser("create-api-key", help="create a seller API key (printed once)")
    key.add_argument("--label", default="", help="label stored with the key")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv if argv is not None else sys.argv[1:])
    setup_logging(f"shelfsync-{args.command}")

    # Each subcommand imports its target here, so a module that is not written yet
    # fails only its own subcommand.
    if args.command == "migrate":
        from shelfsync.migrate import main as run

        run()
    elif args.command == "api":
        import uvicorn

        uvicorn.run("shelfsync.api.app:app", host="0.0.0.0", port=8000)
    elif args.command == "order-worker":
        from shelfsync.worker.order_worker import main as run

        run()
    elif args.command == "push-worker":
        from shelfsync.worker.push_worker import main as run

        run()
    elif args.command == "seed":
        from shelfsync.seed import main as run

        run(args.rest)
    elif args.command == "create-api-key":
        from shelfsync.auth import create_key_cli

        create_key_cli(args.label)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

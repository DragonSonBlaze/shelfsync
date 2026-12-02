from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx

from shelfsync import db, ledger

Poster = Callable[[str, dict[str, Any]], None]


def _post_json(url: str, body: dict[str, Any]) -> None:
    response = httpx.post(url, json=body, timeout=10.0)
    response.raise_for_status()


def _parse_channels(text: str) -> dict[str, str]:
    channels: dict[str, str] = {}
    for item in text.split(","):
        channel_id, sep, base_url = item.partition("=")
        channel_id, base_url = channel_id.strip(), base_url.strip()
        if not sep or not channel_id or not base_url:
            raise argparse.ArgumentTypeError(f"expected id=url, got {item!r}")
        channels[channel_id] = base_url
    return channels


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="shelfsync seed", description="seed channels, SKUs and listings")
    parser.add_argument("--channels", required=True, type=_parse_channels, help="a=http://sim-a:8000,b=...")
    parser.add_argument("--skus", type=int, help="number of SKUs to create, named SKU-0001 onwards")
    parser.add_argument("--stock", type=int, help="starting stock for each SKU made by --skus")
    parser.add_argument("--stock-file", help="JSON object mapping sku_id to starting stock")
    parser.add_argument("--secret-prefix", default="whsec_", help="webhook secret is prefix + channel id")
    parser.add_argument(
        "--reset-sims",
        action="store_true",
        help="set every simulator's stock to the seeded levels",
    )
    return parser


def _stock_levels(parser: argparse.ArgumentParser, args: argparse.Namespace) -> dict[str, int]:
    if args.stock_file:
        data = json.loads(Path(args.stock_file).read_text(encoding="utf-8"))
        if not isinstance(data, dict) or not all(
            isinstance(qty, int) and not isinstance(qty, bool) for qty in data.values()
        ):
            parser.error(f"{args.stock_file} must be a JSON object of sku_id to integer stock")
        return dict(data)
    if args.skus is None or args.stock is None:
        parser.error("give --stock-file, or both --skus and --stock")
    return {f"SKU-{n:04d}": args.stock for n in range(1, args.skus + 1)}


def main(argv: list[str] | None = None, *, post: Poster = _post_json) -> dict[str, Any]:
    parser = build_parser()
    args = parser.parse_args(argv)
    stock = _stock_levels(parser, args)
    channels: dict[str, str] = args.channels

    pool = db.get_pool()
    with pool.connection() as conn, conn.transaction():
        for channel_id, base_url in channels.items():
            ledger.create_channel(
                conn, channel_id, "sim", base_url, f"{args.secret_prefix}{channel_id}"
            )
        for sku_id, on_hand in stock.items():
            ledger.create_sku(conn, sku_id, "", on_hand)
            for channel_id in channels:
                ledger.add_listing(conn, sku_id, channel_id, sku_id)

    # The HTTP calls run after the commit, so no connection is held during network I/O.
    if args.reset_sims:
        for base_url in channels.values():
            post(f"{base_url}/admin/reset", {"stock": stock})

    summary = {
        "channels": sorted(channels),
        "skus": len(stock),
        "listings": len(stock) * len(channels),
        "reset_sims": bool(args.reset_sims),
    }
    print(json.dumps(summary))
    return summary

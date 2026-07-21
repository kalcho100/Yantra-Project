"""yantra-scheduler CLI entry point."""
from __future__ import annotations

import argparse
import asyncio
import logging

from yantra.scheduler.server import serve
from yantra.store.store import Store


def parse_duration(s: str) -> int:
    """Parse a Go-style duration into milliseconds. Bare number = seconds."""
    s = s.strip()
    if s.endswith("ms"):
        return int(float(s[:-2]))
    if s.endswith("s"):
        return int(float(s[:-1]) * 1000)
    if s.endswith("m"):
        return int(float(s[:-1]) * 60_000)
    return int(float(s) * 1000)


async def _run(addr: str, db: str, reap_ms: int) -> None:
    dsn = f"file:{db}"
    store = await Store.open(dsn)
    try:
        await serve(store, addr, reap_ms)
    finally:
        await store.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    p = argparse.ArgumentParser(prog="yantra-scheduler")
    p.add_argument("--addr", default="[::]:7654", help="gRPC listen address")
    p.add_argument("--db", default="yantra.db", help="SQLite database path")
    p.add_argument("--reap-interval", default="1s", help="reaper interval")
    args = p.parse_args()
    try:
        asyncio.run(_run(args.addr, args.db, parse_duration(args.reap_interval)))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

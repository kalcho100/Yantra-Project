"""yantra-worker CLI entry point (registers an example 'print' handler)."""
from __future__ import annotations

import argparse
import asyncio
import logging

from yantra.client.client import Client
from yantra.cmd.scheduler import parse_duration
from yantra.worker.worker import Worker

log = logging.getLogger("yantra.worker")


async def _run(addr: str, worker_id: str, queues: list[str], lease_ms: int) -> None:
    client = Client.dial(addr)
    worker = Worker(client, worker_id, queues, lease_ms)

    async def print_handler(payload: bytes) -> None:
        log.info("[%s] print: %s", worker_id, payload.decode(errors="replace"))

    worker.handle("print", print_handler)
    log.info("worker %s consuming %s from %s", worker_id, ",".join(queues), addr)
    try:
        await worker.run()
    finally:
        await client.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    p = argparse.ArgumentParser(prog="yantra-worker")
    p.add_argument("--addr", default="localhost:7654", help="scheduler address")
    p.add_argument("--id", default="worker-1", help="worker id")
    p.add_argument("--queues", default="default", help="comma-separated queues")
    p.add_argument("--lease", default="30s", help="lease duration")
    args = p.parse_args()
    queues = [q for q in args.queues.split(",") if q]
    try:
        asyncio.run(_run(args.addr, args.id, queues, parse_duration(args.lease)))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

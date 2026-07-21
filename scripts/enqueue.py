#!/usr/bin/env python3
"""Enqueue jobs into a running Yantra scheduler (a small demo/CLI helper).

Start the scheduler and a worker first, then run this to watch jobs flow
through the system:

    yantra-scheduler --addr 127.0.0.1:7654 --db yantra.db
    yantra-worker --addr 127.0.0.1:7654 --queues default
    python scripts/enqueue.py --count 3 --payload "hello from yantra"

The example worker registers a handler for the "print" job type that logs the
payload, so with the defaults below you'll see the worker print each job.

Pass --count 0 to just print the queue's stats without enqueuing anything.
"""
from __future__ import annotations

import argparse
import asyncio

from yantra.client.client import Client


async def _run(args: argparse.Namespace) -> None:
    client = Client.dial(args.addr)
    try:
        for _ in range(args.count):
            job_id, created = await client.enqueue(
                queue=args.queue,
                type=args.type,
                payload=args.payload.encode(),
                priority=args.priority,
                max_attempts=args.max_attempts,
                delay_ms=args.delay_ms,
                idempotency_key=args.idempotency_key,
            )
            print(
                f"enqueued {job_id} (created={created}) "
                f"queue={args.queue!r} type={args.type!r} payload={args.payload!r}"
            )
        counts = await client.stats(args.queue)
        print(f"queue {args.queue!r} stats: {counts}")
    finally:
        await client.close()


def main() -> None:
    p = argparse.ArgumentParser(description="Enqueue jobs into a running Yantra scheduler.")
    p.add_argument("--addr", default="127.0.0.1:7654", help="scheduler address")
    p.add_argument("--queue", default="default", help="target queue")
    p.add_argument("--type", default="print", help="job type (example worker handles 'print')")
    p.add_argument("--payload", default="hello from yantra", help="payload string")
    p.add_argument("--count", type=int, default=1, help="how many jobs to enqueue (0 = just show stats)")
    p.add_argument("--priority", type=int, default=0, help="higher is pulled first within a queue")
    p.add_argument("--max-attempts", type=int, default=3, dest="max_attempts", help="retry budget")
    p.add_argument("--delay-ms", type=int, default=0, dest="delay_ms", help="delay before claimable (ms)")
    p.add_argument("--idempotency-key", default="", dest="idempotency_key",
                   help="if set, duplicate (queue,key) enqueues are no-ops")
    args = p.parse_args()
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()

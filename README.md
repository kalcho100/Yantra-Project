# Yantra — Distributed Job Queue

A durable, distributed job queue written in Python. Producers enqueue typed jobs against a **scheduler** process; a pool of separate **worker** processes pull-lease jobs over **gRPC**, execute them, and acknowledge completion. State (jobs, leases, retry counts) lives in an **embedded SQLite** database owned by the scheduler, so the whole system survives worker crashes and scheduler restarts without any external infrastructure.

## Architecture

Two binaries plus a shared client library:

```
┌─────────────┐   gRPC    ┌──────────────────────────┐
│ Producer(s) │─────────▶ │      Scheduler (server)  │
└─────────────┘  Enqueue  │  ┌────────────────────┐  │
                          │  │ SQLite (jobs table)│  │
┌─────────────┐  gRPC     │  └────────────────────┘  │
│  Worker(s)  │◀────────▶ │  Lease manager / reaper  │
└─────────────┘ Claim/Ack └──────────────────────────┘
   (long-poll)   /Nack /Heartbeat
```

- **Scheduler** (`src/yantra/cmd/scheduler.py`) — owns the SQLite store, exposes the gRPC API via `grpc.aio`, and runs a background **reaper** that reclaims expired leases (crashed/stalled workers) and either resets jobs to `ready` for retry or moves them to `dead` once `max_attempts` is exhausted.
- **Worker** (`src/yantra/cmd/worker.py`) — a client process that registers handler functions by job type, claims one job at a time via a streaming, long-polling `Claim` call (paced pull — it re-issues the claim after each job rather than buffering the whole backlog into one stream), runs the job, sends `Ack`/`Nack`, and automatically heartbeats (roughly every `lease/3`) in the background while the handler runs to extend its lease on long-running jobs.
- **Client library** (`src/yantra/client/client.py`) — a thin async wrapper over the generated gRPC stubs (`src/yantra/gen/`) so producers and workers don't touch protobuf directly.
- **Reaper** — a periodic background loop running inside the scheduler that scans for `leased` jobs past `lease_expires_at` and redelivers them; this is how a crashed worker's jobs self-heal without any worker-side cleanup.

## Install

Create and activate a Python 3.11+ virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate
```

Install the package in editable mode with dev dependencies:

```bash
pip install -e ".[dev]"
```

Generate the gRPC stubs from protobuf definitions:

```bash
./scripts/gen_proto.sh
```

## Quick Demo

To see the whole system work end-to-end in one command, run:

```bash
./scripts/demo.sh
```

This starts a scheduler and a worker, enqueues three `print` jobs, waits for the
worker to process them, prints the final queue stats, and tears everything down.
Expected output (job ids will differ):

```
== enqueuing 3 jobs ==
enqueued 01KY2R5WGG… (created=True) queue='default' type='print' payload='hello from yantra'
...
queue 'default' stats: {'ready': 3}
== waiting for the worker to process them ==
[demo-worker] print: hello from yantra
[demo-worker] print: hello from yantra
[demo-worker] print: hello from yantra
== final queue stats (expect done=3) ==
queue 'default' stats: {'done': 3}
```

To drive the pieces yourself instead, start the scheduler and worker (see
[Run](#run)), then enqueue jobs with the helper:

```bash
python scripts/enqueue.py --count 3 --payload "hello from yantra"
```

`scripts/enqueue.py` accepts `--addr`, `--queue`, `--type`, `--payload`,
`--count` (`0` just prints stats), `--priority`, `--max-attempts`, `--delay-ms`,
and `--idempotency-key`.

## Run

### Scheduler

The scheduler owns the SQLite database and serves the gRPC API. Start it with:

```bash
yantra-scheduler --addr [::]:7654 --db yantra.db --reap-interval 1s
```

Flags:
- `--addr` — gRPC listen address (default `[::]:7654`)
- `--db` — SQLite database path (default `yantra.db`)
- `--reap-interval` — how often the reaper scans for expired leases (default `1s`, format: `1s`, `1000ms`, `1m`, etc.)

### Worker

Run a worker that claims jobs from the scheduler. The example binary registers a handler for the `"print"` job type that logs the payload:

```bash
yantra-worker --addr localhost:7654 --id worker-1 --queues default --lease 30s
```

Flags:
- `--addr` — scheduler address (default `localhost:7654`)
- `--id` — worker id, used for lease ownership and observability (default `worker-1`)
- `--queues` — comma-separated list of queues to consume (default `default`)
- `--lease` — lease duration requested per claimed job (default `30s`, format: `1s`, `1000ms`, `1m`, etc.)

## Enqueue a Job

Using the `Client` class from async Python code:

```python
import asyncio
from yantra.client.client import Client


async def main():
    client = Client.dial("localhost:7654")
    job_id, created = await client.enqueue(
        queue="default", type="print", payload=b"hello",
        priority=0, max_attempts=3, idempotency_key="",
    )
    print(f"enqueued job {job_id} (created={created})")
    await client.close()


asyncio.run(main())
```

`enqueue()` keyword arguments:

| argument | purpose | default |
|---|---|---|
| `queue` | named queue, e.g. `"default"` | (required) |
| `type` | maps to a registered worker handler (e.g. `"print"`) | (required) |
| `payload` | opaque bytes handed to the handler | `b""` |
| `priority` | higher pulled first within a queue | `0` |
| `max_attempts` | retry budget before the job is dead-lettered | `1` |
| `delay_ms` | minimum delay (in milliseconds) before the job becomes claimable (delayed execution) | `0` |
| `idempotency_key` | if set, a duplicate `enqueue` with the same `(queue, key)` is a no-op that returns the existing job id (`created=false`) | `""` |

Returns `tuple[str, bool]` — `(job_id, created)` where `created=True` if a new job was enqueued, or `False` if an idempotent replay returned an existing job.

## Design Decisions & Tradeoffs

### Async gRPC (`grpc.aio`)

Workers and the scheduler communicate over gRPC using `grpc.aio` for true async/await support. All I/O is non-blocking, allowing a single scheduler to handle many concurrent workers and graceful shutdown.

### Embedded SQLite with Connection Pooling

The scheduler owns a single SQLite database (WAL mode for concurrency). A small connection pool (default 5 connections) with a semaphore ensures bounded database access without blocking; PRAGMA `busy_timeout=5000` mitigates lock contention. No separate database service needed; simplicity & durability without external dependencies.

### Atomic `UPDATE ... RETURNING` Claim

Job leasing uses a single atomic `UPDATE ... RETURNING` statement to transition a job from `ready` to `leased` and extract it in one operation:

```sql
UPDATE jobs SET state='leased', leased_by=?, lease_expires_at=? 
WHERE queue=? AND state='ready' AND run_at <= ?
ORDER BY priority DESC, run_at ASC
LIMIT 1
RETURNING *;
```

This primitive **guarantees no double-claim** under concurrency—a job is either claimed by one worker (update succeeds) or no one (update returns no rows), never both. No separate locking or compare-and-swap loops needed.

### ULID Job IDs

Jobs are identified by ULIDs (Universally Unique Lexicographically Sortable Identifiers), providing time-ordered, collision-free IDs without a central counter.

### At-Least-Once Delivery + Idempotency Keys

Jobs are re-delivered if a worker crashes or nacks with an error. Producers can pass an `idempotency_key` to tolerate duplicate `Enqueue` calls; the server deduplicates by `(queue, idempotency_key)`. Idempotent consumers (handlers that check for repeated effects) ensure exactly-once semantics.

### Lease/Visibility Timeout + Reaper

Each claimed job has a `lease_expires_at` timestamp. If a worker crashes or stalls, the reaper (running every 1s by default) reclaims expired leases and requeues them. Long-running jobs are extended via `Heartbeat` (sent ~every `lease/3` by the worker in the background) to prevent false positives.

### Worker Heartbeats

While a handler executes, the worker sends heartbeats to the scheduler roughly every `lease/3` to extend the lease. Heartbeats run in the background and are guaranteed to be sent and cancelled cleanly even if the handler times out or the worker is shutting down.

### Retry & Exponential Backoff

Failed jobs increment `attempts` and are requeued with a delay computed by `default_backoff(attempts)`:
- attempt 1 → 1s delay
- attempt 2 → 2s delay
- attempt 3 → 4s delay
- ... (doubles each time, capped at 5 minutes)

Once `attempts >= max_attempts`, the job moves to `dead` (dead-letter queue) instead of retrying.

### Named Queues & Priority Ordering

Jobs are stored in named queues (e.g., `"default"`, `"email"`, `"reports"`). Within a queue, jobs are ordered by priority (highest first) and then by `run_at` (soonest first). **Tradeoff:** high-priority jobs can starve low-priority ones if enqueueing never stops; mitigate by configuring queue consumption or splitting into separate worker pools.

### Lease State Guards

Ack/Nack/Heartbeat operations require the job to be in `leased` state and owned by the caller (by `leased_by`). If a double-nack or zombie RPC arrives after a lease expires, the update will fail silently (no row affected) rather than corrupt the job. This prevents stalled workers from undoing reaper redelivery, but does not reject the RPC by construction—a fencing token (monotonic per-lease generation) would be stronger but adds complexity.

## Testing

Run the full test suite:

```bash
pytest -q
```

Key tests:

- **`tests/store/test_claim.py: test_claim_no_double_claim_under_concurrency`** — hammers the `claim()` method concurrently from many coroutines and asserts each job is claimed exactly once.
- **`tests/test_e2e.py: test_end_to_end_ack_path`** — runs a scheduler and worker in-process end-to-end, enqueues a job, and asserts it completes via `Ack`.
- **`tests/test_e2e.py: test_end_to_end_dead_letter_path`** — enqueues a job with `max_attempts=2`, nacks it twice, and asserts it moves to the dead-letter queue.

## Out of Scope / Future Work

- **Cron / recurring jobs** — jobs are one-shot. Recurring execution requires external orchestration (cron wrapper that enqueues on a schedule).
- **Per-queue rate limiting** — all queues share the same workers and claim loop; rate limiting would require queue-level or worker-level throttling.
- **Multi-node store** — SQLite is single-host. Scaling to multiple scheduler instances would require replicating the store (e.g., via SQLite replication or switching to PostgreSQL), introducing new failure modes.
- **Web UI** — no built-in dashboard. Monitor the jobs table directly (e.g., `sqlite3 yantra.db "SELECT * FROM jobs"`).
- **Authentication & authorization** — gRPC calls are unauthenticated. Add mTLS or auth middleware if needed.
- **Fencing tokens** — lease state is guarded by `state='leased'` checks, which prevent a zombie RPC from mutating a job that is no longer leased at all. But if the lease has since expired and the job was re-leased to a different worker, a late ack/nack/heartbeat from the original (zombie) worker still matches `state='leased'` — now against the new lease — and can mutate it, e.g. marking `done` a job another worker is still actively running. So a zombie RPC after re-lease is not a silent no-op; it can corrupt a live lease. Closing this properly requires a fencing token: a per-lease monotonic generation number that each claim increments and that ack/nack/heartbeat must match, so a stale RPC is rejected by construction rather than merely being unlucky about timing. This adds per-job overhead and client-side complexity, which is why it's deferred.

"""The Yantra gRPC service over a store.Store."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable

import grpc

from yantra.gen import yantra_pb2, yantra_pb2_grpc
from yantra.store.models import Job
from yantra.store.store import Store, NotLeasedError, _now_ms

log = logging.getLogger("yantra.scheduler")

POLL_INTERVAL_MS = 100


def _to_proto_job(j: Job) -> yantra_pb2.Job:
    return yantra_pb2.Job(
        id=j.id, queue=j.queue, type=j.type, payload=j.payload,
        priority=j.priority, state=j.state, run_at_unix_ms=j.run_at,
        attempts=j.attempts, max_attempts=j.max_attempts,
        lease_expires_at_unix_ms=j.lease_expires_at or 0,
        leased_by=j.leased_by, idempotency_key=j.idempotency_key or "",
        last_error=j.last_error,
    )


class YantraService(yantra_pb2_grpc.YantraServicer):
    def __init__(self, store: Store, now: Callable[[], int] | None = None):
        self._store = store
        self._now = now or _now_ms

    async def Enqueue(self, request, context):
        job, created = await self._store.enqueue(
            queue=request.queue, type=request.type, payload=request.payload,
            priority=request.priority, max_attempts=request.max_attempts,
            delay_ms=request.delay_ms, idempotency_key=request.idempotency_key,
            now_ms=self._now(),
        )
        return yantra_pb2.EnqueueResponse(id=job.id, created=created)

    async def Claim(self, request, context):
        remaining = request.max  # 0 = unlimited
        while True:
            if context.cancelled():
                return
            job = await self._store.claim(
                queues=list(request.queues), worker_id=request.worker_id,
                lease_ms=request.lease_ms, now_ms=self._now(),
            )
            if job is None:
                await asyncio.sleep(POLL_INTERVAL_MS / 1000)
                continue
            yield _to_proto_job(job)
            if request.max > 0:
                remaining -= 1
                if remaining <= 0:
                    return

    async def Ack(self, request, context):
        await self._store.ack(request.id, self._now())
        return yantra_pb2.AckResponse()

    async def Nack(self, request, context):
        await self._store.nack(request.id, request.error, self._now())
        return yantra_pb2.NackResponse()

    async def Heartbeat(self, request, context):
        try:
            exp = await self._store.heartbeat(request.id, request.lease_ms, self._now())
        except NotLeasedError:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "job not leased")
        return yantra_pb2.HeartbeatResponse(lease_expires_at_unix_ms=exp)

    async def Stats(self, request, context):
        counts = await self._store.stats(request.queue)
        return yantra_pb2.StatsResponse(counts_by_state=counts)

    async def run_reaper(self, interval_ms: int):
        while True:
            await asyncio.sleep(interval_ms / 1000)
            try:
                reclaimed, dead = await self._store.reap(self._now())
                if reclaimed or dead:
                    log.info("reaper reclaimed=%d dead-lettered=%d", reclaimed, dead)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log.error("reaper error: %s", e)


async def serve(store: Store, addr: str, reap_interval_ms: int, now=None) -> None:
    service = YantraService(store, now=now)
    server = grpc.aio.server()
    yantra_pb2_grpc.add_YantraServicer_to_server(service, server)
    server.add_insecure_port(addr)
    await server.start()
    reaper = asyncio.create_task(service.run_reaper(reap_interval_ms))
    log.info("yantra scheduler listening on %s", addr)
    try:
        await server.wait_for_termination()
    finally:
        reaper.cancel()
        await server.stop(5)

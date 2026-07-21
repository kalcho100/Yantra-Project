"""Runs registered handlers against jobs claimed from a scheduler."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

import grpc

from yantra.client.client import Client
from yantra.gen import yantra_pb2

log = logging.getLogger("yantra.worker")

HandlerFunc = Callable[[bytes], Awaitable[None]]

RECONNECT_BACKOFF_S = 0.5
ACK_TIMEOUT_S = 10


class Worker:
    def __init__(self, client: Client, id: str, queues: list[str], lease_ms: int):
        self._client = client
        self._id = id
        self._queues = queues
        self._lease_ms = lease_ms
        self._handlers: dict[str, HandlerFunc] = {}

    def handle(self, job_type: str, fn: HandlerFunc) -> None:
        self._handlers[job_type] = fn

    async def run(self) -> None:
        while True:
            try:
                call = self._client.raw.Claim(yantra_pb2.ClaimRequest(
                    worker_id=self._id, queues=self._queues, max=1,
                    lease_ms=self._lease_ms,
                ))
                job = await call.read()
                if job == grpc.aio.EOF:
                    continue  # long-poll returned no job; re-claim
                await self.process(job)
            except asyncio.CancelledError:
                return
            except grpc.aio.AioRpcError:
                await asyncio.sleep(RECONNECT_BACKOFF_S)

    async def process(self, job) -> None:
        handler = self._handlers.get(job.type)
        if handler is None:
            await self._report(self._client.nack(job.id, f"no handler for type {job.type}"))
            return

        stop = asyncio.Event()
        hb = None
        interval = self._lease_ms / 3 / 1000
        if interval > 0:
            hb = asyncio.create_task(self._heartbeat(job.id, interval, stop))
        try:
            await handler(job.payload)
        except Exception as e:  # noqa: BLE001
            outcome = self._client.nack(job.id, f"handler error: {e}")
        else:
            outcome = self._client.ack(job.id)
        finally:
            stop.set()
            if hb:
                await asyncio.gather(hb, return_exceptions=True)
        await self._report(outcome)

    async def _report(self, coro) -> None:
        # Ack/Nack must not be cancelled by shutdown of run(), but is bounded by
        # a timeout so an unreachable scheduler can't block forever.
        # On timeout, wait_for cancels only its wrapper; the shielded RPC finishes in the background (accepted).
        try:
            await asyncio.wait_for(asyncio.shield(coro), timeout=ACK_TIMEOUT_S)
        except (asyncio.TimeoutError, grpc.aio.AioRpcError) as e:
            log.warning("ack/nack failed: %s", e)

    async def _heartbeat(self, job_id: str, interval_s: float, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval_s)
                return  # stop was set
            except asyncio.TimeoutError:
                try:
                    await self._client.heartbeat(job_id, self._lease_ms)
                except grpc.aio.AioRpcError:
                    return

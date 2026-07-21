"""A thin async wrapper over the generated Yantra gRPC stub."""
from __future__ import annotations

import grpc

from yantra.gen import yantra_pb2, yantra_pb2_grpc


class Client:
    def __init__(self, channel: grpc.aio.Channel):
        self._channel = channel
        self.raw = yantra_pb2_grpc.YantraStub(channel)

    @classmethod
    def dial(cls, addr: str) -> "Client":
        return cls(grpc.aio.insecure_channel(addr))

    @classmethod
    def from_channel(cls, channel: grpc.aio.Channel) -> "Client":
        return cls(channel)

    async def enqueue(self, *, queue, type, payload=b"", priority=0,
                      max_attempts=1, delay_ms=0, idempotency_key="") -> tuple[str, bool]:
        resp = await self.raw.Enqueue(yantra_pb2.EnqueueRequest(
            queue=queue, type=type, payload=payload, priority=priority,
            max_attempts=max_attempts, delay_ms=delay_ms,
            idempotency_key=idempotency_key,
        ))
        return resp.id, resp.created

    async def ack(self, id: str) -> None:
        await self.raw.Ack(yantra_pb2.AckRequest(id=id))

    async def nack(self, id: str, error: str) -> None:
        await self.raw.Nack(yantra_pb2.NackRequest(id=id, error=error))

    async def heartbeat(self, id: str, lease_ms: int) -> int:
        resp = await self.raw.Heartbeat(yantra_pb2.HeartbeatRequest(id=id, lease_ms=lease_ms))
        return resp.lease_expires_at_unix_ms

    async def stats(self, queue: str = "") -> dict[str, int]:
        resp = await self.raw.Stats(yantra_pb2.StatsRequest(queue=queue))
        return dict(resp.counts_by_state)

    async def close(self) -> None:
        await self._channel.close()

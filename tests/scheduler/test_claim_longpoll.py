import asyncio

import grpc

from yantra.store.store import Store
from yantra.scheduler.server import YantraService
from yantra.gen import yantra_pb2, yantra_pb2_grpc


async def _server(tmp_path, clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=clock)
    server = grpc.aio.server()
    yantra_pb2_grpc.add_YantraServicer_to_server(YantraService(store, now=clock), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
    return store, server, channel, yantra_pb2_grpc.YantraStub(channel)


async def test_claim_holds_open_then_delivers(tmp_path, fixed_clock):
    store, server, channel, stub = await _server(tmp_path, fixed_clock)
    call = stub.Claim(yantra_pb2.ClaimRequest(
        worker_id="w", queues=["default"], max=1, lease_ms=30000))

    async def enqueue_soon():
        await asyncio.sleep(0.3)
        await store.enqueue(queue="default", type="print", payload=b"x", now_ms=fixed_clock())

    task = asyncio.create_task(enqueue_soon())
    job = await asyncio.wait_for(call.read(), timeout=5)
    assert job.type == "print"
    assert job.state == "leased"
    await task
    await channel.close()
    await server.stop(0)
    await store.close()

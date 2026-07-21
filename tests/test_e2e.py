import asyncio

import grpc

from yantra.store.store import Store
from yantra.scheduler.server import YantraService
from yantra.client.client import Client
from yantra.worker.worker import Worker
from yantra.gen import yantra_pb2_grpc


async def _stack(tmp_path):
    # Real wall-clock now() so reaper-driven retries advance on their own.
    store = await Store.open(f"file:{tmp_path/'t.db'}")
    server = grpc.aio.server()
    yantra_pb2_grpc.add_YantraServicer_to_server(YantraService(store), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = Client.dial(f"127.0.0.1:{port}")
    return store, server, client


async def _teardown(run, client, server, store):
    run.cancel()
    await asyncio.gather(run, return_exceptions=True)
    await client.close()
    await server.stop(0)
    await store.close()


async def test_end_to_end_ack_path(tmp_path):
    store, server, client = await _stack(tmp_path)
    processed = asyncio.Event()

    async def handler(payload: bytes) -> None:
        processed.set()

    w = Worker(client, "w1", ["default"], lease_ms=30000)
    w.handle("print", handler)
    run = asyncio.create_task(w.run())

    await client.enqueue(queue="default", type="print", payload=b"hi")
    await asyncio.wait_for(processed.wait(), timeout=5)

    for _ in range(50):
        if (await client.stats("default")).get("done") == 1:
            break
        await asyncio.sleep(0.1)
    assert (await client.stats("default")).get("done") == 1
    await _teardown(run, client, server, store)


async def test_end_to_end_dead_letter_path(tmp_path):
    store, server, client = await _stack(tmp_path)

    async def failing(payload: bytes) -> None:
        raise RuntimeError("always fails")

    w = Worker(client, "w1", ["default"], lease_ms=30000)
    w.handle("boom", failing)
    run = asyncio.create_task(w.run())

    # max_attempts=2: fails, requeues with backoff, fails again -> dead.
    await client.enqueue(queue="default", type="boom", payload=b"x", max_attempts=2)

    dead = 0
    for _ in range(100):
        dead = (await client.stats("default")).get("dead", 0)
        if dead == 1:
            break
        await asyncio.sleep(0.1)
    assert dead == 1
    await _teardown(run, client, server, store)

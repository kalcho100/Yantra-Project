import asyncio

import grpc

from yantra.store.store import Store
from yantra.scheduler.server import YantraService
from yantra.client.client import Client
from yantra.worker.worker import Worker
from yantra.gen import yantra_pb2_grpc


async def _stack(tmp_path, clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=clock)
    server = grpc.aio.server()
    yantra_pb2_grpc.add_YantraServicer_to_server(YantraService(store, now=clock), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = Client.dial(f"127.0.0.1:{port}")
    return store, server, client


async def test_worker_processes_and_acks(tmp_path, fixed_clock):
    store, server, client = await _stack(tmp_path, fixed_clock)
    done = asyncio.Event()

    async def handler(payload: bytes) -> None:
        assert payload == b"hi"
        done.set()

    w = Worker(client, "w1", ["default"], lease_ms=30000)
    w.handle("print", handler)
    run = asyncio.create_task(w.run())

    await client.enqueue(queue="default", type="print", payload=b"hi")
    await asyncio.wait_for(done.wait(), timeout=5)
    # give the ack a moment to land, then verify
    await asyncio.sleep(0.2)
    counts = await client.stats("default")
    assert counts.get("done") == 1

    run.cancel()
    await asyncio.gather(run, return_exceptions=True)
    await client.close()
    await server.stop(0)
    await store.close()


async def test_worker_cancel_mid_handler_stops_heartbeat(tmp_path, fixed_clock):
    store, server, client = await _stack(tmp_path, fixed_clock)
    started = asyncio.Event()

    async def blocking_handler(payload: bytes) -> None:
        started.set()
        await asyncio.sleep(5)  # never completes on its own; we cancel mid-handler

    # Short lease -> heartbeat interval 0.1s, so a heartbeat task IS created.
    w = Worker(client, "w1", ["default"], lease_ms=300)
    w.handle("slow", blocking_handler)
    run = asyncio.create_task(w.run())

    await client.enqueue(queue="default", type="slow", payload=b"x")
    await asyncio.wait_for(started.wait(), timeout=5)
    await asyncio.sleep(0.15)  # let a heartbeat interval elapse; handler still awaiting sleep(5)

    # Cancel WHILE the handler is still in flight -> exercises process()'s finally cleanup.
    run.cancel()
    await asyncio.gather(run, return_exceptions=True)
    await asyncio.sleep(0.1)  # give any leaked heartbeat task a chance to still be pending

    # Discriminating assertion: no _heartbeat coroutine left pending.
    current = asyncio.current_task()
    lingering = []
    for t in asyncio.all_tasks():
        if t.done() or t is current:
            continue
        coro = t.get_coro()
        if getattr(coro, "cr_code", None) is not None and coro.cr_code.co_name == "_heartbeat":
            lingering.append(t)
    assert lingering == [], f"heartbeat task leaked after cancel: {lingering}"

    await client.close()
    await server.stop(0)
    await store.close()

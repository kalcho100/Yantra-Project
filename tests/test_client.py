import grpc

from yantra.store.store import Store
from yantra.scheduler.server import YantraService
from yantra.client.client import Client
from yantra.gen import yantra_pb2_grpc


async def _stack(tmp_path, clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=clock)
    server = grpc.aio.server()
    yantra_pb2_grpc.add_YantraServicer_to_server(YantraService(store, now=clock), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = Client.dial(f"127.0.0.1:{port}")
    return store, server, client


async def test_client_enqueue_and_stats(tmp_path, fixed_clock):
    store, server, client = await _stack(tmp_path, fixed_clock)
    jid, created = await client.enqueue(queue="default", type="print", payload=b"hi")
    assert created is True and jid
    # idempotent second enqueue
    jid2, created2 = await client.enqueue(queue="default", type="print", idempotency_key="k")
    jid3, created3 = await client.enqueue(queue="default", type="print", idempotency_key="k")
    assert created3 is False and jid2 == jid3
    counts = await client.stats("default")
    assert counts.get("ready") == 2
    await client.close()
    await server.stop(0)
    await store.close()

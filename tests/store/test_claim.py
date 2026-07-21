import asyncio

from yantra.store.store import Store
from yantra.store.models import State


async def _store(tmp_path, clock):
    return await Store.open(f"file:{tmp_path/'t.db'}", now=clock)


async def test_claim_orders_by_priority_then_run_at(tmp_path, fixed_clock):
    store = await _store(tmp_path, fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="default", type="t", priority=0, now_ms=now)
    await store.enqueue(queue="default", type="t", priority=5, now_ms=now)
    job = await store.claim(queues=["default"], worker_id="w1", lease_ms=30000, now_ms=now)
    assert job is not None
    assert job.priority == 5
    assert job.state == State.LEASED
    assert job.leased_by == "w1"
    assert job.attempts == 1
    assert job.lease_expires_at == now + 30000
    await store.close()


async def test_claim_skips_future_run_at(tmp_path, fixed_clock):
    store = await _store(tmp_path, fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="default", type="t", delay_ms=10000, now_ms=now)
    job = await store.claim(queues=["default"], worker_id="w1", lease_ms=30000, now_ms=now)
    assert job is None
    await store.close()


async def test_claim_empty_queue_list_returns_none(tmp_path, fixed_clock):
    store = await _store(tmp_path, fixed_clock)
    job = await store.claim(queues=[], worker_id="w1", lease_ms=30000, now_ms=fixed_clock())
    assert job is None
    await store.close()


async def test_claim_no_double_claim_under_concurrency(tmp_path, fixed_clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=fixed_clock, pool_size=8)
    now = fixed_clock()
    n = 50
    for _ in range(n):
        await store.enqueue(queue="default", type="t", now_ms=now)

    async def grab():
        got = []
        while True:
            j = await store.claim(queues=["default"], worker_id="w", lease_ms=30000, now_ms=now)
            if j is None:
                return got
            got.append(j.id)

    results = await asyncio.gather(*[grab() for _ in range(8)])
    claimed = [jid for r in results for jid in r]
    assert len(claimed) == n
    assert len(set(claimed)) == n  # no id claimed twice
    await store.close()

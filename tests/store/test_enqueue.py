from yantra.store.store import Store
from yantra.store.models import State


async def _store(tmp_path, clock):
    return await Store.open(f"file:{tmp_path/'t.db'}", now=clock)


async def test_enqueue_creates_ready_job(tmp_path, fixed_clock):
    store = await _store(tmp_path, fixed_clock)
    job, created = await store.enqueue(
        queue="default", type="print", payload=b"hi", now_ms=fixed_clock()
    )
    assert created is True
    assert job.state == State.READY
    assert job.queue == "default"
    assert job.run_at == fixed_clock()
    assert job.max_attempts == 1
    assert job.id
    await store.close()


async def test_enqueue_delay_sets_future_run_at(tmp_path, fixed_clock):
    store = await _store(tmp_path, fixed_clock)
    job, _ = await store.enqueue(
        queue="default", type="print", delay_ms=5000, now_ms=fixed_clock()
    )
    assert job.run_at == fixed_clock() + 5000
    await store.close()


async def test_enqueue_idempotency_dedup(tmp_path, fixed_clock):
    store = await _store(tmp_path, fixed_clock)
    j1, c1 = await store.enqueue(
        queue="default", type="print", idempotency_key="k1", now_ms=fixed_clock()
    )
    j2, c2 = await store.enqueue(
        queue="default", type="print", idempotency_key="k1", now_ms=fixed_clock()
    )
    assert c1 is True and c2 is False
    assert j1.id == j2.id
    await store.close()

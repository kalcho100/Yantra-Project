from yantra.store.store import Store
from yantra.store.models import State


async def test_reap_reclaims_expired_with_attempts_left(tmp_path, fixed_clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="default", type="t", max_attempts=3, now_ms=now)
    await store.claim(queues=["default"], worker_id="w", lease_ms=1000, now_ms=now)
    later = now + 2000  # lease (now+1000) is expired
    reclaimed, dead = await store.reap(later)
    assert (reclaimed, dead) == (1, 0)
    job = (await store._get_all())[0]
    assert job.state == State.READY
    assert job.last_error == "lease expired"
    await store.close()


async def test_reap_dead_letters_when_attempts_exhausted(tmp_path, fixed_clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="default", type="t", max_attempts=1, now_ms=now)
    await store.claim(queues=["default"], worker_id="w", lease_ms=1000, now_ms=now)
    reclaimed, dead = await store.reap(now + 2000)
    assert (reclaimed, dead) == (0, 1)
    job = (await store._get_all())[0]
    assert job.state == State.DEAD
    await store.close()


async def test_reap_ignores_unexpired(tmp_path, fixed_clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="default", type="t", max_attempts=3, now_ms=now)
    await store.claim(queues=["default"], worker_id="w", lease_ms=30000, now_ms=now)
    reclaimed, dead = await store.reap(now + 1000)  # lease not yet expired
    assert (reclaimed, dead) == (0, 0)
    await store.close()

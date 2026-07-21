import pytest

from yantra.store.store import Store, NotLeasedError
from yantra.store.models import State


async def _leased_job(tmp_path, clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=clock)
    now = clock()
    await store.enqueue(queue="default", type="t", max_attempts=3, now_ms=now)
    job = await store.claim(queues=["default"], worker_id="w", lease_ms=30000, now_ms=now)
    return store, job


async def test_ack_marks_done(tmp_path, fixed_clock):
    store, job = await _leased_job(tmp_path, fixed_clock)
    await store.ack(job.id, fixed_clock())
    got = await store._get(job.id)
    assert got.state == State.DONE
    assert got.lease_expires_at is None
    await store.close()


async def test_nack_requeues_with_backoff(tmp_path, fixed_clock):
    store, job = await _leased_job(tmp_path, fixed_clock)  # attempts == 1
    now = fixed_clock()
    await store.nack(job.id, "boom", now)
    got = await store._get(job.id)
    assert got.state == State.READY
    assert got.run_at == now + 1000  # default_backoff(1)
    assert got.last_error == "boom"
    assert got.lease_expires_at is None
    await store.close()


async def test_nack_dead_letters_at_limit(tmp_path, fixed_clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="default", type="t", max_attempts=1, now_ms=now)
    job = await store.claim(queues=["default"], worker_id="w", lease_ms=30000, now_ms=now)
    # attempts == 1 == max_attempts
    await store.nack(job.id, "fatal", now)
    got = await store._get(job.id)
    assert got.state == State.DEAD
    assert got.last_error == "fatal"
    await store.close()


async def test_nack_on_non_leased_is_noop(tmp_path, fixed_clock):
    store, job = await _leased_job(tmp_path, fixed_clock)
    await store.ack(job.id, fixed_clock())  # now done, not leased
    await store.nack(job.id, "late", fixed_clock())  # no error, no change
    got = await store._get(job.id)
    assert got.state == State.DONE
    await store.close()


async def test_heartbeat_extends_lease(tmp_path, fixed_clock):
    store, job = await _leased_job(tmp_path, fixed_clock)
    now = fixed_clock()
    exp = await store.heartbeat(job.id, 60000, now)
    assert exp == now + 60000
    got = await store._get(job.id)
    assert got.lease_expires_at == now + 60000
    await store.close()


async def test_heartbeat_on_non_leased_raises(tmp_path, fixed_clock):
    store, job = await _leased_job(tmp_path, fixed_clock)
    await store.ack(job.id, fixed_clock())
    with pytest.raises(NotLeasedError):
        await store.heartbeat(job.id, 60000, fixed_clock())
    await store.close()

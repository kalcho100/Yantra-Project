from yantra.store.store import Store


async def test_stats_counts_by_state(tmp_path, fixed_clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="default", type="t", now_ms=now)
    await store.enqueue(queue="default", type="t", now_ms=now)
    await store.claim(queues=["default"], worker_id="w", lease_ms=30000, now_ms=now)
    counts = await store.stats("default")
    assert counts.get("ready") == 1
    assert counts.get("leased") == 1
    await store.close()


async def test_stats_all_queues(tmp_path, fixed_clock):
    store = await Store.open(f"file:{tmp_path/'t.db'}", now=fixed_clock)
    now = fixed_clock()
    await store.enqueue(queue="a", type="t", now_ms=now)
    await store.enqueue(queue="b", type="t", now_ms=now)
    counts = await store.stats()
    assert counts.get("ready") == 2
    await store.close()

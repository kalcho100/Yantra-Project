import asyncio

import pytest

from yantra.store.store import Store


async def test_acquire_rolls_back_uncommitted_tx_on_exception(tmp_path):
    store = await Store.open(f"file:{tmp_path/'t.db'}", pool_size=2)

    class Boom(Exception):
        pass

    # Poison a connection: run an uncommitted write, then raise mid-transaction.
    with pytest.raises(Boom):
        async with store._acquire() as conn:
            await conn.execute(
                "INSERT INTO jobs (id, queue, type, state, run_at, created_at, updated_at) "
                "VALUES ('x', 'q', 't', 'ready', 0, 0, 0)"
            )
            assert conn.in_transaction  # sanity: the write opened a tx
            raise Boom()

    # After _acquire's finally: no pooled connection may still hold a transaction.
    assert all(not c.in_transaction for c in store._pool), "connection returned to pool with open tx"

    # The uncommitted INSERT must have been rolled back (not persisted).
    assert await store._get("x") is None

    # And writes must still work without wedging on the write lock.
    results = await asyncio.wait_for(
        asyncio.gather(*[store.enqueue(queue="q", type="t", now_ms=1000) for _ in range(5)]),
        timeout=5,
    )
    assert len(results) == 5

    await store.close()

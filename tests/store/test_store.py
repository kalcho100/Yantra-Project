import pytest

from yantra.store.store import Store, default_backoff


async def test_open_creates_schema_and_closes(tmp_path):
    store = await Store.open(f"file:{tmp_path/'t.db'}")
    async with store._acquire() as conn:
        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='jobs'"
        )
        row = await cur.fetchone()
    assert row is not None
    await store.close()


def test_default_backoff_exponential_capped():
    assert default_backoff(1) == 1000
    assert default_backoff(2) == 2000
    assert default_backoff(3) == 4000
    assert default_backoff(0) == 1000        # clamped to attempt 1
    assert default_backoff(100) == 300000    # capped at 5 min

"""The Store owns the SQLite database and every job state transition."""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable

import aiosqlite
from ulid import ULID

from yantra.store.models import Job, State

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
  id               TEXT PRIMARY KEY,
  queue            TEXT NOT NULL,
  type             TEXT NOT NULL,
  payload          BLOB,
  priority         INTEGER NOT NULL DEFAULT 0,
  state            TEXT NOT NULL,
  run_at           INTEGER NOT NULL,
  attempts         INTEGER NOT NULL DEFAULT 0,
  max_attempts     INTEGER NOT NULL DEFAULT 1,
  lease_expires_at INTEGER,
  leased_by        TEXT NOT NULL DEFAULT '',
  idempotency_key  TEXT,
  last_error       TEXT NOT NULL DEFAULT '',
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_claim ON jobs(queue, state, priority DESC, run_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_idem ON jobs(queue, idempotency_key) WHERE idempotency_key IS NOT NULL;
"""

_SELECT_COLUMNS = (
    "SELECT id, queue, type, payload, priority, state, run_at, attempts, "
    "max_attempts, lease_expires_at, leased_by, idempotency_key, last_error, "
    "created_at, updated_at FROM jobs"
)


class NotLeasedError(Exception):
    """Raised when a lease-guarded update affects no row."""


def default_backoff(attempts: int) -> int:
    """Exponential backoff in millis: 1s base, doubling, capped at 5 min."""
    if attempts < 1:
        attempts = 1
    d = 1000 << (attempts - 1)
    if d > 300_000:
        d = 300_000
    return d


def _now_ms() -> int:
    import time

    return int(time.time() * 1000)


def _scan(row) -> Job:
    return Job(
        id=row[0], queue=row[1], type=row[2], payload=bytes(row[3] or b""),
        priority=row[4], state=row[5], run_at=row[6], attempts=row[7],
        max_attempts=row[8], lease_expires_at=row[9], leased_by=row[10],
        idempotency_key=row[11], last_error=row[12], created_at=row[13],
        updated_at=row[14],
    )


class Store:
    def __init__(self, pool: list, sem: asyncio.Semaphore, now, backoff):
        self._pool = pool
        self._sem = sem
        self.now: Callable[[], int] = now
        self.backoff: Callable[[int], int] = backoff

    @classmethod
    async def open(cls, dsn: str, *, now=None, backoff=None, pool_size: int = 5) -> "Store":
        pool: list = []
        for _ in range(pool_size):
            conn = await aiosqlite.connect(dsn, uri=dsn.startswith("file:"))
            await conn.execute("PRAGMA journal_mode=WAL")
            await conn.execute("PRAGMA busy_timeout=5000")
            await conn.commit()
            pool.append(conn)
        await pool[0].executescript(_SCHEMA)
        await pool[0].commit()
        return cls(pool, asyncio.Semaphore(pool_size), now or _now_ms, backoff or default_backoff)

    @contextlib.asynccontextmanager
    async def _acquire(self):
        await self._sem.acquire()
        conn = self._pool.pop()
        try:
            yield conn
        finally:
            if conn.in_transaction:
                with contextlib.suppress(Exception):
                    await conn.rollback()
            self._pool.append(conn)
            self._sem.release()

    async def close(self) -> None:
        for conn in self._pool:
            await conn.close()

    async def enqueue(self, *, queue, type, payload=b"", priority=0,
                      max_attempts=1, delay_ms=0, idempotency_key="", now_ms) -> tuple[Job, bool]:
        if max_attempts < 1:
            max_attempts = 1
        job = Job(
            id=str(ULID()), queue=queue, type=type, payload=payload,
            priority=priority, state=State.READY, run_at=now_ms + delay_ms,
            attempts=0, max_attempts=max_attempts,
            lease_expires_at=None, leased_by="",
            idempotency_key=idempotency_key or None, last_error="",
            created_at=now_ms, updated_at=now_ms,
        )
        async with self._acquire() as conn:
            try:
                await conn.execute(
                    "INSERT INTO jobs (id, queue, type, payload, priority, state, "
                    "run_at, attempts, max_attempts, idempotency_key, created_at, "
                    "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (job.id, job.queue, job.type, job.payload, job.priority,
                     job.state, job.run_at, job.attempts, job.max_attempts,
                     job.idempotency_key, job.created_at, job.updated_at),
                )
                await conn.commit()
                return job, True
            except aiosqlite.IntegrityError:
                await conn.rollback()
                if not idempotency_key:
                    raise
                cur = await conn.execute(
                    _SELECT_COLUMNS + " WHERE queue=? AND idempotency_key=?",
                    (queue, idempotency_key),
                )
                row = await cur.fetchone()
                return _scan(row), False

    async def claim(self, *, queues: list[str], worker_id: str, lease_ms: int, now_ms: int) -> Job | None:
        if not queues:
            return None
        placeholders = ",".join("?" for _ in queues)
        sql = (
            "UPDATE jobs SET state='leased', leased_by=?, lease_expires_at=?, "
            "attempts=attempts+1, updated_at=? "
            "WHERE id = ("
            "  SELECT id FROM jobs"
            "  WHERE state='ready' AND run_at <= ? AND queue IN (" + placeholders + ")"
            "  ORDER BY priority DESC, run_at ASC LIMIT 1"
            ") "
            "RETURNING id, queue, type, payload, priority, state, run_at, attempts, "
            "max_attempts, lease_expires_at, leased_by, idempotency_key, last_error, "
            "created_at, updated_at"
        )
        args = [worker_id, now_ms + lease_ms, now_ms, now_ms, *queues]
        async with self._acquire() as conn:
            cur = await conn.execute(sql, args)
            row = await cur.fetchone()
            await conn.commit()
        if row is None:
            return None
        return _scan(row)

    async def _get(self, id: str) -> Job | None:
        async with self._acquire() as conn:
            cur = await conn.execute(_SELECT_COLUMNS + " WHERE id=?", (id,))
            row = await cur.fetchone()
        return _scan(row) if row else None

    async def ack(self, id: str, now_ms: int) -> None:
        async with self._acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET state='done', lease_expires_at=NULL, leased_by='', "
                "updated_at=? WHERE id=? AND state='leased'",
                (now_ms, id),
            )
            await conn.commit()

    async def nack(self, id: str, error: str, now_ms: int) -> None:
        job = await self._get(id)
        if job is None or job.state != State.LEASED:
            return
        async with self._acquire() as conn:
            if job.attempts >= job.max_attempts:
                await conn.execute(
                    "UPDATE jobs SET state='dead', last_error=?, lease_expires_at=NULL, "
                    "leased_by='', updated_at=? WHERE id=? AND state='leased'",
                    (error, now_ms, id),
                )
            else:
                run_at = now_ms + self.backoff(job.attempts)
                await conn.execute(
                    "UPDATE jobs SET state='ready', run_at=?, last_error=?, "
                    "lease_expires_at=NULL, leased_by='', updated_at=? "
                    "WHERE id=? AND state='leased'",
                    (run_at, error, now_ms, id),
                )
            await conn.commit()

    async def heartbeat(self, id: str, lease_ms: int, now_ms: int) -> int:
        exp = now_ms + lease_ms
        async with self._acquire() as conn:
            cur = await conn.execute(
                "UPDATE jobs SET lease_expires_at=?, updated_at=? "
                "WHERE id=? AND state='leased'",
                (exp, now_ms, id),
            )
            await conn.commit()
            if cur.rowcount == 0:
                raise NotLeasedError(id)
        return exp

    async def reap(self, now_ms: int) -> tuple[int, int]:
        reclaimed = dead = 0
        async with self._acquire() as conn:
            cur = await conn.execute(
                "SELECT id, attempts, max_attempts FROM jobs "
                "WHERE state='leased' AND lease_expires_at < ?",
                (now_ms,),
            )
            expired = await cur.fetchall()
            for jid, attempts, max_attempts in expired:
                if attempts < max_attempts:
                    run_at = now_ms + self.backoff(attempts)
                    upd = await conn.execute(
                        "UPDATE jobs SET state='ready', run_at=?, lease_expires_at=NULL, "
                        "leased_by='', last_error='lease expired', updated_at=? "
                        "WHERE id=? AND state='leased' AND lease_expires_at < ?",
                        (run_at, now_ms, jid, now_ms),
                    )
                    if upd.rowcount > 0:
                        reclaimed += 1
                else:
                    upd = await conn.execute(
                        "UPDATE jobs SET state='dead', lease_expires_at=NULL, "
                        "leased_by='', last_error='lease expired', updated_at=? "
                        "WHERE id=? AND state='leased' AND lease_expires_at < ?",
                        (now_ms, jid, now_ms),
                    )
                    if upd.rowcount > 0:
                        dead += 1
            await conn.commit()
        return reclaimed, dead

    async def _get_all(self) -> list[Job]:
        async with self._acquire() as conn:
            cur = await conn.execute(_SELECT_COLUMNS + " ORDER BY created_at")
            rows = await cur.fetchall()
        return [_scan(r) for r in rows]

    async def stats(self, queue: str = "") -> dict[str, int]:
        async with self._acquire() as conn:
            if queue:
                cur = await conn.execute(
                    "SELECT state, COUNT(*) FROM jobs WHERE queue=? GROUP BY state",
                    (queue,),
                )
            else:
                cur = await conn.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")
            rows = await cur.fetchall()
        return {state: n for state, n in rows}

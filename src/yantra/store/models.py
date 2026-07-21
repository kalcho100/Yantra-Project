"""Core store types: job states and the Job record."""
from __future__ import annotations

from dataclasses import dataclass


class State:
    READY = "ready"
    LEASED = "leased"
    DONE = "done"
    DEAD = "dead"


@dataclass
class Job:
    id: str
    queue: str
    type: str
    payload: bytes
    priority: int
    state: str
    run_at: int
    attempts: int
    max_attempts: int
    lease_expires_at: int | None
    leased_by: str
    idempotency_key: str | None
    last_error: str
    created_at: int
    updated_at: int

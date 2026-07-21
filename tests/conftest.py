import pytest


@pytest.fixture
def fixed_clock():
    """A mutable epoch-millis clock for deterministic store tests."""
    state = {"now": 1_000_000}

    def now() -> int:
        return state["now"]

    now.state = state  # tests advance via now.state["now"] += delta
    return now

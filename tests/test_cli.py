import pytest

from yantra.cmd.scheduler import parse_duration


@pytest.mark.parametrize("s,ms", [
    ("30s", 30000),
    ("1s", 1000),
    ("500ms", 500),
    ("2m", 120000),
    ("5", 5000),
])
def test_parse_duration(s, ms):
    assert parse_duration(s) == ms

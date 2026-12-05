"""Unit tests for the 32-bit window arithmetic."""

from __future__ import annotations

import pytest

from app.window import (
    MODULUS,
    canonical_content,
    seq_at_position,
    window_end_exclusive,
    window_position,
)


@pytest.mark.parametrize(
    "seq,start,expected,want",
    [
        (100, 100, 10, 0),
        (109, 100, 10, 9),
        (110, 100, 10, None),
        (99, 100, 10, None),  # just before the window
        # Wrap: window starts near the top and continues past 2**32.
        (MODULUS - 2, MODULUS - 2, 5, 0),
        (MODULUS - 1, MODULUS - 2, 5, 1),
        (0, MODULUS - 2, 5, 2),
        (1, MODULUS - 2, 5, 3),
        (2, MODULUS - 2, 5, 4),
        (3, MODULUS - 2, 5, None),
        # Forward distance from start to 0 is 2**31 + 1 here, so it lies
        # outside a window shorter than that.
        (0, (1 << 31) - 1, (1 << 31) - 2, None),
    ],
)
def test_window_position(seq: int, start: int, expected: int, want: int | None) -> None:
    assert window_position(seq, start, expected) == want


def test_position_round_trip_across_wrap() -> None:
    start = MODULUS - 3
    for position in range(6):
        seq = seq_at_position(start, position)
        assert window_position(seq, start, 6) == position


def test_end_exclusive_wraps() -> None:
    assert window_end_exclusive(MODULUS - 2, 5) == 3
    assert window_end_exclusive(10, 5) == 15


def test_canonical_content_is_order_insensitive() -> None:
    assert canonical_content({"a": 1, "b": 2}) == canonical_content({"b": 2, "a": 1})
    assert canonical_content({"a": 1}) != canonical_content({"a": 2})


def test_canonical_content_rejects_nan() -> None:
    with pytest.raises(ValueError):
        canonical_content({"x": float("nan")})

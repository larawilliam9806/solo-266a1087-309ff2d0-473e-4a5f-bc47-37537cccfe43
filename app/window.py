"""32-bit sequence-space helpers for IPFIX audit windows.

An audit window is a contiguous arc of the 32-bit sequence space:

    [start_seq, start_seq + expected_records)   (modulo 2**32)

``expected_records`` is constrained to be strictly smaller than ``2**31``.
That guarantee makes the mapping from an absolute 32-bit sequence number
to a window-relative position unambiguous: the forward distance
``(seq - start_seq) mod 2**32`` is smaller than half the sequence space,
so a sequence number belongs to the window if and only if that distance is
below ``expected_records``.
"""

from __future__ import annotations

import json
from typing import Any

MODULUS = 1 << 32
MAX_EXPECTED = 1 << 31  # exclusive upper bound for expected_records

MASK32 = MODULUS - 1


def validate_expected(expected_records: int) -> None:
    """Raise ValueError unless 0 < expected_records < 2**31."""
    if not (0 < expected_records < MAX_EXPECTED):
        raise ValueError(
            "expected_records must satisfy 0 < expected_records < 2**31"
        )


def wrap_seq(seq: int) -> int:
    """Normalise an integer to the 32-bit sequence space."""
    return seq & MASK32


def window_position(seq: int, start_seq: int, expected_records: int) -> int | None:
    """Return the position of ``seq`` inside the window, or ``None``.

    The position is ``(seq - start_seq) mod 2**32``.  Records whose position
    falls outside ``[0, expected_records)`` are not part of this window.
    """
    position = (seq - start_seq) % MODULUS
    if position < expected_records:
        return position
    return None


def seq_at_position(start_seq: int, position: int) -> int:
    """Inverse of :func:`window_position` for an in-window position."""
    return (start_seq + position) % MODULUS


def window_end_exclusive(start_seq: int, expected_records: int) -> int:
    """Absolute 32-bit sequence number one past the last window record."""
    return (start_seq + expected_records) % MODULUS


def canonical_content(record: Any) -> str:
    """Canonical serialisation used for content-equality decisions.

    Two records are considered the same content when their canonical JSON
    forms match.  Keys are sorted, whitespace is removed and Unicode is kept
    verbatim.  ``NaN``/``Infinity`` are rejected because they are not valid
    JSON data interchange values.
    """
    return json.dumps(
        record,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )

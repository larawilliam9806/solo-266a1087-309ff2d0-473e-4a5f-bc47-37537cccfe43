"""Engine-level tests for reconciliation semantics."""

from __future__ import annotations

import pytest

from app.store import (
    BACKUP,
    PRIMARY,
    Reconciler,
    RecordOutsideWindow,
    WindowMismatch,
)
from app.window import MODULUS

SESSION = "sess-1"
DOMAIN = 42
START = 1000
N = 5


@pytest.fixture()
def rec(tmp_path):
    r = Reconciler(str(tmp_path / "recon.db"))
    r.connect()
    yield r
    r.close()


def packet(start: int, first_seq: int, records: list[dict], n: int = N) -> dict:
    return {
        "window": {"start_seq": start, "expected_records": n},
        "first_seq": first_seq % MODULUS,
        "records": records,
    }


def make_records(prefix: str, count: int) -> list[dict]:
    return [{"flow": f"{prefix}-{i}"} for i in range(count)]


def test_primary_direct_archive(rec: Reconciler) -> None:
    stats = rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("p", N))],
        PRIMARY,
    )
    assert stats.packets_scanned == 1
    assert stats.records_scanned == N
    assert stats.records_archived == N
    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == N
    assert result["gaps"] == []
    assert result["summary"]["gap_records"] == 0


def test_backup_waits_for_backfill(rec: Reconciler) -> None:
    stats = rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("b", N))],
        BACKUP,
    )
    assert stats.records_stored == N
    assert stats.records_archived == 0
    result = rec.query(SESSION, DOMAIN)
    assert result["archived_records"] == []
    assert result["gaps"][0]["position_count"] == N

    bf = rec.backfill(SESSION, DOMAIN)
    assert bf.packets_scanned == 1
    assert bf.records_archived == N
    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == N
    assert all(r["source"] == "backfill" for r in result["archived_records"])
    assert result["gaps"] == []


def test_backfill_only_fills_missing_primary(rec: Reconciler) -> None:
    # Primary supplies positions 0..2, backup covers 0..4.
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("same", 3))],
        PRIMARY,
    )
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("same", N))],
        BACKUP,
    )
    bf = rec.backfill(SESSION, DOMAIN)
    assert bf.records_skipped_primary_present == 3
    assert bf.records_archived == N - 3
    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == N
    sources = {r["position"]: r["source"] for r in result["archived_records"]}
    assert sources[0] == "primary"
    assert sources[4] == "backfill"


def test_backfill_retry_does_not_increment(rec: Reconciler) -> None:
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("b", N))],
        BACKUP,
    )
    first = rec.backfill(SESSION, DOMAIN)
    assert first.records_archived == N
    second = rec.backfill(SESSION, DOMAIN)
    assert second.records_archived == 0
    assert second.records_already_archived == N
    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == N


def test_duplicate_primary_submission_is_idempotent(rec: Reconciler) -> None:
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("p", N))],
        PRIMARY,
    )
    again = rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("p", N))],
        PRIMARY,
    )
    assert again.records_archived == 0
    assert again.records_duplicate == N
    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == N
    assert result["conflicts"] == []


def test_late_primary_conflict_after_archive(rec: Reconciler) -> None:
    # Backup is backfilled first, then primary later contradicts it.
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("b", N))],
        BACKUP,
    )
    rec.backfill(SESSION, DOMAIN)
    conflict = [{"flow": "b-0"}, {"flow": "DIFFERENT"}, *make_records("b", N)[2:]]
    stats = rec.submit(
        SESSION, DOMAIN, [packet(START, START, conflict)], PRIMARY
    )
    assert stats.conflicts_detected == 1

    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == N - 1
    assert len(result["conflicts"]) == 1
    c = result["conflicts"][0]
    assert c["position"] == 1
    assert len(c["contents"]) == 2
    # Even though a record was already archived here, it is excluded from
    # the clean set and reported as a conflict.
    assert result["summary"]["conflict_records"] == 1
    assert result["summary"]["archived_records"] == N - 1
    # A conflicted position is not an open gap.
    gap_positions = [
        p
        for g in result["gaps"]
        for p in range(g["start_position"], g["end_position_exclusive"])
    ]
    assert 1 not in gap_positions


def test_conflict_prevents_backfill(rec: Reconciler) -> None:
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("a", N))],
        BACKUP,
    )
    conflicting = [{"flow": "b-0"}, *make_records("a", N)[1:]]
    rec.submit(
        SESSION, DOMAIN, [packet(START, START, conflicting)], BACKUP
    )
    bf = rec.backfill(SESSION, DOMAIN)
    # Position 0 is inconsistent and appears in both stored packets, so the
    # skipped counter (records scanned) is 2 while the unique conflict count
    # is 1.
    assert bf.records_skipped_inconsistent == 2
    assert bf.conflicts_detected == 1
    # Only the consistent positions get archived.
    assert bf.records_archived == N - 1
    result = rec.query(SESSION, DOMAIN)
    assert len(result["conflicts"]) == 1
    assert len(result["archived_records"]) == N - 1


def test_wrap_around_window_positions(rec: Reconciler) -> None:
    start = MODULUS - 2
    # Packet starts at MODULUS - 2 across 5 records: wraps through 0.
    rec.submit(
        SESSION, DOMAIN,
        [packet(start, start, make_records("w", 5), n=5)],
        PRIMARY,
    )
    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == 5
    positions = [r["position"] for r in result["archived_records"]]
    seqs = [r["seq"] for r in result["archived_records"]]
    assert positions == [0, 1, 2, 3, 4]
    assert seqs == [MODULUS - 2, MODULUS - 1, 0, 1, 2]
    assert result["windows"][0]["end_seq_exclusive"] == 3


def test_wrap_around_dedup_across_wrap(rec: Reconciler) -> None:
    start = MODULUS - 2
    rec.submit(
        SESSION, DOMAIN,
        [packet(start, start, make_records("w", 5), n=5)],
        PRIMARY,
    )
    # Re-submit the same logical packet split so that it starts pre-wrap
    # and the second half starts at zero.
    rec.submit(
        SESSION, DOMAIN,
        [packet(start, start, make_records("w", 2), n=5)],
        PRIMARY,
    )
    stats = rec.submit(
        SESSION, DOMAIN,
        [packet(start, 0, [{"flow": f"w-{i}"} for i in (2, 3, 4)], n=5)],
        PRIMARY,
    )
    assert stats.records_duplicate == 3
    result = rec.query(SESSION, DOMAIN)
    assert len(result["archived_records"]) == 5
    assert result["conflicts"] == []


def test_packet_partially_outside_window_rejected(rec: Reconciler) -> None:
    with pytest.raises(RecordOutsideWindow):
        rec.submit(
            SESSION, DOMAIN,
            [packet(START, START + 3, make_records("p", 5), n=5)],
            PRIMARY,
        )
    # A rejected submission must not have registered the window.
    with pytest.raises(Exception):
        rec.query(SESSION, DOMAIN, START)


def test_window_mismatch_rejected(rec: Reconciler) -> None:
    rec.submit(
        SESSION, DOMAIN, [packet(START, START, make_records("p", N))], PRIMARY
    )
    with pytest.raises(WindowMismatch):
        rec.submit(
            SESSION, DOMAIN,
            [packet(START, START, make_records("p", N), n=N + 1)],
            PRIMARY,
        )


def test_gaps_reported_as_intervals(rec: Reconciler) -> None:
    # Expected 10 records, primary supplies 0,1 and 5,6.
    p1 = {"window": {"start_seq": START, "expected_records": 10},
          "first_seq": START, "records": make_records("p", 2)}
    p2 = {"window": {"start_seq": START, "expected_records": 10},
          "first_seq": START + 5, "records": make_records("q", 2)}
    rec.submit(SESSION, DOMAIN, [p1, p2], PRIMARY)
    result = rec.query(SESSION, DOMAIN)
    gap_positions = [
        p
        for g in result["gaps"]
        for p in range(g["start_position"], g["end_position_exclusive"])
    ]
    assert gap_positions == [2, 3, 4, 7, 8, 9]
    assert [g["position_count"] for g in result["gaps"]] == [3, 3]


def test_gap_wraps_sequence(rec: Reconciler) -> None:
    start = MODULUS - 2
    p1 = {"window": {"start_seq": start, "expected_records": 5},
          "first_seq": start, "records": make_records("p", 2)}
    rec.submit(SESSION, DOMAIN, [p1], PRIMARY)
    result = rec.query(SESSION, DOMAIN)
    assert len(result["gaps"]) == 1
    gap = result["gaps"][0]
    assert gap["start_position"] == 2
    assert gap["start_seq"] == 0  # (MODULUS - 2) + 2 wraps to 0
    assert gap["end_seq_exclusive"] == 3


def test_backfill_reports_packets_scanned(rec: Reconciler) -> None:
    for offset in (0, 2):
        rec.submit(
            SESSION, DOMAIN,
            [{"window": {"start_seq": START, "expected_records": N},
              "first_seq": START + offset,
              "records": make_records(f"b{offset}", N - 2)}],
            BACKUP,
        )
    # Deduplicated packet storage keeps two distinct packets.
    bf = rec.backfill(SESSION, DOMAIN)
    assert bf.packets_scanned == 2


def test_backfill_scoped_to_one_window(rec: Reconciler) -> None:
    rec.submit(
        SESSION, DOMAIN, [packet(START, START, make_records("a", 2))], BACKUP
    )
    rec.submit(
        SESSION, DOMAIN,
        [packet(START + 100, START + 100, make_records("b", 2))], BACKUP,
    )
    bf = rec.backfill(SESSION, DOMAIN, window_start_seq=START)
    assert bf.packets_scanned == 1
    result_all = rec.query(SESSION, DOMAIN)
    assert len(result_all["archived_records"]) == 2


def test_observation_domains_are_isolated(rec: Reconciler) -> None:
    rec.submit(
        "s", 1, [packet(START, START, make_records("a", 2))], PRIMARY
    )
    other = rec.query("s", 2)
    assert other["windows"] == []
    assert rec.query("s", 1)["summary"]["archived_records"] == 2


def test_content_key_order_is_equal(rec: Reconciler) -> None:
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, [{"a": 1, "b": 2}, {"x": 1}], n=2)],
        PRIMARY,
    )
    stats = rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, [{"b": 2, "a": 1}, {"x": 1}], n=2)],
        PRIMARY,
    )
    assert stats.records_duplicate == 2
    assert rec.query(SESSION, DOMAIN)["conflicts"] == []


def test_conflict_when_backup_disagrees_after_primary_archive(
    rec: Reconciler,
) -> None:
    """Primary archives first, later backup disagrees: still a conflict."""
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("p", N))],
        PRIMARY,
    )
    conflicting = [{"flow": "OTHER"}, *make_records("p", N)[1:]]
    rec.submit(
        SESSION, DOMAIN, [packet(START, START, conflicting)], BACKUP
    )
    result = rec.query(SESSION, DOMAIN)
    assert len(result["conflicts"]) == 1
    # The original primary record stays archived but is excluded from the
    # clean set because that position is now conflicted.
    assert result["archived_records"] == [] or all(
        a["position"] != 0 for a in result["archived_records"]
    )
    assert result["conflicts"][0]["archived_source"] == "primary"
    assert result["conflicts"][0]["archived_content"] == {"flow": "p-0"}


def test_backfill_skips_conflict_before_archive(rec: Reconciler) -> None:
    """Primary and backup disagree while neither archived: no backfill."""
    # Primary packet is submitted but then a backup packet with a
    # different record arrives first at position 0; the primary still
    # archives its own content.
    conflicting = [{"flow": "X"}, *make_records("p", N)[1:]]
    rec.submit(SESSION, DOMAIN, [packet(START, START, conflicting)], PRIMARY)
    rec.submit(
        SESSION, DOMAIN,
        [packet(START, START, make_records("p", N))],
        BACKUP,
    )
    bf = rec.backfill(SESSION, DOMAIN)
    # Archive was already complete, so nothing is written.
    assert bf.records_archived == 0
    result = rec.query(SESSION, DOMAIN)
    assert len(result["conflicts"]) == 1


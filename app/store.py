"""Persistent reconciliation engine.

State is kept per ``(session_id, observation_domain_id, window_start_seq)``.
A window is a fixed arc of the 32-bit sequence space.  Every record
observation is keyed by its *position* inside the window, which is the
wrap-safe offset ``(seq - start_seq) mod 2**32``.  Re-deliveries therefore
collapse onto the same position regardless of where the 32-bit counter
wrapped.

Sources
-------
``primary``  Records are archived immediately upon submission.
``backup``   Records are only stored as pending observations.  They enter the
            archive exclusively through an NMS-initiated backfill.

Conflict rule
-------------
A position is in conflict as soon as its observations carry more than one
distinct canonical content, no matter which source contributed them and no
matter whether a record was already archived there.  Conflicts are reported
by the query and are excluded from the "clean archived" set.  The archive
keeps the first content it wrote; it is never rewritten by a later,
different observation.

Backfill rule
-------------
Backfill writes a record only when the position is still absent from the
archive (i.e. primary never recorded it) and the observations for that
position are unambiguous.  It writes the original observed content exactly
once, so repeating a backfill adds no records.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

from .window import (
    MODULUS,
    canonical_content,
    seq_at_position,
    validate_expected,
    window_end_exclusive,
    window_position,
)

PRIMARY = "primary"
BACKUP = "backup"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS windows (
    session_id       TEXT    NOT NULL,
    domain_id        INTEGER NOT NULL,
    start_seq        INTEGER NOT NULL,
    expected_records INTEGER NOT NULL,
    PRIMARY KEY (session_id, domain_id, start_seq)
);

CREATE TABLE IF NOT EXISTS observations (
    session_id TEXT    NOT NULL,
    domain_id  INTEGER NOT NULL,
    start_seq  INTEGER NOT NULL,
    position   INTEGER NOT NULL,
    source     TEXT    NOT NULL CHECK (source IN ('primary', 'backup')),
    content    TEXT    NOT NULL,
    PRIMARY KEY (session_id, domain_id, start_seq, position, source, content)
);

CREATE TABLE IF NOT EXISTS archive (
    session_id TEXT    NOT NULL,
    domain_id  INTEGER NOT NULL,
    start_seq  INTEGER NOT NULL,
    position   INTEGER NOT NULL,
    content    TEXT    NOT NULL,
    source     TEXT    NOT NULL CHECK (source IN ('primary', 'backfill')),
    PRIMARY KEY (session_id, domain_id, start_seq, position)
);

CREATE TABLE IF NOT EXISTS backup_packets (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id   TEXT    NOT NULL,
    domain_id    INTEGER NOT NULL,
    start_seq    INTEGER NOT NULL,
    first_seq    INTEGER NOT NULL,
    packet_key   TEXT    NOT NULL,
    records_json TEXT    NOT NULL,
    UNIQUE (session_id, domain_id, start_seq, packet_key)
);

CREATE INDEX IF NOT EXISTS idx_backup_packets_lookup
    ON backup_packets (session_id, domain_id, start_seq);
"""


class WindowMismatch(Exception):
    """The window is already registered with a different expected count."""

    def __init__(self, start_seq: int, existing: int, incoming: int):
        self.start_seq = start_seq
        self.existing = existing
        self.incoming = incoming
        super().__init__(
            f"window start_seq={start_seq} already registered with "
            f"expected_records={existing}, got {incoming}"
        )


class RecordOutsideWindow(Exception):
    """A packet record falls outside the declared window."""

    def __init__(self, position: int, expected: int):
        self.position = position
        self.expected = expected
        super().__init__(
            f"record position {position} is outside window of "
            f"{expected} records"
        )


class WindowNotFound(Exception):
    """The requested window has not been registered yet."""

    def __init__(self, start_seq: int):
        self.start_seq = start_seq
        super().__init__(f"window start_seq={start_seq} not found")


@dataclass
class SubmitStats:
    packets_scanned: int = 0
    records_scanned: int = 0
    records_archived: int = 0
    records_stored: int = 0
    records_duplicate: int = 0
    conflicts_detected: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "packets_scanned": self.packets_scanned,
            "records_scanned": self.records_scanned,
            "records_archived": self.records_archived,
            "records_stored": self.records_stored,
            "records_duplicate": self.records_duplicate,
            "conflicts_detected": self.conflicts_detected,
        }


@dataclass
class BackfillStats:
    packets_scanned: int = 0
    records_scanned: int = 0
    records_archived: int = 0
    records_already_archived: int = 0
    records_skipped_primary_present: int = 0
    records_skipped_inconsistent: int = 0
    conflicts_detected: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "packets_scanned": self.packets_scanned,
            "records_scanned": self.records_scanned,
            "records_archived": self.records_archived,
            "records_already_archived": self.records_already_archived,
            "records_skipped_primary_present": self.records_skipped_primary_present,
            "records_skipped_inconsistent": self.records_skipped_inconsistent,
            "conflicts_detected": self.conflicts_detected,
        }


class Reconciler:
    """Thread-safe facade over the SQLite reconciliation state."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None

    # ------------------------------------------------------------------ lifecycle
    def connect(self) -> None:
        with self._lock:
            if self._conn is not None:
                return
            if self.db_path != ":memory:":
                Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(self.db_path, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.executescript(_SCHEMA)
            conn.commit()
            self._conn = conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("Reconciler is not connected")
        return self._conn

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            try:
                yield self.conn
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

    # ------------------------------------------------------------------ windows
    def _register_window(
        self, conn: sqlite3.Connection, session_id: str, domain_id: int,
        start_seq: int, expected_records: int,
    ) -> None:
        validate_expected(expected_records)
        row = conn.execute(
            "SELECT expected_records FROM windows "
            "WHERE session_id=? AND domain_id=? AND start_seq=?",
            (session_id, domain_id, start_seq),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO windows (session_id, domain_id, start_seq, "
                "expected_records) VALUES (?, ?, ?, ?)",
                (session_id, domain_id, start_seq, expected_records),
            )
        elif row["expected_records"] != expected_records:
            raise WindowMismatch(
                start_seq, row["expected_records"], expected_records
            )

    @staticmethod
    def _packet_positions(
        packet: dict[str, Any],
    ) -> list[tuple[int, int, str]]:
        """Return ``(position, seq, canonical_content)`` per packet record."""
        window = packet["window"]
        start_seq = window["start_seq"]
        expected = window["expected_records"]
        first_seq = packet["first_seq"]
        positions: list[tuple[int, int, str]] = []
        for offset, record in enumerate(packet["records"]):
            seq = (first_seq + offset) % MODULUS
            position = window_position(seq, start_seq, expected)
            if position is None:
                raise RecordOutsideWindow(
                    (seq - start_seq) % MODULUS, expected
                )
            positions.append((position, seq, canonical_content(record)))
        return positions

    # ------------------------------------------------------------------ submission
    def submit(
        self,
        session_id: str,
        domain_id: int,
        packets: list[dict[str, Any]],
        source: str,
    ) -> SubmitStats:
        if source not in (PRIMARY, BACKUP):
            raise ValueError(f"unknown source {source!r}")

        stats = SubmitStats(
            packets_scanned=len(packets),
            records_scanned=sum(len(p["records"]) for p in packets),
        )

        with self._transaction() as conn:
            # Validate and register every window first so a bad packet
            # cannot leave partially applied state.
            validated: list[tuple[dict[str, Any], list[tuple[int, int, str]]]] = []
            for packet in packets:
                window = packet["window"]
                self._register_window(
                    conn,
                    session_id,
                    domain_id,
                    window["start_seq"],
                    window["expected_records"],
                )
                validated.append(
                    (packet, self._packet_positions(packet))
                )

            newly_conflicted: set[tuple[int, int]] = set()

            for packet, positions in validated:
                start_seq = packet["window"]["start_seq"]
                for position, _seq, content in positions:
                    obs_new = self._observe(
                        conn, session_id, domain_id, start_seq,
                        position, source, content,
                    )
                    distinct = self._distinct_content_count(
                        conn, session_id, domain_id, start_seq, position
                    )
                    if obs_new and distinct >= 2:
                        key = (start_seq, position)
                        if key not in newly_conflicted:
                            newly_conflicted.add(key)
                            stats.conflicts_detected += 1

                    if source == PRIMARY:
                        archived_now, already_archived = self._archive_primary(
                            conn, session_id, domain_id, start_seq,
                            position, content,
                        )
                        if archived_now:
                            stats.records_archived += 1
                        elif already_archived:
                            stats.records_duplicate += 1
                        # A different-content re-delivery at an archived
                        # position is reported through conflicts, not as a
                        # duplicate.
                    else:
                        if obs_new:
                            stats.records_stored += 1
                        else:
                            stats.records_duplicate += 1

            if source == BACKUP:
                for packet in packets:
                    self._store_packet(
                        conn, session_id, domain_id, packet
                    )

        return stats

    def _observe(
        self, conn: sqlite3.Connection, session_id: str, domain_id: int,
        start_seq: int, position: int, source: str, content: str,
    ) -> bool:
        cursor = conn.execute(
            "INSERT OR IGNORE INTO observations "
            "(session_id, domain_id, start_seq, position, source, content) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (session_id, domain_id, start_seq, position, source, content),
        )
        return cursor.rowcount == 1

    def _distinct_content_count(
        self, conn: sqlite3.Connection, session_id: str, domain_id: int,
        start_seq: int, position: int,
    ) -> int:
        row = conn.execute(
            "SELECT COUNT(DISTINCT content) AS n FROM observations "
            "WHERE session_id=? AND domain_id=? AND start_seq=? AND position=?",
            (session_id, domain_id, start_seq, position),
        ).fetchone()
        return int(row["n"])

    def _archive_primary(
        self, conn: sqlite3.Connection, session_id: str, domain_id: int,
        start_seq: int, position: int, content: str,
    ) -> tuple[bool, bool]:
        """Archive a primary record.

        Returns ``(archived_now, already_archived_with_same_content)``.
        A record with different content at an already-archived position is
        neither archived nor counted as a duplicate; it surfaces via the
        conflict list.
        """
        row = conn.execute(
            "SELECT content, source FROM archive "
            "WHERE session_id=? AND domain_id=? AND start_seq=? AND position=?",
            (session_id, domain_id, start_seq, position),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO archive "
                "(session_id, domain_id, start_seq, position, content, source) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (session_id, domain_id, start_seq, position, content, PRIMARY),
            )
            return True, False
        if row["content"] == content:
            # Same content already archived (by primary or backfill).  The
            # archive keeps the source of whichever channel actually wrote
            # it; primary confirming a backfilled record changes nothing.
            return False, True
        # Different content while a record is already archived: the position
        # is a conflict.  The originally archived content is retained.
        return False, False

    def _store_packet(
        self, conn: sqlite3.Connection, session_id: str, domain_id: int,
        packet: dict[str, Any],
    ) -> None:
        window = packet["window"]
        records = packet["records"]
        packet_key = canonical_content(
            {"first_seq": packet["first_seq"], "records": records}
        )
        conn.execute(
            "INSERT OR IGNORE INTO backup_packets "
            "(session_id, domain_id, start_seq, first_seq, packet_key, "
            "records_json) VALUES (?, ?, ?, ?, ?, ?)",
            (
                session_id,
                domain_id,
                window["start_seq"],
                packet["first_seq"],
                packet_key,
                canonical_content(records),
            ),
        )

    # ------------------------------------------------------------------ backfill
    def backfill(
        self,
        session_id: str,
        domain_id: int,
        window_start_seq: int | None = None,
    ) -> BackfillStats:
        stats = BackfillStats()
        with self._transaction() as conn:
            if window_start_seq is not None:
                exists = conn.execute(
                    "SELECT 1 FROM windows WHERE session_id=? AND domain_id=? "
                    "AND start_seq=?",
                    (session_id, domain_id, window_start_seq),
                ).fetchone()
                if exists is None:
                    raise WindowNotFound(window_start_seq)

            sql = (
                "SELECT start_seq, first_seq, records_json FROM backup_packets "
                "WHERE session_id=? AND domain_id=?"
            )
            params: tuple[Any, ...] = (session_id, domain_id)
            if window_start_seq is not None:
                sql += " AND start_seq=?"
                params += (window_start_seq,)
            sql += " ORDER BY id"
            rows = conn.execute(sql, params).fetchall()

            conflicted_positions: set[tuple[int, int]] = set()
            for row in rows:
                stats.packets_scanned += 1
                start_seq = int(row["start_seq"])
                first_seq = int(row["first_seq"])
                records = json.loads(row["records_json"])
                expected_row = conn.execute(
                    "SELECT expected_records FROM windows "
                    "WHERE session_id=? AND domain_id=? AND start_seq=?",
                    (session_id, domain_id, start_seq),
                ).fetchone()
                expected = int(expected_row["expected_records"])

                for offset, record in enumerate(records):
                    seq = (first_seq + offset) % MODULUS
                    position = window_position(seq, start_seq, expected)
                    if position is None:
                        # Stored packets were validated on submission, so this
                        # should be unreachable; skip defensively.
                        continue
                    stats.records_scanned += 1
                    content = canonical_content(record)
                    outcome = self._backfill_record(
                        conn, session_id, domain_id, start_seq,
                        position, content,
                    )
                    if outcome == "archived":
                        stats.records_archived += 1
                    elif outcome == "primary_present":
                        stats.records_skipped_primary_present += 1
                    elif outcome == "already_archived":
                        stats.records_already_archived += 1
                    elif outcome == "inconsistent":
                        stats.records_skipped_inconsistent += 1
                        conflicted_positions.add((start_seq, position))
                    elif outcome == "conflicted":
                        conflicted_positions.add((start_seq, position))
            stats.conflicts_detected = len(conflicted_positions)
        return stats

    def _backfill_record(
        self, conn: sqlite3.Connection, session_id: str, domain_id: int,
        start_seq: int, position: int, content: str,
    ) -> str:
        """Attempt to backfill one position; return an outcome tag."""
        distinct = self._distinct_content_count(
            conn, session_id, domain_id, start_seq, position
        )

        arch = conn.execute(
            "SELECT content, source FROM archive "
            "WHERE session_id=? AND domain_id=? AND start_seq=? AND position=?",
            (session_id, domain_id, start_seq, position),
        ).fetchone()

        if arch is not None:
            if arch["source"] == PRIMARY:
                return "primary_present"
            if distinct >= 2:
                # A backfilled position may later become inconsistent; the
                # query reports it from the observation set.
                return "conflicted"
            return "already_archived"

        # Still missing from primary.  Backfill only the original record and
        # only when the backup content is unambiguous.
        if distinct >= 2:
            return "inconsistent"

        conn.execute(
            "INSERT OR IGNORE INTO archive "
            "(session_id, domain_id, start_seq, position, content, source) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (session_id, domain_id, start_seq, position, content, "backfill"),
        )
        return "archived"

    # ------------------------------------------------------------------ query
    def query(
        self,
        session_id: str,
        domain_id: int,
        window_start_seq: int | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            conn = self.conn
            sql = (
                "SELECT start_seq, expected_records FROM windows "
                "WHERE session_id=? AND domain_id=?"
            )
            params: tuple[Any, ...] = (session_id, domain_id)
            if window_start_seq is not None:
                sql += " AND start_seq=?"
                params += (window_start_seq,)
            sql += " ORDER BY start_seq"
            windows = conn.execute(sql, params).fetchall()
            if window_start_seq is not None and not windows:
                raise WindowNotFound(window_start_seq)

            archived: list[dict[str, Any]] = []
            conflicts: list[dict[str, Any]] = []
            gaps: list[dict[str, Any]] = []
            summary_archived = 0
            summary_conflict = 0
            summary_gap = 0
            summary_pending = 0

            for w in windows:
                start_seq = int(w["start_seq"])
                expected = int(w["expected_records"])

                obs_rows = conn.execute(
                    "SELECT position, source, content FROM observations "
                    "WHERE session_id=? AND domain_id=? AND start_seq=?",
                    (session_id, domain_id, start_seq),
                ).fetchall()
                arch_rows = conn.execute(
                    "SELECT position, content, source FROM archive "
                    "WHERE session_id=? AND domain_id=? AND start_seq=?",
                    (session_id, domain_id, start_seq),
                ).fetchall()

                by_position: dict[int, dict[str, set[str]]] = {}
                for row in obs_rows:
                    entry = by_position.setdefault(
                        int(row["position"]), {}
                    )
                    entry.setdefault(row["content"], set()).add(row["source"])

                arch_by_position = {
                    int(r["position"]): {
                        "content": r["content"],
                        "source": r["source"],
                    }
                    for r in arch_rows
                }

                covered: list[int] = []  # clean archived or conflicted

                for position in sorted(by_position):
                    contents = by_position[position]
                    arch = arch_by_position.get(position)
                    if len(contents) >= 2:
                        summary_conflict += 1
                        covered.append(position)
                        conflicts.append(
                            {
                                "window_start_seq": start_seq,
                                "position": position,
                                "seq": seq_at_position(start_seq, position),
                                "archived_content": (
                                    json.loads(arch["content"])
                                    if arch is not None else None
                                ),
                                "archived_source": (
                                    arch["source"] if arch is not None else None
                                ),
                                "contents": [
                                    {
                                        "content": json.loads(content),
                                        "sources": sorted(sources),
                                    }
                                    for content, sources in sorted(
                                        contents.items()
                                    )
                                ],
                            }
                        )
                    elif arch is not None:
                        summary_archived += 1
                        covered.append(position)
                        archived.append(
                            {
                                "window_start_seq": start_seq,
                                "position": position,
                                "seq": seq_at_position(start_seq, position),
                                "content": json.loads(arch["content"]),
                                "source": arch["source"],
                            }
                        )
                    else:
                        # Observed only by the backup channel, not archived:
                        # still a gap that a backfill can fill.
                        summary_pending += 1

                # Any archived position without observations is impossible
                # in normal operation (archive requires an observation), but
                # treat it as clean if it ever occurs.
                for position, arch in arch_by_position.items():
                    if position in by_position:
                        continue
                    if 0 <= position < expected:
                        summary_archived += 1
                        covered.append(position)
                        archived.append(
                            {
                                "window_start_seq": start_seq,
                                "position": position,
                                "seq": seq_at_position(start_seq, position),
                                "content": json.loads(arch["content"]),
                                "source": arch["source"],
                            }
                        )

                # Remaining gaps = positions neither cleanly archived nor
                # conflicted.  Positions observed only by backup count here.
                covered_sorted = sorted(set(covered))
                gap_intervals = _gap_intervals(covered_sorted, expected)
                for start_pos, end_pos in gap_intervals:
                    count = end_pos - start_pos
                    summary_gap += count
                    gaps.append(
                        {
                            "window_start_seq": start_seq,
                            "start_position": start_pos,
                            "end_position_exclusive": end_pos,
                            "start_seq": seq_at_position(start_seq, start_pos),
                            "end_seq_exclusive": seq_at_position(
                                start_seq, end_pos
                            ),
                            "position_count": count,
                        }
                    )

            return {
                "session_id": session_id,
                "observation_domain_id": domain_id,
                "windows": [
                    {
                        "start_seq": int(w["start_seq"]),
                        "expected_records": int(w["expected_records"]),
                        "end_seq_exclusive": window_end_exclusive(
                            int(w["start_seq"]), int(w["expected_records"])
                        ),
                    }
                    for w in windows
                ],
                "archived_records": archived,
                "conflicts": conflicts,
                "gaps": gaps,
                "summary": {
                    "expected_records": sum(
                        int(w["expected_records"]) for w in windows
                    ),
                    "archived_records": summary_archived,
                    "conflict_records": summary_conflict,
                    "gap_records": summary_gap,
                    "pending_backfill_records": summary_pending,
                },
            }


def _gap_intervals(covered: list[int], expected: int) -> list[tuple[int, int]]:
    """Return half-open ``[start, end)`` intervals of uncovered positions."""
    intervals: list[tuple[int, int]] = []
    cursor = 0
    for position in covered:
        if position < cursor:
            continue
        if position > cursor:
            intervals.append((cursor, position))
        cursor = position + 1
    if cursor < expected:
        intervals.append((cursor, expected))
    return intervals

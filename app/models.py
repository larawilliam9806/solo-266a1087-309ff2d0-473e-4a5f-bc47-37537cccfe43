"""Pydantic request and response models for the reconciliation API."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

from .window import MAX_EXPECTED

SEQ_MIN = 0
SEQ_MAX = (1 << 32) - 1


class WindowSpec(BaseModel):
    """An audit window: start sequence number and expected record count."""

    start_seq: int = Field(
        ge=SEQ_MIN,
        le=SEQ_MAX,
        description="32-bit sequence number of the first record position",
    )
    expected_records: int = Field(
        gt=0,
        lt=MAX_EXPECTED,
        description="Number of record positions in the window; 0 < n < 2**31",
    )


class PacketIn(BaseModel):
    """One already-decoded IPFIX packet.

    ``first_seq`` is the 32-bit sequence number of the first record in the
    packet.  ``records`` are the decoded flow records in packet order.
    """

    window: WindowSpec
    first_seq: int = Field(ge=SEQ_MIN, le=SEQ_MAX)
    records: list[dict[str, Any]] = Field(
        min_length=1,
        description="Decoded records, ordered as they appear in the packet",
    )

    @field_validator("records")
    @classmethod
    def _records_must_be_objects(cls, value: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if any(not isinstance(item, dict) for item in value):
            raise ValueError("each decoded record must be a JSON object")
        return value


class SubmitRequest(BaseModel):
    packets: list[PacketIn] = Field(min_length=1)


class SubmitReport(BaseModel):
    """Result of a supplementary submission (补交)."""

    packets_scanned: int = Field(
        description="Packets actually scanned while reconciling this submission",
    )
    records_scanned: int
    records_archived: int = 0
    records_stored: int = 0
    records_duplicate: int = 0
    conflicts_detected: int = 0


class BackfillRequest(BaseModel):
    """NMS-initiated backfill from the backup channel (补录).

    When ``window_start_seq`` is given, only backup packets for that window
    are scanned; otherwise every stored backup packet in the domain is.
    """

    window_start_seq: int | None = Field(default=None, ge=SEQ_MIN, le=SEQ_MAX)


class BackfillReport(BaseModel):
    """Result of a backfill (补录)."""

    packets_scanned: int = Field(
        description="Backup packets actually scanned while reconciling",
    )
    records_scanned: int
    records_archived: int = 0
    records_already_archived: int = 0
    records_skipped_primary_present: int = 0
    records_skipped_inconsistent: int = 0
    conflicts_detected: int = 0


class WindowOut(BaseModel):
    start_seq: int
    expected_records: int
    end_seq_exclusive: int = Field(
        description="Sequence number one past the last position (after 32-bit wrap)"
    )


class ArchivedRecordOut(BaseModel):
    window_start_seq: int
    position: int
    seq: int
    content: Any
    source: Literal["primary", "backfill"]


class ConflictContentOut(BaseModel):
    content: Any
    sources: list[str]


class ConflictOut(BaseModel):
    window_start_seq: int
    position: int
    seq: int
    archived_content: Any | None = None
    archived_source: Literal["primary", "backfill"] | None = None
    contents: list[ConflictContentOut]


class GapIntervalOut(BaseModel):
    """Half-open interval of positions with neither a clean archived record
    nor a conflict."""

    window_start_seq: int
    start_position: int
    end_position_exclusive: int
    start_seq: int
    end_seq_exclusive: int
    position_count: int


class SummaryOut(BaseModel):
    expected_records: int
    archived_records: int
    conflict_records: int
    gap_records: int
    pending_backfill_records: int = Field(
        description="Unarchived gap positions that a consistent backup can fill"
    )


class QueryResponse(BaseModel):
    session_id: str
    observation_domain_id: int
    windows: list[WindowOut]
    archived_records: list[ArchivedRecordOut]
    conflicts: list[ConflictOut]
    gaps: list[GapIntervalOut]
    summary: SummaryOut


class HealthResponse(BaseModel):
    status: Literal["ok"]

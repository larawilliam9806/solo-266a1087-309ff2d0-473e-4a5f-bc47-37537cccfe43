# IPFIX Dual-Collector Flow Reconciliation

A FastAPI service that reconciles already-decoded flow records from a
**primary** and a **backup** IPFIX collector, per *export session*
(`session_id`) and *observation domain* (`observation_domain_id`), over
fixed audit windows of the 32-bit sequence space.

When the primary collector's hardware is replaced, the NMS can use the
backup collector to recover records the primary missed. This service
ingests both decoded streams, archives the primary immediately, holds the
backup until the NMS requests a backfill, and answers queries that return
clean archived records, conflicts and the remaining gaps.

## Core ideas

### Windows and wrap-around

A window has a start sequence number and an expected record count:

```
[start_seq, start_seq + expected_records)   (modulo 2**32)
```

`expected_records` must satisfy `0 < n < 2**31`. A packet carries the
32-bit sequence number of its first record followed by records in order.
Each record's **position** in the window is

```
position = (record_seq - start_seq) mod 2**32
```

Because the window is strictly shorter than half the sequence space, this
offset is unambiguous: a record is in the window iff `position <
expected_records`. Records are keyed by position, so re-deliveries after a
32-bit wrap collapse onto the same slot instead of being counted twice.

### Sources and lifecycle

| Source    | Behaviour |
|-----------|-----------|
| `primary` | Records are archived immediately. |
| `backup`  | Records are stored as pending observations; they enter the archive only through an NMS-initiated backfill. |

Both channels may keep delivering ("补交") at any time.

### Backfill ("补录") rule

A backfill scans the stored backup packets (all of them, or one window)
and writes a record **only** when:

1. that position is still absent from the archive (primary never recorded
   it), **and**
2. the observations at that position are unambiguous (all agree).

It writes the *original observed* content exactly once. Repeating a
backfill adds no records; the report always states the packets and
records actually scanned.

### Conflict rule

A position is a **conflict** as soon as its observations carry more than
one distinct canonical content, regardless of source and regardless of
whether a record was already archived there. Conflicts are reported by the
query and are **excluded** from the clean archived set. The archive keeps
the first content it wrote and is never rewritten by a later, different
observation.

Records are compared by canonical JSON (sorted keys, no whitespace,
`NaN`/`Infinity` rejected). Key order does not create a conflict.

### Query

The query returns, per window:

- `archived_records` — clean archived records (no conflict), with the
  channel that wrote them (`primary` or `backfill`);
- `conflicts` — every content variant and its sources, plus the archived
  content/source if any;
- `gaps` — half-open intervals `[start_position, end_position_exclusive)`
  of positions that are neither cleanly archived nor conflicted.

Archived, conflicted and gap positions form a partition of every window;
`pending_backfill_records` is the subset of gaps that a consistent backup
packet can still fill.

## API

All record payloads are JSON objects. Sequence numbers are integers in
`[0, 2**32-1]`.

### Submit decoded packets

```
POST /sessions/{session_id}/domains/{domain_id}/primary/submissions
POST /sessions/{session_id}/domains/{domain_id}/backup/submissions
```

Body:

```json
{
  "packets": [
    {
      "window": {"start_seq": 1000, "expected_records": 5},
      "first_seq": 1000,
      "records": [
        {"flow": "p-0", "bytes": 0},
        {"flow": "p-1", "bytes": 1}
      ]
    }
  ]
}
```

Response (primary):

```json
{"packets_scanned": 1, "records_scanned": 2, "records_archived": 2,
 "records_stored": 0, "records_duplicate": 0, "conflicts_detected": 0}
```

Backup submissions report `records_stored` instead of `records_archived`.

Errors: `409` if a window is re-declared with a different
`expected_records`; `422` if any record falls outside the declared window.

### Backfill (NMS-initiated)

```
POST /sessions/{session_id}/domains/{domain_id}/backfill
```

Optional body `{"window_start_seq": 1000}` or query `?window_start_seq=1000`
restricts the scan to one window. Response:

```json
{"packets_scanned": 1, "records_scanned": 5, "records_archived": 3,
 "records_already_archived": 0, "records_skipped_primary_present": 2,
 "records_skipped_inconsistent": 0, "conflicts_detected": 0}
```

`records_archived` counts only records newly written by this run;
`records_already_archived` counts positions a prior backfill already
filled; `records_skipped_primary_present` counts positions primary had.
`404` if the requested window is unknown.

### Query

```
GET /sessions/{session_id}/domains/{domain_id}/query[?window_start_seq=...]
```

Returns `windows`, `archived_records`, `conflicts`, `gaps` and a
`summary` (`expected_records`, `archived_records`, `conflict_records`,
`gap_records`, `pending_backfill_records`).

## Running

### Docker Compose

```bash
docker compose up --build -d
curl -s localhost:8000/health
```

State is persisted in the `recon-data` volume (`RECON_DB=/data/recon.db`).

### Without Docker

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --port 8000
```

Interactive docs are at `http://localhost:8000/docs`.

### Executable example

```bash
docker compose up --build -d
python3 examples/demo.py http://localhost:8000
```

The demo walks through a wrap-around window, a backup-then-backfill cycle,
an idempotent retry and a late-arriving conflict. It needs only the Python
standard library.

## Tests

```bash
pip install pytest httpx
python3 -m pytest -q
```

The suite covers window arithmetic across 2**32 wrap, per-domain and
per-session isolation, idempotent re-delivery, backfill skip rules,
late conflicts after archive, gap partitioning and the HTTP layer.

## Status

See [`STATUS.md`](STATUS.md) for what is implemented, verified, and not
yet done.

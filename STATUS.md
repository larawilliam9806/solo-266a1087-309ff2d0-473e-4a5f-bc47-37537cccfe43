# Status

## Implemented

- **FastAPI service** with endpoints:
  - `POST /sessions/{session_id}/domains/{domain_id}/primary/submissions`
  - `POST /sessions/{session_id}/domains/{domain_id}/backup/submissions`
  - `POST /sessions/{session_id}/domains/{domain_id}/backfill`
  - `GET  /sessions/{session_id}/domains/{domain_id}/query`
  - `GET  /health`
- **Per export-session and observation-domain state** in SQLite
  (persistent; WAL mode; survives restart).
- **32-bit wrap-safe window positions**: a record's slot is
  `(seq - start_seq) mod 2**32`, valid because `expected_records < 2**31`.
  Re-deliveries across the wrap land on the same position.
- **Source lifecycles**: primary archives immediately; backup is stored as
  pending observations and only enters the archive on NMS-initiated
  backfill.
- **Backfill rule**: fills only positions absent from the archive whose
  observations are unambiguous, writing the original content once. Retries
  add no records but still report packets/records actually scanned.
- **Conflict rule**: >1 distinct canonical content at a position is a
  conflict regardless of source and regardless of prior archival. Conflicts
  are excluded from the clean archived set; the archive is never rewritten.
- **Query**: clean archived records (with source), conflicts (all variants
  and sources), and remaining gap intervals. Archived/conflict/gap
  partition each window.
- **Canonical record comparison** via sorted-key JSON; key order is not a
  conflict; `NaN`/`Infinity` rejected.
- **Docker Compose** (`Dockerfile` + `docker-compose.yml`), persistent
  volume, healthcheck.
- **Executable example** (`examples/demo.py`, stdlib only).

## Verified

- `python3 -m pytest -q` → **46 passed**.
- Unit tests over window arithmetic including wrap at `2**32`, round-trip
  `position <-> seq`, boundary exclusion, and the wrap-aware end.
- Engine tests for: direct primary archive; backup held then backfilled;
  backfill skipping primary-present positions; backfill retry
  non-increment; duplicate primary submission idempotence; late primary
  conflict after archive; backup conflict preventing backfill; wrap-around
  dedup across the 32-bit boundary; packet partially outside window
  rejection; window mismatch rejection; gap interval partitioning (incl.
  gap spanning the wrap); domain/session isolation; canonical key-order
  equality; conflicts in both source directions.
- HTTP tests through `TestClient` for every endpoint, `409`/`422`/`404`
  paths, wrap-around query, re-delivery dedup, and per-domain isolation.
- Demo script run against a live `uvicorn` process: exit 0, showing
  wrap-around primary, backup→backfill, idempotent retry, and a late
  conflict with `archived_content` retained and excluded from the clean
  set.
- OpenAPI schema, `/docs`, bodyless backfill POST, and healthcheck all
  respond `200`.
- Pinned `requirements.txt` resolves from PyPI; `python:3.11-slim` base
  tag exists; compose YAML parses.
- `pyflakes` clean; `compileall` clean.

## Not done / limitations

- **Not built with Docker here**: this environment has no Docker binary.
  The image build and `docker compose up` were therefore not executed; the
  Dockerfile, compose file and pinned requirements were validated only
  statically (base tag lookup, wheel resolution, YAML parse).
- **No authentication / authorization** and no TLS termination; the API
  assumes it runs behind the NMS's trusted boundary.
- **Backfill scans all stored backup packets** for the domain (or one
  window). There is no pagination or incremental cursor for very large
  domains; observations and archive rows are individual records.
- **No record retention/compaction**: stored backup packets are kept
  indefinitely; there is no TTL or purge endpoint.
- **Canonical equality is exact JSON equality** of the decoded record; it
  does not normalise semantically equal but structurally different encodings
  (e.g. `1` vs `1.0`, or timestamp formatting differences).
- **Single-process SQLite**: correctness relies on the in-process lock and
  SQLite serialisation; it is not designed for multiple API replicas
  sharing one database over a network filesystem.
- **Error granularity**: a submission with any out-of-window record is
  rejected atomically with `422`; partially valid packets are not split.

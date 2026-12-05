#!/usr/bin/env python3
"""Executable end-to-end example for the IPFIX reconciliation API.

Start the service first, for example with Docker Compose:

    docker compose up --build -d

then run this example:

    python3 examples/demo.py                 # against http://localhost:8000
    python3 examples/demo.py http://host:8000

The script is self-contained: it only needs the Python standard library.
It walks through a wrap-around window, a backup-then-backfill cycle, an
idempotent retry and a late-arriving conflict.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

MODULUS = 1 << 32


def call(method: str, url: str, payload: dict | None = None) -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        body = exc.read().decode()
        raise SystemExit(f"{method} {url} -> {exc.code}: {body}") from exc


def packet(start: int, first_seq: int, records: list[dict], expected: int) -> dict:
    return {
        "window": {"start_seq": start, "expected_records": expected},
        "first_seq": first_seq % MODULUS,
        "records": records,
    }


def flows(prefix: str, n: int, base: int = 0) -> list[dict]:
    return [{"flow": f"{prefix}-{i}", "bytes": base + i} for i in range(n)]


def show(title: str, obj: dict) -> None:
    print(f"\n=== {title} ===")
    print(json.dumps(obj, indent=2, ensure_ascii=False))


def main() -> None:
    base_url = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://localhost:8000"
    session = "demo-session"
    domain = 10
    base = f"{base_url}/sessions/{session}/domains/{domain}"

    print(f"service: {base_url}")
    show("health", call("GET", f"{base_url}/health"))

    # --- Scenario 1: wrap-around primary window -------------------------
    start = MODULUS - 3
    expected = 6
    print(
        f"\nPrimary window starts at {start} and wraps past 2**32 "
        f"({expected} records)."
    )
    show(
        "primary submission",
        call(
            "POST",
            f"{base}/primary/submissions",
            {"packets": [packet(start, start, flows("p", expected), expected)]},
        ),
    )
    first = call("GET", f"{base}/query")
    show(
        "query after wrap-around primary",
        {
            "window": first["windows"][0],
            "positions": [r["position"] for r in first["archived_records"]],
            "seqs": [r["seq"] for r in first["archived_records"]],
            "summary": first["summary"],
        },
    )

    # --- Scenario 2: backup gap filled by NMS-initiated backfill --------
    start2 = 4000
    expected2 = 4
    print(
        "\nNow a backup-only window. Already-decoded backup packets are "
        "held until the NMS requests a backfill."
    )
    show(
        "backup submission",
        call(
            "POST",
            f"{base}/backup/submissions",
            {"packets": [packet(start2, start2, flows("b", expected2), expected2)]},
        ),
    )
    before = call("GET", f"{base}/query")
    show(
        "query before backfill",
        {
            "archived": len(before["archived_records"]),
            "gaps": before["gaps"],
            "summary": before["summary"],
        },
    )
    show("backfill", call("POST", f"{base}/backfill", {"window_start_seq": start2}))
    show("backfill retry (adds nothing)", call("POST", f"{base}/backfill", {"window_start_seq": start2}))
    after = call("GET", f"{base}/query")
    show(
        "query after backfill",
        {
            "archived": [a["content"] for a in after["archived_records"] if a["source"] == "backfill"],
            "summary": after["summary"],
        },
    )

    # --- Scenario 3: late conflict on an already archived position -----
    print(
        "\nLater, the primary collector finally reports this window but "
        "disagrees at position 1. The query must flag a conflict even "
        "though a record was already archived there."
    )
    altered = flows("b", expected2)
    altered[1] = {"flow": "b-1-CONFLICT", "bytes": 999}
    show(
        "late primary submission",
        call(
            "POST",
            f"{base}/primary/submissions",
            {"packets": [packet(start2, start2, altered, expected2)]},
        ),
    )
    final = call("GET", f"{base}/query?window_start_seq={start2}")
    show(
        "final query (conflicts, clean archive, gaps)",
        {
            "conflicts": final["conflicts"],
            "archived_records": final["archived_records"],
            "gaps": final["gaps"],
            "summary": final["summary"],
        },
    )


if __name__ == "__main__":
    main()

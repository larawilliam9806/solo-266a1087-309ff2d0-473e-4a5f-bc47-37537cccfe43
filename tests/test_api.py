"""HTTP-level tests exercising the FastAPI surface end to end."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.window import MODULUS


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "api.db"))
    with TestClient(app) as c:
        yield c


def base(session: str = "s1", domain: int = 7) -> str:
    return f"/sessions/{session}/domains/{domain}"


def packet(first_seq: int, records: list[dict], start: int, expected: int) -> dict:
    return {
        "window": {"start_seq": start, "expected_records": expected},
        "first_seq": first_seq % MODULUS,
        "records": records,
    }


def recs(prefix: str, n: int) -> list[dict]:
    return [{"flow": f"{prefix}-{i}", "bytes": i} for i in range(n)]


def test_health(client: TestClient) -> None:
    assert client.get("/health").json() == {"status": "ok"}


def test_full_primary_then_query(client: TestClient) -> None:
    start, n = 5000, 4
    r = client.post(
        f"{base()}/primary/submissions",
        json={"packets": [packet(start, recs("p", n), start, n)]},
    )
    assert r.status_code == 200, r.text
    report = r.json()
    assert report["packets_scanned"] == 1
    assert report["records_archived"] == n

    q = client.get(f"{base()}/query").json()
    assert len(q["archived_records"]) == n
    assert q["gaps"] == []
    assert q["summary"]["gap_records"] == 0


def test_backup_then_backfill_via_api(client: TestClient) -> None:
    start, n = 900, 6
    client.post(
        f"{base()}/backup/submissions",
        json={"packets": [packet(start, recs("b", n), start, n)]},
    )
    q = client.get(f"{base()}/query").json()
    assert q["archived_records"] == []
    assert q["summary"]["gap_records"] == n
    assert q["summary"]["pending_backfill_records"] == n

    r = client.post(f"{base()}/backfill", json={})
    assert r.status_code == 200, r.text
    assert r.json()["records_archived"] == n

    q2 = client.get(f"{base()}/query").json()
    assert len(q2["archived_records"]) == n
    assert q2["summary"]["gap_records"] == 0


def test_backfill_retry_reports_scanned_but_no_new_archives(
    client: TestClient,
) -> None:
    start, n = 900, 3
    client.post(
        f"{base()}/backup/submissions",
        json={"packets": [packet(start, recs("b", n), start, n)]},
    )
    first = client.post(f"{base()}/backfill", json={}).json()
    second = client.post(f"{base()}/backfill", json={}).json()
    assert first["records_archived"] == n
    assert second["records_archived"] == 0
    # Retries still report the packets/records actually scanned.
    assert second["packets_scanned"] == 1
    assert second["records_scanned"] == n


def test_late_conflict_via_api(client: TestClient) -> None:
    start, n = 100, 4
    # Backup-only, backfilled, then contradicts via a later primary packet.
    client.post(
        f"{base()}/backup/submissions",
        json={"packets": [packet(start, recs("b", n), start, n)]},
    )
    client.post(f"{base()}/backfill", json={})
    altered = recs("b", n)
    altered[2] = {"flow": "B-DIFFERENT", "bytes": 99}
    r = client.post(
        f"{base()}/primary/submissions",
        json={"packets": [packet(start, altered, start, n)]},
    )
    assert r.status_code == 200
    assert r.json()["conflicts_detected"] == 1

    q = client.get(f"{base()}/query").json()
    assert len(q["conflicts"]) == 1
    assert q["conflicts"][0]["position"] == 2
    assert q["conflicts"][0]["archived_content"] == {
        "flow": "b-2", "bytes": 2
    }
    assert len(q["archived_records"]) == n - 1
    assert q["summary"]["conflict_records"] == 1
    # Conflicted position is not a gap.
    gap_positions = [
        p
        for g in q["gaps"]
        for p in range(g["start_position"], g["end_position_exclusive"])
    ]
    assert 2 not in gap_positions


def test_wrap_around_via_api(client: TestClient) -> None:
    start = MODULUS - 2
    n = 5
    r = client.post(
        f"{base('wrap')}/primary/submissions",
        json={"packets": [packet(start, recs("w", n), start, n)]},
    )
    assert r.status_code == 200, r.text
    q = client.get(f"{base('wrap')}/query").json()
    assert [a["position"] for a in q["archived_records"]] == [0, 1, 2, 3, 4]
    assert [a["seq"] for a in q["archived_records"]] == [
        MODULUS - 2, MODULUS - 1, 0, 1, 2
    ]
    assert q["windows"][0]["end_seq_exclusive"] == 3


def test_redelivery_after_wrap_is_deduplicated(client: TestClient) -> None:
    start = MODULUS - 3
    n = 6
    client.post(
        f"{base('dup')}/primary/submissions",
        json={"packets": [packet(start, recs("d", n), start, n)]},
    )
    again = client.post(
        f"{base('dup')}/primary/submissions",
        json={"packets": [packet(start, recs("d", n), start, n)]},
    ).json()
    assert again["records_archived"] == 0
    assert again["records_duplicate"] == n
    q = client.get(f"{base('dup')}/query").json()
    assert len(q["archived_records"]) == n
    assert q["conflicts"] == []


def test_window_mismatch_returns_409(client: TestClient) -> None:
    start, n = 300, 4
    client.post(
        f"{base('mm')}/primary/submissions",
        json={"packets": [packet(start, recs("p", n), start, n)]},
    )
    r = client.post(
        f"{base('mm')}/primary/submissions",
        json={"packets": [packet(start, recs("p", n), start, n + 1)]},
    )
    assert r.status_code == 409
    assert r.json()["detail"]["error"] == "window_mismatch"


def test_record_outside_window_returns_422(client: TestClient) -> None:
    start, n = 300, 4
    r = client.post(
        f"{base('out')}/primary/submissions",
        json={"packets": [packet(start + 2, recs("p", n), start, n)]},
    )
    assert r.status_code == 422
    assert r.json()["detail"]["error"] == "record_outside_window"


def test_missing_window_backfill_returns_404(client: TestClient) -> None:
    r = client.post(f"{base('nf')}/backfill?window_start_seq=55")
    assert r.status_code == 404


def test_query_unknown_window_returns_404(client: TestClient) -> None:
    r = client.get(f"{base('nf')}/query?window_start_seq=55")
    assert r.status_code == 404


def test_observation_domains_isolated(client: TestClient) -> None:
    client.post(
        f"{base('iso', 1)}/primary/submissions",
        json={"packets": [packet(10, recs("a", 2), 10, 2)]},
    )
    q = client.get(f"{base('iso', 2)}/query").json()
    assert q["windows"] == []
    assert q["archived_records"] == []

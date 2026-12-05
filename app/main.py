"""FastAPI application exposing the reconciliation endpoints."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from . import __version__
from .models import (
    BackfillReport,
    BackfillRequest,
    HealthResponse,
    QueryResponse,
    SubmitReport,
    SubmitRequest,
)
from .store import (
    BACKUP,
    PRIMARY,
    Reconciler,
    RecordOutsideWindow,
    WindowMismatch,
    WindowNotFound,
)

DEFAULT_DB = os.environ.get("RECON_DB", "recon.db")


def _db_path() -> str:
    return os.environ.get("RECON_DB", DEFAULT_DB)


def create_app(db_path: str | None = None) -> FastAPI:
    resolved_db = db_path if db_path is not None else _db_path()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        reconciler = Reconciler(resolved_db)
        reconciler.connect()
        app.state.reconciler = reconciler
        try:
            yield
        finally:
            reconciler.close()

    app = FastAPI(
        title="IPFIX Flow Reconciliation",
        version=__version__,
        lifespan=lifespan,
    )

    def get_reconciler(request: Request) -> Reconciler:
        reconciler: Reconciler | None = getattr(
            request.app.state, "reconciler", None
        )
        if reconciler is None:
            raise HTTPException(status_code=503, detail="store not ready")
        return reconciler

    def _submit(
        request: Request, session: str, domain: int, body: SubmitRequest,
        source: str,
    ) -> SubmitReport:
        reconciler = get_reconciler(request)
        packets = [p.model_dump() for p in body.packets]
        try:
            stats = reconciler.submit(session, domain, packets, source)
        except WindowMismatch as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "window_mismatch",
                    "start_seq": exc.start_seq,
                    "registered_expected_records": exc.existing,
                    "requested_expected_records": exc.incoming,
                },
            ) from exc
        except RecordOutsideWindow as exc:
            raise HTTPException(
                status_code=422,
                detail={
                    "error": "record_outside_window",
                    "position": exc.position,
                    "expected_records": exc.expected,
                },
            ) from exc
        return SubmitReport(**stats.as_dict())

    @app.get("/health", response_model=HealthResponse)
    def health() -> HealthResponse:
        return HealthResponse(status="ok")

    @app.post(
        "/sessions/{session_id}/domains/{domain_id}/primary/submissions",
        response_model=SubmitReport,
    )
    def submit_primary(
        session_id: str,
        domain_id: int,
        body: SubmitRequest,
        request: Request,
    ) -> SubmitReport:
        """Submit decoded primary-collector packets; records archive at once."""
        return _submit(request, session_id, domain_id, body, PRIMARY)

    @app.post(
        "/sessions/{session_id}/domains/{domain_id}/backup/submissions",
        response_model=SubmitReport,
    )
    def submit_backup(
        session_id: str,
        domain_id: int,
        body: SubmitRequest,
        request: Request,
    ) -> SubmitReport:
        """Submit decoded backup-collector packets; held pending backfill."""
        return _submit(request, session_id, domain_id, body, BACKUP)

    @app.post(
        "/sessions/{session_id}/domains/{domain_id}/backfill",
        response_model=BackfillReport,
    )
    def start_backfill(
        session_id: str,
        domain_id: int,
        request: Request,
        body: BackfillRequest | None = None,
        window_start_seq: int | None = Query(
            default=None,
            ge=0,
            le=(1 << 32) - 1,
            description="Optionally restrict backfill to one window",
        ),
    ) -> BackfillReport:
        """NMS-initiated backfill from the backup channel."""
        reconciler = get_reconciler(request)
        if body is not None and body.window_start_seq is not None:
            if (
                window_start_seq is not None
                and window_start_seq != body.window_start_seq
            ):
                raise HTTPException(
                    status_code=422,
                    detail="conflicting window_start_seq values",
                )
            window_start_seq = body.window_start_seq
        try:
            stats = reconciler.backfill(
                session_id, domain_id, window_start_seq
            )
        except WindowNotFound as exc:
            raise HTTPException(
                status_code=404,
                detail={
                    "error": "window_not_found",
                    "start_seq": exc.start_seq,
                },
            ) from exc
        return BackfillReport(**stats.as_dict())

    @app.get(
        "/sessions/{session_id}/domains/{domain_id}/query",
        response_model=QueryResponse,
    )
    def query(
        session_id: str,
        domain_id: int,
        request: Request,
        window_start_seq: int | None = Query(
            default=None, ge=0, le=(1 << 32) - 1
        ),
    ) -> QueryResponse:
        """Return clean archived records, conflicts and remaining gaps."""
        reconciler = get_reconciler(request)
        try:
            payload = reconciler.query(
                session_id, domain_id, window_start_seq
            )
        except WindowNotFound as exc:
            raise HTTPException(
                status_code=404,
                detail={
                    "error": "window_not_found",
                    "start_seq": exc.start_seq,
                },
            ) from exc
        return QueryResponse(**payload)

    @app.exception_handler(ValueError)
    async def value_error_handler(
        _request: Request, exc: ValueError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422, content={"detail": str(exc)}
        )

    return app


app = create_app()

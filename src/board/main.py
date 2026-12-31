import asyncio
import json
import logging
from collections.abc import Awaitable
from contextlib import asynccontextmanager
from functools import partial
from typing import Annotated, Literal
from uuid import UUID

from fastapi import (
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from board.api.history import HistoryRequest, ReducedHistory, RunHistory
from board.api.history_binary import MEDIA_TYPE, encode_history
from board.api.schemas import (
    ExperimentRequest,
    ExperimentResponse,
    MetricFloatResponse,
    RunMetricsCommited,
    RunMetricsRequest,
    RunRequest,
    RunResponse,
    RunSeriesCatalog,
)
from board.db import history
from board.db.cache import SeriesIdCache
from board.db.catalog import read_run_catalog
from board.db.database import (
    IS_IN_MEMORY_DB,
    AsyncSessionLocal,
    check_database_schema,
    get_db,
)
from board.db.models import Experiment, MetricFloat, MetricSeries, Run
from board.telemetry.connections import WebSocketsManager
from board.telemetry.processor import process_telemetry_messages
from board.telemetry.protocol import TelemetryMessage
from board.telemetry.schemas import MetricBatch, RunStatus, parse_event_payload
from board.telemetry.worker import TelemetryWorker, WriteResult

logger = logging.getLogger(__name__)

QUEUE_MAX_SIZE = 10_000
COMMIT_TIMEOUT = 5.0


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage the telemetry worker lifecycle"""
    database_keepalive = None

    if IS_IN_MEMORY_DB:
        from board.db.database import TelemetryBase, engine

        database_keepalive = await engine.connect()
        try:
            async with engine.begin() as conn:
                await conn.run_sync(TelemetryBase.metadata.create_all)
        except Exception:
            await database_keepalive.close()
            raise

    session_factory = getattr(app.state, "session_factory", AsyncSessionLocal)
    try:
        async with session_factory() as session:
            await check_database_schema(session)
    except SQLAlchemyError as exc:
        if database_keepalive is not None:
            await database_keepalive.close()
        raise RuntimeError(
            "Database schema is unavailable or incompatible. "
            "Initialize a compatible database with 'uv run alembic upgrade head'. "
            "For a retired development schema, use a fresh database file."
        ) from exc

    ws_connection_manager = WebSocketsManager()
    app.state.ws_connection_manager = ws_connection_manager

    worker = TelemetryWorker(
        batch_handler=partial(
            process_telemetry_messages,
            session_factory=session_factory,
            ws_connection_manager=ws_connection_manager,
            series_cache=SeriesIdCache(),
        ),
        max_queue_size=QUEUE_MAX_SIZE,
        batch_size=200,
    )
    app.state.telemetry_worker = worker
    worker.start()

    logger.info("Application started")

    try:
        yield
    finally:
        await worker.stop(timeout=10.0)
        await ws_connection_manager.close_all()
        if database_keepalive is not None:
            await database_keepalive.close()
        logger.info("Application stopped")


SessionDep = Annotated[AsyncSession, Depends(get_db)]

app = FastAPI(lifespan=lifespan)


async def wait_for_commit(awaitable: Awaitable[WriteResult]) -> bool:
    try:
        async with asyncio.timeout(COMMIT_TIMEOUT):
            result = await awaitable
    except (asyncio.QueueFull, TimeoutError, RuntimeError) as exc:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            "Ingestion could not be confirmed. Retry with the same key.",
            headers={"Retry-After": "1"},
        ) from exc

    if result == "missing_run":
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Run not found")

    if result == "conflict":
        raise HTTPException(
            status.HTTP_409_CONFLICT, "idempotency key reused with a different request"
        )

    if result == "run_closed":
        raise HTTPException(status.HTTP_409_CONFLICT, "Run is closed to new metrics")

    if result == "status_conflict":
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            "Requested run status could not be confirmed",
        )

    if result == "validation_error":
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, "Invalid telemetry payload"
        )
    if result == "unavailable":
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            "Ingestion could not be confirmed. Retry with the same key.",
            headers={"Retry-After": "1"},
        )
    if result == "internal_error":
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            "Ingestion failed",
        )

    return result == "duplicate"


@app.exception_handler(RequestValidationError)
async def validation_error(_request: Request, exc: RequestValidationError) -> Response:
    details = [
        {
            "loc": error["loc"],
            "msg": error["msg"],
            "type": error["type"],
        }
        for error in exc.errors()
    ]

    return Response(
        content=json.dumps(
            {"detail": details},
            ensure_ascii=True,
            allow_nan=False,
        ),
        media_type="application/json",
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
    )


@app.get("/api/v1/health")
async def health(request: Request, session: SessionDep) -> dict[str, object]:
    worker: TelemetryWorker = request.app.state.telemetry_worker
    if not worker.is_running or worker.stopping:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "Telemetry worker unavailable"
        )
    try:
        await check_database_schema(session)
    except SQLAlchemyError as exc:
        logger.exception("Database readiness check failed")
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "Database unavailable or incompatible"
        ) from exc
    return {"status": "ok", "telemetry_worker_running": True}


@app.post("/api/v1/telemetry", status_code=status.HTTP_200_OK)
async def receive_telemetry(
    message: TelemetryMessage, request: Request
) -> dict[str, str | bool]:
    if message.event_type not in {"metrics.batch", "run.status"}:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, "Unsupported telemetry event type"
        )

    try:
        payload = parse_event_payload(message.event_type, message.payload)
    except ValidationError as exc:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, "Invalid telemetry payload"
        ) from exc

    if not isinstance(payload, (MetricBatch, RunStatus)):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, "Invalid telemetry payload"
        )

    worker: TelemetryWorker = request.app.state.telemetry_worker
    duplicate = await wait_for_commit(worker.submit_telemetry(message, payload))
    return {
        "status": "committed",
        "message_id": str(message.message_id),
        "duplicate": duplicate,
    }


@app.get("/api/v1/telemetry/status")
async def telemetry_status(request: Request):
    worker: TelemetryWorker = request.app.state.telemetry_worker

    return {
        "worker_running": worker.is_running,
        "queue_size": worker.queue_size,
        "queue_capacity": worker.queue_maxsize,
        "queue_remaining_capacity": (worker.queue_maxsize - worker.queue_size),
    }


@app.post(
    "/api/v1/experiments",
    response_model=ExperimentResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_experiment(
    request: ExperimentRequest, session: SessionDep
) -> Experiment:
    async with session.begin():
        experiment = Experiment(name=request.name, description=request.description)
        session.add(experiment)

    return experiment


@app.post(
    "/api/v1/experiments/{experiment_id}/runs",
    response_model=RunResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_run(
    experiment_id: int, request: RunRequest, session: SessionDep
) -> Run:
    async with session.begin():
        experiment = await session.get(Experiment, experiment_id)

        if experiment is None:  # this exception will rollback transaction
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                detail=f"Experiment {experiment_id} not found",
            )

        run = Run(
            experiment=experiment, name=request.name, model_name=request.model_name
        )

        session.add(run)

    return run


@app.get("/api/v1/experiments", response_model=list[ExperimentResponse])
async def get_experiments(session: SessionDep) -> list[Experiment]:
    statement = select(Experiment).order_by(Experiment.created_at.desc())
    result = await session.scalars(statement)
    return list(result.all())


@app.get("/api/v1/experiments/{experiment_id}", response_model=ExperimentResponse)
async def get_experiment(experiment_id: int, session: SessionDep) -> Experiment:
    experiment = await session.get(Experiment, experiment_id)
    if experiment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Experiment not found"
        )
    return experiment


@app.get("/api/v1/experiments/{experiment_id}/runs", response_model=list[RunResponse])
async def get_experiment_runs(experiment_id: int, session: SessionDep) -> list[Run]:
    experiment = await session.get(Experiment, experiment_id)
    if experiment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Experiment {experiment_id} not found",
        )

    statement = (
        select(Run)
        .where(Run.experiment_id == experiment_id)
        .order_by(Run.created_at.desc())
    )
    result = await session.scalars(statement)
    return list(result.all())


@app.get("/api/v1/runs/{run_id}", response_model=RunResponse)
async def get_run(run_id: UUID, session: SessionDep) -> Run:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=f"Run {run_id} not found"
        )
    return run


@app.post(
    "/api/v1/runs/{run_id}/metrics",
    status_code=status.HTTP_201_CREATED,
    response_model=RunMetricsCommited,
)
async def add_metrics(
    run_id: UUID,
    body: RunMetricsRequest,
    request: Request,
    response: Response,
    idempotency_key: Annotated[UUID, Header(alias="Idempotency-Key")],
) -> RunMetricsCommited:
    worker: TelemetryWorker = request.app.state.telemetry_worker

    duplicate = await wait_for_commit(
        worker.submit_metrics(run_id, body, idempotency_key)
    )

    if duplicate:
        response.status_code = status.HTTP_200_OK

    return RunMetricsCommited(
        inserted=0 if duplicate else len(body.metrics), duplicate=duplicate
    )


@app.get("/api/v1/runs/{run_id}/metrics", response_model=list[MetricFloatResponse])
async def get_run_metrics(
    run_id: UUID,
    session: SessionDep,
    after_id: Annotated[int | None, Query(ge=0)] = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 500,
) -> list[MetricFloatResponse]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=f"Run {run_id} not found"
        )

    statement = (
        select(
            MetricFloat.id,
            MetricSeries.run_id,
            MetricSeries.name,
            MetricFloat.value,
            MetricFloat.nonfinite,
            MetricFloat.step,
            MetricFloat.recorded_at,
        )
        .join(MetricSeries, MetricSeries.id == MetricFloat.series_id)
        .where(MetricSeries.run_id == run_id)
    )

    if after_id is None:
        statement = statement.order_by(MetricFloat.step, MetricFloat.id)
    else:
        statement = (
            statement.where(MetricFloat.id > after_id)
            .order_by(MetricFloat.id)
            .limit(limit)
        )

    result = await session.execute(statement)
    return [MetricFloatResponse.model_validate(row) for row in result.mappings()]


@app.get("/api/v1/runs/{run_id}/series", response_model=RunSeriesCatalog)
async def get_run_series(run_id: UUID, session: SessionDep) -> RunSeriesCatalog:
    catalog = await read_run_catalog(session, run_id)
    if catalog is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Run {run_id} not found")
    return catalog


@app.post(
    "/api/v1/runs/{run_id}/series/history",
    response_model=RunHistory | ReducedHistory,
    responses={
        200: {
            "content": {MEDIA_TYPE: {"schema": {"type": "string", "format": "binary"}}}
        }
    },
)
async def get_run_series_history(
    run_id: UUID,
    body: HistoryRequest,
    session: SessionDep,
    encoding: Literal["json", "f64"] = "json",
) -> RunHistory | ReducedHistory | Response:
    if encoding == "f64" and body.resolution == "raw":
        raise HTTPException(422, "Float64 columns require M4 or MinMax")
    try:
        result = await history.read_history(session, run_id, body)
    except history.WindowTooLarge as exc:
        raise HTTPException(
            status.HTTP_413_CONTENT_TOO_LARGE,
            "Narrow the step range or request fewer series",
        ) from exc
    except history.UnsafeChartInteger as exc:
        raise HTTPException(
            status.HTTP_409_CONFLICT, "Snapshot exceeds the safe JSON integer range"
        ) from exc

    if result is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Run or series not found")
    if encoding == "f64" and isinstance(result, ReducedHistory):
        return Response(content=encode_history(result), media_type=MEDIA_TYPE)
    return result


@app.websocket("/ws/runs/{run_id}")
async def run_metrics_websocket(
    websocket: WebSocket,
    run_id: UUID,
    session: SessionDep,
    batch: Annotated[bool, Query] = False,
) -> None:
    # db session waits until endpoint closes, but websocket can exist all application lifespan
    run_exists = await session.get(Run, run_id) is not None
    await session.close()

    if not run_exists:
        await websocket.close(code=1008)
        return

    manager: WebSocketsManager = websocket.app.state.ws_connection_manager
    client = await manager.connect(run_id, websocket, batched=batch)
    if client is None:
        return

    try:
        # Waiting for client input lets Starlette report when it disconnects.
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(run_id, client)

"""
E2E tests

1. Send POST with metrics, retrieve them back. Tests persistance and endpoints
2. Send POST with run.start and run.end and with metrics, check if run is persisted correctly
3. Send incorrect messages and then send correct to see if everything is ok
"""

import asyncio
import json
import time
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from fastapi import WebSocket, WebSocketDisconnect
from httpx2 import ASGITransport, AsyncClient
from sqlalchemy import Connection, event, func, select, text, update
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from board import main
from board.api.schemas import MetricFloatResponse, RunMetricsRequest, RunResponse
from board.db.database import TelemetryBase, configure_sqlite_engine_runtime, get_db
from board.db.models import (
    Experiment,
    IngestionReceipt,
    MetricCatalog,
    MetricFloat,
    Run,
)
from board.db.writer import MetricWrite, SeriesIdCache, persist_metrics
from board.telemetry import processor
from board.telemetry.connections import WebSocketsManager
from board.telemetry.protocol import TelemetryMessage
from board.telemetry.schemas import RunStatus
from board.telemetry.worker import (
    PendingMetrics,
    TelemetryItem,
    TelemetryWorker,
    WriteResult,
)


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


# Each test creates it's own db with async connection
@pytest.fixture
async def test_session_factory(
    tmp_path: Path,
) -> AsyncGenerator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'telemetry.db'}",
        connect_args={"check_same_thread": False},
    )

    configure_sqlite_engine_runtime(engine, file_backed=True)

    try:
        async with engine.begin() as conn:
            await conn.run_sync(TelemetryBase.metadata.create_all)

        yield async_sessionmaker(bind=engine, expire_on_commit=False)
    finally:
        await engine.dispose()


@pytest.fixture
async def client(
    monkeypatch: pytest.MonkeyPatch,
    test_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncGenerator[AsyncClient]:
    async def override_get_db() -> AsyncGenerator[AsyncSession]:
        async with test_session_factory() as session:
            yield session

    app = main.app
    app.dependency_overrides[get_db] = override_get_db

    monkeypatch.setattr(
        app.state, "session_factory", test_session_factory, raising=False
    )

    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as test_client,
        ):
            yield test_client
    finally:
        app.dependency_overrides.clear()


async def create_run(
    session_factory: async_sessionmaker[AsyncSession],
) -> UUID:
    async with session_factory.begin() as session:
        experiment = Experiment(name="E2E experiment")
        run = Run(
            experiment=experiment,
            name="E2E run",
            model_name="ResNet18",
        )
        session.add(run)
        await session.flush()

        run_id = run.id

    return run_id


async def make_message(
    run_id: UUID,
    event_type: str,
    payload: dict[str, Any],
    timestamp: datetime,
    sequence: int = 1,
) -> dict[str, Any]:
    return {
        "run_id": str(run_id),
        "protocol_version": "0.3",
        "message_id": str(uuid4()),
        "timestamp": timestamp.isoformat(),
        "sequence": sequence,
        "event_type": event_type,
        "source": {
            "machine_id": "e2e-test-machine",
            "hostname": "localhost",
            "software_version": "test",
        },
        "payload": payload,
    }


@pytest.mark.anyio
async def wait_for_metrics(
    client: AsyncClient,
    run_id: UUID,
    expected_count: int,
    timeout: float = 5.0,
) -> list[dict[str, Any]]:
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        response = await client.get(f"/api/v1/runs/{run_id}/metrics")

        if response.status_code == 200:
            metrics = response.json()

            if len(metrics) == expected_count:
                return metrics

        await asyncio.sleep(0.02)

    pytest.fail(
        f"Expected {expected_count} metrics for run {run_id} within {timeout} seconds"
    )


@pytest.mark.anyio
async def wait_for_run_status(
    client: AsyncClient,
    run_id: UUID,
    expected_status: str,
    timeout: float = 5.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        response = await client.get(f"/api/v1/runs/{run_id}")

        if response.status_code == 200:
            run = response.json()

            if run["status"] == expected_status:
                return run

        await asyncio.sleep(0.02)

    pytest.fail(
        f"Run {run_id} did not reach status {expected_status!r} "
        f"within {timeout} seconds"
    )


@pytest.mark.anyio
async def test_websocket_rejects_unknown_run(
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    class FakeWebSocket:
        app = SimpleNamespace(
            state=SimpleNamespace(session_factory=test_session_factory)
        )
        close_code: int | None = None

        async def close(self, code: int) -> None:
            self.close_code = code

    websocket = FakeWebSocket()
    session = test_session_factory()
    # pyrefly: ignore[bad-argument-type]
    await main.run_metrics_websocket(websocket, uuid4(), session)  # pyright: ignore[reportArgumentType]

    assert websocket.close_code == 1008


@pytest.mark.anyio
async def test_websocket_accepts_existing_run_and_unregisters_on_disconnect(
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    run_id = await create_run(test_session_factory)
    manager = WebSocketsManager()

    class FakeWebSocket:
        app = SimpleNamespace(
            state=SimpleNamespace(
                session_factory=test_session_factory,
                ws_connection_manager=manager,
            )
        )
        accepted = False

        async def accept(self) -> None:
            self.accepted = True

        async def receive_text(self) -> str:
            raise WebSocketDisconnect(code=1000)

        async def send_text(self, payload: str) -> None:
            pass

        async def close(self, code: int = 1000, reason: str | None = None) -> None:
            pass

    websocket = FakeWebSocket()
    session = test_session_factory()

    async def exercise_route() -> None:
        # pyrefly: ignore[bad-argument-type]
        await main.run_metrics_websocket(websocket, run_id, session)  # pyright: ignore[reportArgumentType]
        await manager.close_all()

    await exercise_route()

    assert websocket.accepted
    assert run_id not in manager._clients


@pytest.mark.anyio
async def test_metrics_persisted_through_telemetry_api(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    run_id = await create_run(test_session_factory)
    timestamp = datetime(2032, 11, 16, 10, 0, tzinfo=UTC)

    message = await make_message(
        run_id=run_id,
        event_type="metrics.batch",
        timestamp=timestamp,
        payload={
            "step": 10,
            "metrics": [
                {"name": "loss", "value": 0.42},
                {"name": "accuracy", "value": 0.95},
            ],
        },
    )

    response = await client.post("/api/v1/telemetry", json=message)

    assert response.status_code == 200
    assert response.json()["status"] == "committed"

    metrics = await wait_for_metrics(client, run_id, expected_count=2)

    assert {metric["name"] for metric in metrics} == {"loss", "accuracy"}

    loss = next(metric for metric in metrics if metric["name"] == "loss")
    accuracy = next(metric for metric in metrics if metric["name"] == "accuracy")

    assert loss["value"] == pytest.approx(0.42)
    assert accuracy["value"] == pytest.approx(0.95)

    assert all(metric["step"] == 10 for metric in metrics)
    assert all(metric["run_id"] == str(run_id) for metric in metrics)

    for metric in metrics:
        recorded_at = datetime.fromisoformat(metric["recorded_at"])
        assert recorded_at == timestamp


@pytest.mark.anyio
async def test_run_lifecycle_persisted_through_telemetry_api(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    run_id = await create_run(test_session_factory)

    started_at = datetime(2032, 11, 16, 10, 0, tzinfo=UTC)

    start_message = await make_message(
        run_id=run_id,
        event_type="run.status",
        timestamp=started_at,
        sequence=1,
        payload={"status": "running"},
    )

    response = await client.post("/api/v1/telemetry", json=start_message)

    assert response.status_code == 200

    run = await wait_for_run_status(client, run_id, "running")

    actual_started_at = datetime.fromisoformat(run["started_at"])
    assert actual_started_at == started_at
    assert run["finished_at"] is None

    finished_at = datetime(2032, 11, 16, 10, 30, tzinfo=UTC)

    finish_message = await make_message(
        run_id=run_id,
        event_type="run.status",
        timestamp=finished_at,
        sequence=2,
        payload={"status": "completed"},
    )

    response = await client.post("/api/v1/telemetry", json=finish_message)

    assert response.status_code == 200

    run = await wait_for_run_status(client, run_id, "completed")

    actual_finished_at = datetime.fromisoformat(run["finished_at"])

    assert actual_started_at == started_at
    assert actual_finished_at == finished_at


@pytest.mark.anyio
async def test_worker_survives_processing_errors_and_unsupported_events(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    run_id = await create_run(test_session_factory)

    # First, send an event referencing a nonexistent run.
    invalid_run_message = await make_message(
        run_id=uuid4(),
        event_type="run.status",
        timestamp=datetime.now(UTC),
        payload={"status": "running"},
    )

    response = await client.post(
        "/api/v1/telemetry",
        json=invalid_run_message,
    )

    assert response.status_code == 404

    # Then send an event type this server does not support.
    unsupported_message = await make_message(
        run_id=run_id,
        event_type="future.event",
        timestamp=datetime.now(UTC),
        payload={"some_future_field": "value"},
        sequence=2,
    )

    response = await client.post(
        "/api/v1/telemetry",
        json=unsupported_message,
    )

    assert response.status_code == 422

    # Finally, send a valid message. If the worker survived both previous
    # messages, these metrics will eventually be available.
    valid_message = await make_message(
        run_id=run_id,
        event_type="metrics.batch",
        timestamp=datetime.now(UTC),
        payload={
            "step": 1,
            "metrics": [{"name": "loss", "value": 0.5}],
        },
        sequence=3,
    )

    response = await client.post("/api/v1/telemetry", json=valid_message)

    assert response.status_code == 200

    metrics = await wait_for_metrics(client, run_id, expected_count=1)

    assert metrics[0]["name"] == "loss"
    assert metrics[0]["value"] == pytest.approx(0.5)

    status_response = await client.get("/api/v1/telemetry/status")

    assert status_response.status_code == 200
    assert status_response.json()["worker_running"] is True


@pytest.mark.anyio
async def test_both_ingestion_routes_share_a_commit(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_id = await create_run(test_session_factory)
    worker = main.app.state.telemetry_worker
    monkeypatch.setattr(worker, "batch_size", 2)
    monkeypatch.setattr(worker, "flush_interval", 2.0)
    async with test_session_factory() as session:
        bind = session.bind
        assert isinstance(bind, AsyncEngine)

    commits = 0

    def count_commit(_connection: Connection) -> None:
        nonlocal commits
        commits += 1

    def reject_orm_creation(
        _target: MetricFloat, _args: tuple[object, ...], _kwargs: dict[str, object]
    ) -> None:
        raise AssertionError("Metric ingestion must use Core inserts")

    event.listen(MetricFloat, "init", reject_orm_creation)
    event.listen(bind.sync_engine, "commit", count_commit)
    try:
        message = await make_message(
            run_id,
            "metrics.batch",
            {
                "step": 2,
                "metrics": [
                    {"name": "loss", "value": "inf"},
                    {"name": "loss", "value": "-inf"},
                    {"name": "loss", "value": 0.25},
                ],
            },
            datetime.now(UTC),
        )
        async with asyncio.timeout(2):
            first, second = await asyncio.gather(
                post_metrics(
                    client,
                    f"/api/v1/runs/{run_id}/metrics",
                    json=metric_body(1, value="nan"),
                ),
                client.post("/api/v1/telemetry", json=message),
            )
            assert first.status_code == 201
            assert second.status_code == 200
            await worker.join()
        assert commits == 1
    finally:
        event.remove(bind.sync_engine, "commit", count_commit)
        event.remove(MetricFloat, "init", reject_orm_creation)

    response = await client.get(f"/api/v1/runs/{run_id}/metrics")
    assert response.status_code == 200
    assert [
        (row["step"], row["value"], row["nonfinite"]) for row in response.json()
    ] == [
        (1, None, 1),
        (2, None, 2),
        (2, None, 3),
        (2, 0.25, 0),
    ]


async def post_metrics(
    client: AsyncClient, url: str, json: object, key: UUID | None = None
):
    return await client.post(
        url, json=json, headers={"Idempotency-Key": str(key or uuid4())}
    )


def metric_body(step: int, name: str = "loss", value: str | float = 0.5):
    return {"step": step, "metrics": [{"name": name, "value": value}]}


@pytest.mark.anyio
@pytest.mark.parametrize("count", [1, 256])
async def test_direct_requests_share_one_core_commit(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    count: int,
):
    run_id = await create_run(test_session_factory)
    worker: TelemetryWorker = main.app.state.telemetry_worker
    monkeypatch.setattr(worker, "batch_size", 2)
    monkeypatch.setattr(worker, "flush_interval", 3.0)

    async with test_session_factory() as session:
        bind = session.bind
        assert isinstance(bind, AsyncEngine)

    commits = 0

    def count_commit(_connection: Connection) -> None:
        nonlocal commits
        commits += 1

    event.listen(bind.sync_engine, "commit", count_commit)
    url = f"/api/v1/runs/{run_id}/metrics"
    try:
        async with asyncio.timeout(2):
            first, second = await asyncio.gather(
                post_metrics(
                    client,
                    url,
                    json={
                        "step": 1,
                        "metrics": [{"name": "loss", "value": "nan"}] * count,
                    },
                ),
                post_metrics(
                    client,
                    url,
                    json={
                        "step": 2,
                        "metrics": [{"name": "loss", "value": 0.5}] * count,
                    },
                ),
            )
    finally:
        event.remove(bind.sync_engine, "commit", count_commit)

    for response in (first, second):
        assert response.status_code == 201
        assert response.json() == {
            "status": "committed",
            "inserted": count,
            "duplicate": False,
        }
    assert commits == 1

    response = await client.get(url)
    assert [
        (row["step"], row["value"], row["nonfinite"]) for row in response.json()
    ] == [(1, None, 1)] * count + [(2, 0.5, 0)] * count


@pytest.mark.anyio
async def test_maximum_ingestion_flush_stays_within_sqlite_variable_limit(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    # Use the actual production worker and request schema limits so changes
    # to either batching configuration are exercised by this test.
    worker: TelemetryWorker = main.app.state.telemetry_worker
    batch_handler = worker.batch_handler
    assert batch_handler is not None
    max_sql_variables = 32_766
    max_rows = processor.MAX_METRICS_PER_FLUSH
    max_samples = RunMetricsRequest.model_json_schema()["properties"]["metrics"][
        "maxItems"
    ]
    request_count = min(worker.batch_size, max_rows)
    metric_count = min(max_rows, request_count * max_samples)
    rows_per_request, remainder = divmod(metric_count, request_count)

    async with test_session_factory.begin() as session:
        experiment = Experiment(name="Maximum flush")
        runs = [
            Run(experiment=experiment, name=f"Run {i}", model_name="test")
            for i in range(request_count)
        ]
        session.add_all(runs)
        await session.flush()
        run_ids = [run.id for run in runs]

    payloads = [
        RunMetricsRequest.model_validate(
            {
                "step": 0,
                "metrics": [{"name": "loss", "value": 0.5}]
                * (rows_per_request + (i < remainder)),
            }
        )
        for i in range(request_count)
    ]
    keys = [uuid4() for _ in run_ids]
    engine = test_session_factory.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    parameter_counts: list[int] = []

    def check_parameters(
        _connection: Connection,
        _cursor: object,
        statement: str,
        parameters: Any,
        _context: object,
        _executemany: bool,
    ) -> None:
        # insertmanyvalues supplies a flat tuple even when executemany is
        # true. Traditional executemany supplies one parameter set per row.
        if (
            isinstance(parameters, (list, tuple))
            and parameters
            and isinstance(parameters[0], (list, tuple, dict))
        ):
            count = max(len(row) for row in parameters)
        else:
            count = len(parameters)
        parameter_counts.append(count)
        assert count <= max_sql_variables, (
            f"SQLite statement uses {count} bound variables: {statement[:100]}"
        )

    async def flush(request_ids: list[UUID], expected: WriteResult) -> None:
        items: list[TelemetryItem] = [
            PendingMetrics(
                run_id,
                payload,
                datetime.now(UTC),
                asyncio.get_running_loop().create_future(),
                key,
            )
            for run_id, payload, key in zip(run_ids, payloads, request_ids, strict=True)
        ]
        # Exercise the production handler with a full collected batch, even
        # if the configured batch size later exceeds queue capacity.
        await batch_handler(items)
        assert all(
            isinstance(item, PendingMetrics) and item.result.result() == expected
            for item in items
        )

    event.listen(engine.sync_engine, "before_cursor_execute", check_parameters)
    try:
        # Cover the metric and receipt inserts, the composite-key duplicate
        # lookup, and deletion of newly claimed receipts for terminal runs.
        await flush(keys, "committed")
        await flush(keys, "duplicate")
        async with test_session_factory.begin() as session:
            await session.execute(update(Run).values(status="completed"))
        await flush([uuid4() for _ in run_ids], "run_closed")

        async with test_session_factory() as session:
            assert (
                await session.scalar(select(func.count()).select_from(MetricFloat))
                == metric_count
            )
            assert (
                await session.scalar(select(func.count()).select_from(IngestionReceipt))
                == request_count
            )
        assert parameter_counts
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", check_parameters)


@pytest.mark.anyio
async def test_direct_post_and_live_update_follow_commit(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    run_id = await create_run(test_session_factory)
    url = f"/api/v1/runs/{run_id}/metrics"
    sockets: WebSocketsManager = main.app.state.ws_connection_manager
    entered = asyncio.Event()
    release = asyncio.Event()
    published = asyncio.Event()
    original_persist = persist_metrics
    live_rows: list[dict[str, object]] = []

    async def blocked_persist(
        session_factory: async_sessionmaker[AsyncSession],
        batch: Sequence[MetricWrite],
        *,
        series_cache: SeriesIdCache | None = None,
    ):
        entered.set()
        await release.wait()
        return await original_persist(session_factory, batch, series_cache=series_cache)

    async def check_publish(
        published_run: UUID, metrics: Sequence[MetricFloatResponse], *, last: bool
    ) -> None:
        assert last
        (point,) = metrics
        metric = point.model_dump(mode="json")
        assert published_run == run_id
        history = await client.get(url)
        assert metric in history.json()
        live_rows.append(metric)
        published.set()

    monkeypatch.setattr(processor, "persist_metrics", blocked_persist)
    monkeypatch.setattr(sockets, "publish_metric_batch", check_publish)

    async with asyncio.timeout(3):
        async with asyncio.TaskGroup() as tasks:
            post = tasks.create_task(post_metrics(client, url, json=metric_body(1)))
            try:
                await entered.wait()
                assert not post.done()
                assert not published.is_set()
                assert (await client.get(url)).json() == []
            finally:
                release.set()

        await published.wait()

    assert post.result().status_code == 201
    assert live_rows[0]["value"] == 0.5


@pytest.mark.anyio
async def test_failed_core_flush_rolls_back_and_writer_recovers(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    run_id = await create_run(test_session_factory)
    worker: TelemetryWorker = main.app.state.telemetry_worker
    sockets: WebSocketsManager = main.app.state.ws_connection_manager
    monkeypatch.setattr(worker, "batch_size", 2)
    live_rows: list[dict[str, object]] = []

    async def capture_publish(
        _run: UUID, metrics: Sequence[MetricFloatResponse], *, last: bool
    ) -> None:
        assert last
        (point,) = metrics
        metric = point.model_dump(mode="json")
        live_rows.append(metric)

    monkeypatch.setattr(sockets, "publish_metric_batch", capture_publish)
    async with test_session_factory.begin() as session:
        await session.execute(
            text(
                "CREATE TRIGGER fail_metric BEFORE INSERT ON metric "
                "WHEN (SELECT name FROM metric_series WHERE id = NEW.series_id) = 'reject' "
                "BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"
            )
        )

    url = f"/api/v1/runs/{run_id}/metrics"
    good_key = uuid4()
    async with asyncio.timeout(3):
        good, bad = await asyncio.gather(
            post_metrics(client, url, json=metric_body(1), key=good_key),
            post_metrics(client, url, json=metric_body(2, name="reject")),
        )
        assert good.status_code == bad.status_code == 500
        assert (await client.get(url)).json() == []
        assert live_rows == []

        recovered = await post_metrics(client, url, json=metric_body(1), key=good_key)
        assert recovered.status_code == 201


@pytest.mark.anyio
async def test_direct_metric_rejects_missing_run(client: AsyncClient):
    response = await post_metrics(
        client, f"/api/v1/runs/{uuid4()}/metrics", json=metric_body(1)
    )
    assert response.status_code == 404


@pytest.mark.anyio
@pytest.mark.parametrize("count", [0, 4097])
async def test_direct_metric_rejects_invalid_sample_counts(
    client: AsyncClient, count: int
):
    response = await post_metrics(
        client,
        f"/api/v1/runs/{uuid4()}/metrics",
        json={"step": 1, "metrics": [{"name": "loss", "value": 1}] * count},
    )
    assert response.status_code == 422


@pytest.mark.anyio
async def test_writer_shutdown_flushes_partial_batch(
    test_session_factory: async_sessionmaker[AsyncSession],
):
    run_id = await create_run(test_session_factory)
    worker = TelemetryWorker(
        batch_handler=partial(
            processor.process_telemetry_messages,
            session_factory=test_session_factory,
        ),
        flush_interval=30,
    )
    body = RunMetricsRequest.model_validate(metric_body(1))
    worker.start()

    pending = asyncio.create_task(worker.submit_metrics(run_id, body))
    await asyncio.sleep(0)
    await worker.stop(timeout=2)

    assert await pending == "committed"
    assert await worker.submit_metrics(run_id, body) == "unavailable"


@pytest.mark.anyio
async def test_response_validation_failure_rolls_back_metrics(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    run_id = await create_run(test_session_factory)
    url = f"/api/v1/runs/{run_id}/metrics"
    sockets: WebSocketsManager = main.app.state.ws_connection_manager
    published: list[dict[str, object]] = []
    validate = MetricFloatResponse.model_validate

    async def capture_publish(
        _run: UUID, metrics: Sequence[MetricFloatResponse], *, last: bool
    ) -> None:
        assert last
        (point,) = metrics
        metric = point.model_dump(mode="json")
        published.append(metric)

    def fail_validation(_row: object):
        return validate({})

    monkeypatch.setattr(sockets, "publish_metric_batch", capture_publish)
    with monkeypatch.context() as context:
        context.setattr(MetricFloatResponse, "model_validate", fail_validation)
        response = await post_metrics(client, url, json=metric_body(1))

    assert response.status_code == 500
    assert (await client.get(url)).json() == []
    assert published == []

    response = await post_metrics(client, url, json=metric_body(2))
    assert response.status_code == 201
    assert len((await client.get(url)).json()) == 1


async def send_sample(
    client: AsyncClient,
    run_id: UUID,
    key: UUID,
    direct: bool,
    step: int = 1,
    value: str | float = 0.5,
):
    body = metric_body(step, value=value)
    if direct:
        return await post_metrics(client, f"/api/v1/runs/{run_id}/metrics", body, key)
    message = await make_message(
        run_id, "metrics.batch", body, datetime(2026, 1, 1, tzinfo=UTC)
    )
    message["message_id"] = str(key)
    return await client.post("/api/v1/telemetry", json=message)


@pytest.mark.anyio
@pytest.mark.parametrize("direct", [True, False])
async def test_same_key_concurrent_retry_and_conflict(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    direct: bool,
):
    run_id = await create_run(test_session_factory)
    worker = main.app.state.telemetry_worker
    monkeypatch.setattr(worker, "batch_size", 2)
    key = uuid4()
    first, second = await asyncio.gather(
        send_sample(client, run_id, key, direct),
        send_sample(client, run_id, key, direct),
    )
    assert all(r.status_code in (200, 201) for r in (first, second))
    assert sorted(r.json()["duplicate"] for r in (first, second)) == [False, True]
    await worker.stop()
    worker.start()
    replay = await send_sample(client, run_id, key, direct)
    assert replay.status_code == 200 and replay.json()["duplicate"]
    conflict = await send_sample(client, run_id, key, direct, value=0.9)
    assert conflict.status_code == 409
    assert len((await client.get(f"/api/v1/runs/{run_id}/metrics")).json()) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("direct", [True, False])
async def test_slow_commit_retry(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    direct: bool,
):
    run_id = await create_run(test_session_factory)
    worker = main.app.state.telemetry_worker
    key = uuid4()
    entered = asyncio.Event()
    release = asyncio.Event()
    original_begin = test_session_factory.begin

    @asynccontextmanager
    async def delayed_commit():
        async with original_begin() as session:
            yield session
            entered.set()
            await release.wait()

    monkeypatch.setattr(test_session_factory, "begin", delayed_commit)
    monkeypatch.setattr(worker, "batch_size", 1)
    monkeypatch.setattr(main, "COMMIT_TIMEOUT", 0.25)
    request = asyncio.create_task(send_sample(client, run_id, key, direct))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert (await request).status_code == 503
        assert (await client.get(f"/api/v1/runs/{run_id}/metrics")).json() == []
    finally:
        release.set()
    await asyncio.wait_for(worker.join(), 2)
    monkeypatch.setattr(main, "COMMIT_TIMEOUT", 2.0)
    replay = await send_sample(client, run_id, key, direct)
    assert replay.status_code == 200 and replay.json()["duplicate"]
    assert len((await client.get(f"/api/v1/runs/{run_id}/metrics")).json()) == 1


@pytest.mark.anyio
async def test_full_shared_queue_returns_503(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    run_id = await create_run(test_session_factory)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def block(_items: list[TelemetryItem]):
        entered.set()
        await release.wait()

    worker = TelemetryWorker(batch_handler=block, max_queue_size=1, batch_size=1)
    monkeypatch.setattr(main.app.state, "telemetry_worker", worker)
    worker.start()
    message = TelemetryMessage.model_validate(
        await make_message(run_id, "metrics.batch", metric_body(1), datetime.now(UTC))
    )
    try:
        worker.submit(message)
        await asyncio.wait_for(entered.wait(), 1)
        worker.submit(message)
        for direct in (True, False):
            response = await send_sample(client, run_id, uuid4(), direct)
            assert response.status_code == 503
            assert response.headers["Retry-After"] == "1"
    finally:
        release.set()
        await worker.stop()


@pytest.mark.anyio
async def test_concurrent_reader_does_not_break_ingestion(
    client: AsyncClient, test_session_factory: async_sessionmaker[AsyncSession]
):
    run_id = await create_run(test_session_factory)
    async with test_session_factory() as reader:
        await reader.execute(text("BEGIN"))
        assert (
            await reader.execute(text("SELECT count(*) FROM metric"))
        ).scalar_one() == 0
        response = await send_sample(client, run_id, uuid4(), True)
        assert response.status_code == 201
        assert (
            await reader.execute(text("SELECT count(*) FROM metric"))
        ).scalar_one() == 0

    assert len((await client.get(f"/api/v1/runs/{run_id}/metrics")).json()) == 1


@pytest.mark.anyio
async def test_websocket_receives_only_committed_metrics_and_status(
    client: AsyncClient, test_session_factory: async_sessionmaker[AsyncSession]
):
    run_id = await create_run(test_session_factory)
    frames: asyncio.Queue[dict[str, object]] = asyncio.Queue()

    class Socket:
        async def accept(self):
            pass

        async def close(self, **_kwargs):
            pass

        async def send_text(self, payload: str):
            message = json.loads(payload)
            # This runs in the actual subscriber sender task.
            if message["type"] == "metric_update":
                async with test_session_factory() as session:
                    point = await session.get(MetricFloat, message["metric"]["id"])
                    assert point is not None
                    summary = await session.get(MetricCatalog, point.series_id)
                    assert summary is not None and summary.point_count >= 1
            else:
                async with test_session_factory() as session:
                    run = await session.get(Run, run_id)
                    assert run is not None and run.status == message["run"]["status"]
            frames.put_nowait(message)

    manager = main.app.state.ws_connection_manager
    socket = await manager.connect(run_id, cast(WebSocket, cast(object, Socket())))
    assert socket is not None
    key = uuid4()
    url = f"/api/v1/runs/{run_id}/metrics"
    body = {
        "step": 1,
        "metrics": [{"name": "loss", "value": 0.5}, {"name": "lr", "value": 0.01}],
    }
    assert (await post_metrics(client, url, body, key)).status_code == 201
    assert (await post_metrics(client, url, body, key)).json()["duplicate"]
    message = await make_message(
        run_id, "run.status", {"status": "completed"}, datetime.now(UTC)
    )
    assert (await client.post("/api/v1/telemetry", json=message)).status_code == 200
    assert (await client.post("/api/v1/telemetry", json=message)).json()["duplicate"]
    assert (await asyncio.wait_for(frames.get(), 2))["type"] == "metric_update"
    assert (await asyncio.wait_for(frames.get(), 2))["type"] == "metric_update"
    assert (await asyncio.wait_for(frames.get(), 2))["type"] == "run_status_update"
    await main.app.state.telemetry_worker.join()
    await socket.queue.join()
    assert frames.empty()


@pytest.mark.anyio
async def test_invalid_nan_body_and_value_string(
    client: AsyncClient, test_session_factory: async_sessionmaker[AsyncSession]
):
    run_id = await create_run(test_session_factory)
    url = f"/api/v1/runs/{run_id}/metrics"
    response = await client.post(
        url,
        content='{"step": NaN, "metrics": [{"name":"loss","value":NaN}]}',
        headers={"Content-Type": "application/json", "Idempotency-Key": str(uuid4())},
    )
    assert response.status_code == 422
    message = await make_message(
        run_id, "metrics.batch", metric_body(1), datetime.now(UTC)
    )
    message["sequence"] = float("nan")
    response = await client.post(
        "/api/v1/telemetry",
        content=json.dumps(message),
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 422
    assert (
        await send_sample(client, run_id, uuid4(), True, value="0.42")
    ).status_code == 422
    assert (
        await send_sample(client, run_id, uuid4(), False, value="invalid")
    ).status_code == 422


@pytest.mark.anyio
async def test_receipt_is_atomic_with_failed_rows(
    client: AsyncClient, test_session_factory: async_sessionmaker[AsyncSession]
):
    run_id = await create_run(test_session_factory)
    key = uuid4()
    url = f"/api/v1/runs/{run_id}/metrics"
    async with test_session_factory.begin() as session:
        await session.execute(
            text(
                "CREATE TRIGGER fail BEFORE INSERT ON metric BEGIN SELECT RAISE(ABORT, 'failure'); END"
            )
        )
    response = await post_metrics(client, url, metric_body(1), key)
    assert response.status_code == 500
    async with test_session_factory.begin() as session:
        assert (
            await session.get(
                IngestionReceipt,
                {"run_id": run_id, "scope": "metrics", "request_id": key},
            )
            is None
        )
        await session.execute(text("DROP TRIGGER fail"))
    response = await post_metrics(client, url, metric_body(1), key)
    assert response.status_code == 201


@pytest.mark.anyio
async def test_nonfinite_values_are_json_safe_and_cursor_advances(
    client: AsyncClient, test_session_factory: async_sessionmaker[AsyncSession]
):
    run_id = await create_run(test_session_factory)
    for step, value in enumerate(("nan", "inf", "-inf")):
        assert (
            await send_sample(client, run_id, uuid4(), True, step, value)
        ).status_code == 201
    response = await client.get(f"/api/v1/runs/{run_id}/metrics?after_id=0")

    def reject(token: str):
        pytest.fail(f"Invalid JSON token {token}")

    rows = json.loads(response.text, parse_constant=reject)
    assert [(row["value"], row["nonfinite"]) for row in rows] == [
        (None, 1),
        (None, 2),
        (None, 3),
    ]
    ids = [row["id"] for row in rows]
    assert ids == sorted(set(ids))
    page = await client.get(f"/api/v1/runs/{run_id}/metrics?after_id={ids[0]}")
    assert [row["id"] for row in page.json()] == ids[1:]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("original", "conflicting"), [("completed", "failed"), ("failed", "completed")]
)
async def test_conflicting_terminal_status_is_never_acknowledged(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    original: str,
    conflicting: str,
):
    run_id = await create_run(test_session_factory)
    url = "/api/v1/telemetry"
    original_message = await make_message(
        run_id, "run.status", {"status": original}, datetime.now(UTC)
    )
    rejected = await make_message(
        run_id, "run.status", {"status": conflicting}, datetime.now(UTC)
    )

    assert (await client.post(url, json=original_message)).status_code == 200
    for _ in range(2):
        assert (await client.post(url, json=rejected)).status_code == 409

    # Both a replay and a separate matching terminal event are valid.
    replay = await client.post(url, json=original_message)
    assert replay.status_code == 200 and replay.json()["duplicate"]
    matching = {**original_message, "message_id": str(uuid4())}
    assert (await client.post(url, json=matching)).status_code == 200

    async with test_session_factory() as session:
        receipt = await session.get(
            IngestionReceipt,
            {
                "request_id": UUID(rejected["message_id"]),
                "run_id": run_id,
                "scope": "telemetry",
            },
        )
        assert receipt is None

    assert (await client.get(f"/api/v1/runs/{run_id}")).json()["status"] == original


@pytest.mark.anyio
async def test_application_default_flush_interval(client: AsyncClient):
    assert main.app.state.telemetry_worker.flush_interval == 0.01


@pytest.mark.anyio
@pytest.mark.parametrize("terminal_status", ["completed", "failed"])
async def test_committed_running_status_can_be_retried_after_terminal_status(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    terminal_status: str,
):
    run_id = await create_run(test_session_factory)
    url = "/api/v1/telemetry"
    published: list[str] = []

    async def publish_status(_run_id: UUID, record: RunResponse) -> None:
        published.append(record.status)

    monkeypatch.setattr(
        main.app.state.ws_connection_manager, "publish_run_status", publish_status
    )
    running = await make_message(
        run_id, "run.status", {"status": "running"}, datetime.now(UTC)
    )
    matching = {**running, "message_id": str(uuid4())}
    terminal = await make_message(
        run_id, "run.status", {"status": terminal_status}, datetime.now(UTC)
    )

    for message in (running, matching, terminal):
        response = await client.post(url, json=message)
        assert response.status_code == 200
        assert response.json()["duplicate"] is False

    original = (await client.get(f"/api/v1/runs/{run_id}")).json()
    for message in (running, matching, terminal):
        response = await client.post(url, json=message)
        assert response.status_code == 200
        assert response.json()["duplicate"] is True

    # A changed payload with the same ID must still be rejected.
    conflicting = {**running, "payload": {"status": terminal_status}}
    assert (await client.post(url, json=conflicting)).status_code == 409

    assert (await client.get(f"/api/v1/runs/{run_id}")).json() == original
    assert original["status"] == terminal_status
    await main.app.state.telemetry_worker.join()
    assert published == ["running", terminal_status]

    async with test_session_factory() as session:
        for message, expected_status in (
            (running, "running"),
            (matching, "running"),
            (terminal, terminal_status),
        ):
            receipt = await session.get(
                IngestionReceipt, (UUID(message["message_id"]), run_id, "telemetry")
            )
            assert receipt is not None
            assert receipt.confirmed_status == expected_status


@pytest.mark.anyio
async def test_status_confirmation_rolls_back_with_failed_transaction(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    run_id = await create_run(test_session_factory)
    url = "/api/v1/telemetry"
    message = await make_message(
        run_id, "run.status", {"status": "running"}, datetime.now(UTC)
    )
    key = (UUID(message["message_id"]), run_id, "telemetry")
    async with test_session_factory.begin() as session:
        await session.execute(
            text(
                "CREATE TRIGGER reject_confirmation "
                "BEFORE UPDATE OF confirmed_status ON ingestion_receipt "
                "BEGIN SELECT RAISE(ABORT, 'confirmation rejected'); END"
            )
        )

    assert (await client.post(url, json=message)).status_code == 500
    async with test_session_factory.begin() as session:
        assert await session.get(IngestionReceipt, key) is None
        run = await session.get(Run, run_id)
        assert run is not None and run.status == "pending"
        await session.execute(text("DROP TRIGGER reject_confirmation"))

    response = await client.post(url, json=message)
    assert response.status_code == 200
    assert response.json()["duplicate"] is False
    async with test_session_factory() as session:
        receipt = await session.get(IngestionReceipt, key)
        assert receipt is not None and receipt.confirmed_status == "running"
        run = await session.get(Run, run_id)
        assert run is not None and run.status == "running"


@pytest.mark.anyio
@pytest.mark.parametrize("claimed_status", ["failed", "completed"])
async def test_preexisting_false_status_receipt_cannot_confirm_failure(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    claimed_status: str,
):
    from board.db.idempotency import claim_receipts

    run_id = await create_run(test_session_factory)
    url = "/api/v1/telemetry"
    completed = await make_message(
        run_id, "run.status", {"status": "completed"}, datetime.now(UTC)
    )
    assert (await client.post(url, json=completed)).status_code == 200

    claimed = await make_message(
        run_id, "run.status", {"status": claimed_status}, datetime.now(UTC)
    )
    receipt = processor.envelope_receipt(
        TelemetryMessage.model_validate(claimed),
        RunStatus.model_validate({"status": claimed_status}),
    )
    async with test_session_factory.begin() as session:
        assert await claim_receipts(session, [receipt]) == ["committed"]

    assert (await client.post(url, json=claimed)).status_code == 409
    assert (await client.get(f"/api/v1/runs/{run_id}")).json()["status"] == "completed"


@pytest.mark.anyio
async def test_failed_status_after_lost_completion_ack_is_rejected(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    run_id = await create_run(test_session_factory)
    url = "/api/v1/telemetry"
    completion = await make_message(
        run_id, "run.status", {"status": "completed"}, datetime.now(UTC)
    )
    worker: TelemetryWorker = main.app.state.telemetry_worker
    committed = asyncio.Event()
    release_response = asyncio.Event()
    original = processor.persist_status

    async def delay_acknowledgement(
        factory: async_sessionmaker[AsyncSession],
        message: TelemetryMessage,
        payload: RunStatus,
    ):
        result = await original(factory, message, payload)
        committed.set()
        await release_response.wait()
        return result

    monkeypatch.setattr(processor, "persist_status", delay_acknowledgement)
    monkeypatch.setattr(worker, "batch_size", 1)
    monkeypatch.setattr(main, "COMMIT_TIMEOUT", 0.25)

    request = asyncio.create_task(client.post(url, json=completion))
    try:
        await asyncio.wait_for(committed.wait(), 2)
        assert (await client.get(f"/api/v1/runs/{run_id}")).json()[
            "status"
        ] == "completed"
        assert (await request).status_code == 503
    finally:
        release_response.set()

    await asyncio.wait_for(worker.join(), 2)
    monkeypatch.setattr(main, "COMMIT_TIMEOUT", 2.0)

    failure = await make_message(
        run_id, "run.status", {"status": "failed"}, datetime.now(UTC)
    )
    assert (await client.post(url, json=failure)).status_code == 409

    replay = await client.post(url, json=completion)
    assert replay.status_code == 200 and replay.json()["duplicate"]
    assert (await client.get(f"/api/v1/runs/{run_id}")).json()["status"] == "completed"


@pytest.mark.anyio
@pytest.mark.parametrize("direct", [True, False])
@pytest.mark.parametrize("terminal_status", ["completed", "failed"])
async def test_terminal_run_rejects_new_metrics_and_accepts_committed_retries(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    direct: bool,
    terminal_status: str,
):
    run_id = await create_run(test_session_factory)
    key = uuid4()
    first = await send_sample(client, run_id, key, direct)
    assert first.status_code in (200, 201)
    assert first.json()["duplicate"] is False

    terminal = await make_message(
        run_id, "run.status", {"status": terminal_status}, datetime.now(UTC)
    )
    assert (await client.post("/api/v1/telemetry", json=terminal)).status_code == 200

    retry = await send_sample(client, run_id, key, direct)
    assert retry.status_code == 200 and retry.json()["duplicate"]
    conflict = await send_sample(client, run_id, key, direct, value=0.9)
    assert conflict.status_code == 409

    late_key = uuid4()
    # Two copies of a new request in one flush must both be rejected.
    worker: TelemetryWorker = main.app.state.telemetry_worker
    worker.batch_size = 2
    replies = await asyncio.gather(
        send_sample(client, run_id, late_key, direct, step=2),
        send_sample(client, run_id, late_key, direct, step=2),
    )
    assert all(response.status_code == 409 for response in replies)
    assert all(
        response.json()["detail"] == "Run is closed to new metrics"
        for response in replies
    )

    async with test_session_factory() as session:
        receipt = await session.get(
            IngestionReceipt, (late_key, run_id, "metrics" if direct else "telemetry")
        )
        assert receipt is None
    assert len((await client.get(f"/api/v1/runs/{run_id}/metrics")).json()) == 1


@pytest.mark.anyio
async def test_mixed_flush_accepts_open_run_and_rejects_closed_run(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    closed = await create_run(test_session_factory)
    opened = await create_run(test_session_factory)
    terminal = await make_message(
        closed, "run.status", {"status": "completed"}, datetime.now(UTC)
    )
    assert (await client.post("/api/v1/telemetry", json=terminal)).status_code == 200
    worker: TelemetryWorker = main.app.state.telemetry_worker
    worker.batch_size = 2

    rejected, accepted = await asyncio.gather(
        send_sample(client, closed, uuid4(), True),
        send_sample(client, opened, uuid4(), False),
    )
    assert rejected.status_code == 409
    assert accepted.status_code == 200
    assert (await client.get(f"/api/v1/runs/{closed}/metrics")).json() == []
    assert len((await client.get(f"/api/v1/runs/{opened}/metrics")).json()) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("direct", [True, False])
@pytest.mark.parametrize("boolean_value", [True, False])
async def test_boolean_metric_is_rejected(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    direct: bool,
    boolean_value: bool,
):
    run_id = await create_run(test_session_factory)
    response = await send_sample(client, run_id, uuid4(), direct, value=boolean_value)
    assert response.status_code == 422
    assert (await client.get(f"/api/v1/runs/{run_id}/metrics")).json() == []


@pytest.mark.anyio
async def test_metric_claim_checks_status_after_concurrent_terminal_commit(
    test_session_factory: async_sessionmaker[AsyncSession],
):
    from board.db.idempotency import make_receipt

    run_id = await create_run(test_session_factory)
    payload = RunMetricsRequest.model_validate(metric_body(1))
    receipt = make_receipt(run_id, "metrics", uuid4(), payload.model_dump())
    write = MetricWrite(receipt, payload, datetime.now(UTC))
    engine = test_session_factory.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    inserting = asyncio.Event()

    def observe_insert(_conn, _cursor, statement, _parameters, _context, _executemany):
        if statement.startswith("INSERT INTO ingestion_receipt"):
            inserting.set()

    event.listen(engine.sync_engine, "before_cursor_execute", observe_insert)
    pending = None
    try:
        async with test_session_factory.begin() as session:
            run = await session.get(Run, run_id)
            assert run is not None
            run.status = "completed"
            await session.flush()
            # The second transaction can read the old status in WAL mode, but
            # its receipt insert must wait for this terminal write to commit.
            pending = asyncio.create_task(
                persist_metrics(test_session_factory, [write])
            )
            await asyncio.wait_for(inserting.wait(), 2)

        outcomes, records = await asyncio.wait_for(pending, 2)
        assert outcomes == ["run_closed"]
        assert records == []
        async with test_session_factory() as session:
            assert (
                await session.get(
                    IngestionReceipt, (receipt.request_id, run_id, receipt.scope)
                )
                is None
            )
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", observe_insert)
        if pending is not None and not pending.done():
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)


@pytest.mark.anyio
async def test_hinted_request_commits_and_retries_identically(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    run_id = await create_run(test_session_factory)
    worker = main.app.state.telemetry_worker
    monkeypatch.setattr(worker, "flush_interval", 30.0)

    message = await make_message(
        run_id, "metrics.batch", metric_body(1), datetime.now(UTC)
    )
    message["extensions"] = {"board.flush": True}

    async with asyncio.timeout(3):
        first = await client.post("/api/v1/telemetry", json=message)
        retry = await client.post("/api/v1/telemetry", json=message)

    assert first.status_code == retry.status_code == 200
    assert first.json()["duplicate"] is False
    assert retry.json()["duplicate"] is True

    # Restore the ordinary interval for the deliberately unhinted request.
    monkeypatch.setattr(worker, "flush_interval", 0.01)
    changed = {**message, "extensions": {"board.flush": False}}
    conflict = await client.post("/api/v1/telemetry", json=changed)
    assert conflict.status_code == 409

    history = await client.get(f"/api/v1/runs/{run_id}/metrics")
    assert len(history.json()) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("count", [256, 768, 1000, 4096, 4097])
@pytest.mark.parametrize("direct", [True, False])
async def test_metric_request_boundaries(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    direct: bool,
    count: int,
):
    run_id = await create_run(test_session_factory)
    body: dict[str, Any] = {
        "step": 42,
        "metrics": [
            {"name": f"grad_norm/h.{i}.attn", "value": float(i)} for i in range(count)
        ],
    }
    url = f"/api/v1/runs/{run_id}/metrics"
    if direct:
        response = await post_metrics(client, url, body)
    else:
        envelope = await make_message(run_id, "metrics.batch", body, datetime.now(UTC))
        envelope["extensions"] = {"board.flush": True}
        response = await client.post("/api/v1/telemetry", json=envelope)

    if count > 4096:
        assert response.status_code == 422
        assert (await client.get(url)).json() == []
        return
    assert response.status_code == (201 if direct else 200)
    history = (await client.get(url)).json()
    assert len(history) == count
    assert {p["name"] for p in history} == {m["name"] for m in body["metrics"]}
    assert all(p["step"] == 42 for p in history)


@pytest.mark.anyio
async def test_pending_point_budget_returns_retryable_503(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    run_id = await create_run(test_session_factory)
    worker = main.app.state.telemetry_worker
    monkeypatch.setattr(worker, "max_pending_points", 1)
    body = {
        "step": 1,
        "metrics": [{"name": "loss", "value": 1.0}, {"name": "lr", "value": 0.1}],
    }
    message = await make_message(run_id, "metrics.batch", body, datetime.now(UTC))
    message["extensions"] = {"board.flush": True}
    result = await client.post("/api/v1/telemetry", json=message)
    assert result.status_code == 503
    assert result.headers["retry-after"] == "1"
    assert worker.pending_points == 0
    monkeypatch.setattr(worker, "max_pending_points", 2)
    retry = await client.post("/api/v1/telemetry", json=message)
    assert retry.status_code == 200 and retry.json()["duplicate"] is False


@pytest.mark.anyio
async def test_three_large_envelopes_split_at_transaction_limit(
    test_session_factory: async_sessionmaker[AsyncSession],
):
    run_id = await create_run(test_session_factory)
    async with test_session_factory() as session:
        engine = session.bind
    assert isinstance(engine, AsyncEngine)
    commits = 0

    def committed(_connection: Connection) -> None:
        nonlocal commits
        commits += 1

    points = [{"name": f"metric/{i}", "value": 1.0} for i in range(4096)]
    requests = [
        PendingMetrics(
            run_id,
            RunMetricsRequest.model_validate({"step": step, "metrics": points}),
            datetime.now(UTC),
            asyncio.get_running_loop().create_future(),
            uuid4(),
        )
        for step in range(3)
    ]
    event.listen(engine.sync_engine, "commit", committed)
    try:
        await processor.process_telemetry_messages(
            requests, session_factory=test_session_factory
        )
    finally:
        event.remove(engine.sync_engine, "commit", committed)
    assert commits == 2
    assert [item.result.result() for item in requests] == ["committed"] * 3
    async with test_session_factory() as session:
        counts = await session.execute(
            select(MetricFloat.step, func.count())
            .group_by(MetricFloat.step)
            .order_by(MetricFloat.step)
        )
        assert counts.all() == [(0, 4096), (1, 4096), (2, 4096)]


@pytest.mark.anyio
async def test_series_catalog_missing_and_empty_run(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    missing = await client.get(f"/api/v1/runs/{uuid4()}/series")
    assert missing.status_code == 404

    run_id = await create_run(test_session_factory)
    response = await client.get(f"/api/v1/runs/{run_id}/series")
    assert response.status_code == 200
    assert response.json() == {
        "run_id": str(run_id),
        "snapshot_id": 0,
        "series": [],
    }


@pytest.mark.anyio
async def test_late_point_advances_snapshot_without_changing_tile(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    run_id = await create_run(test_session_factory)
    other_id = await create_run(test_session_factory)
    base = f"/api/v1/runs/{run_id}"

    async def catalog():
        response = await client.get(f"{base}/series")
        assert response.status_code == 200
        return response.json()

    first = await post_metrics(client, f"{base}/metrics", metric_body(100, value=0.82))
    assert first.status_code == 201
    before = await catalog()
    first_id = before["snapshot_id"]
    winner = before["series"][0]
    assert winner["latest_id"] == first_id

    # IDs are shared across runs. A gap is legitimate.
    other_url = f"/api/v1/runs/{other_id}/metrics"
    assert (await post_metrics(client, other_url, metric_body(500))).status_code == 201
    assert await catalog() == before

    key = uuid4()
    late = metric_body(97, value="nan")
    assert (await post_metrics(client, f"{base}/metrics", late, key)).status_code == 201
    retry = await post_metrics(client, f"{base}/metrics", late, key)
    assert retry.json()["duplicate"] is True

    after = await catalog()
    page = (await client.get(f"{base}/metrics", params={"after_id": first_id})).json()
    assert len(page) == 1
    assert after["snapshot_id"] == page[0]["id"] > first_id
    assert after["series"] == [
        {
            **winner,
            "first_step": 97,
            "point_count": 2,
            "nonfinite_count": 1,
        }
    ]

    # A same-step correction wins by ID, including its nonfinite code.
    correction = await post_metrics(
        client, f"{base}/metrics", metric_body(100, value="-inf")
    )
    assert correction.status_code == 201
    corrected = await catalog()
    tile = corrected["series"][0]
    assert tile["latest_step"] == 100
    assert tile["latest_id"] == corrected["snapshot_id"]
    assert tile["latest_value"] is None
    assert tile["latest_nonfinite"] == 3
    assert tile["point_count"] == 3
    assert tile["nonfinite_count"] == 2


@pytest.mark.anyio
async def test_catalog_uses_one_select(
    test_session_factory: async_sessionmaker[AsyncSession],
):
    from board.db.catalog import read_run_catalog

    run_id = await create_run(test_session_factory)
    async with test_session_factory() as session:
        connection = await session.connection()
        statements: list[str] = []

        def capture(_conn, _cursor, sql, _params, _context, _many):
            if sql.lstrip().upper().startswith(("SELECT", "WITH")):
                statements.append(sql)

        event.listen(connection.sync_connection, "before_cursor_execute", capture)
        try:
            result = await read_run_catalog(session, run_id)
        finally:
            event.remove(connection.sync_connection, "before_cursor_execute", capture)

    assert result is not None
    assert len(statements) == 1


@pytest.mark.anyio
async def test_flush_hint_delivers_committed_batches_over_negotiated_websocket(
    client: AsyncClient, test_session_factory: async_sessionmaker[AsyncSession]
):
    run_id = await create_run(test_session_factory)
    incoming = asyncio.Queue()
    outgoing = asyncio.Queue()
    scope = {
        "type": "websocket",
        "path": f"/ws/runs/{run_id}",
        "query_string": b"batch=1",
        "headers": [],
        "scheme": "ws",
        "subprotocols": [],
    }
    incoming.put_nowait({"type": "websocket.connect"})
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        tasks.create_task(main.app(scope, incoming.get, outgoing.put))
        try:
            assert (await outgoing.get())["type"] == "websocket.accept"
            body = {
                "step": 7,
                "metrics": [{"name": f"m{i}", "value": float(i)} for i in range(513)],
            }
            envelope = await make_message(
                run_id, "metrics.batch", body, datetime.now(UTC)
            )
            envelope["extensions"] = {"board.flush": True}
            response = await client.post("/api/v1/telemetry", json=envelope)
            assert response.status_code == 200
            history = (
                await client.get(f"/api/v1/runs/{run_id}/metrics?limit=513")
            ).json()
            assert len(history) == 513
            for start, end in [(0, 256), (256, 512), (512, 513)]:
                packet = await outgoing.get()
                assert packet["type"] == "websocket.send"
                assert json.loads(packet["text"]) == {
                    "type": "metric_batch",
                    "run_id": str(run_id),
                    "metrics": history[start:end],
                    "through_id": history[end - 1]["id"],
                    "last": end == 513,
                }
        finally:
            incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})


@pytest.mark.anyio
@pytest.mark.parametrize("pinned", [False, True])
async def test_history_uses_two_selects_and_a_run_wide_cutoff(
    client, test_session_factory, pinned
):
    from board.api.history import HistoryRequest
    from board.db.history import read_history

    run_id = await create_run(test_session_factory)
    base = f"/api/v1/runs/{run_id}"

    for name in ["loss", "lr"]:
        response = await post_metrics(client, f"{base}/metrics", metric_body(1, name))
        assert response.status_code == 201

    catalog = (await client.get(f"{base}/series")).json()
    loss = next(s for s in catalog["series"] if s["name"] == "loss")
    assert loss["latest_id"] < catalog["snapshot_id"]

    body = HistoryRequest(
        series_ids=[loss["series_id"]],
        start_step=0,
        end_step=2,
        snapshot_id=catalog["snapshot_id"] if pinned else None,
    )
    statements = []

    def capture(_conn, _cursor, sql, _params, _context, _many):
        if sql.lstrip().upper().startswith(("SELECT", "WITH")):
            statements.append(sql.lower())

    async with test_session_factory() as session:
        conn = (await session.connection()).sync_connection
        event.listen(conn, "before_cursor_execute", capture)
        try:
            result = await read_history(session, run_id, body)
        finally:
            event.remove(conn, "before_cursor_execute", capture)

    assert result is not None
    assert result.snapshot_id == catalog["snapshot_id"]
    assert result.series[0].ids == [loss["latest_id"]]
    assert len(statements) == 2
    assert "metric_series" in statements[0]
    assert ("metric.id" in statements[0]) == (not pinned)
    assert "metric.id" in statements[1]


@pytest.mark.anyio
async def test_history_columns_and_raw_cursor(client, test_session_factory):
    run_id = await create_run(test_session_factory)
    base = f"/api/v1/runs/{run_id}"
    url = f"{base}/series/history"

    for step, name, value in [
        (8, "loss", 0.8),
        (3, "loss", 0.3),
        (12, "lr", 0.01),
        (3, "loss", 0.1),
        (4, "loss", "nan"),
        (5, "loss", "inf"),
        (6, "loss", "-inf"),
    ]:
        result = await post_metrics(
            client, f"{base}/metrics", metric_body(step, name, value)
        )
        assert result.status_code == 201

    catalog = (await client.get(f"{base}/series")).json()
    by_name = {s["name"]: s["series_id"] for s in catalog["series"]}
    loss, lr = by_name["loss"], by_name["lr"]

    body = {"series_ids": [lr, loss], "start_step": 3, "end_step": 8}
    result = await client.post(url, json=body)
    assert result.status_code == 200, result.text

    data = result.json()
    assert data["snapshot_id"] == catalog["snapshot_id"]
    assert data["resolution"] == "raw"
    empty, curve = data["series"]

    assert empty == {
        "series_id": lr,
        "steps": [],
        "values": [],
        "ids": [],
        "nonfinite": [],
    }
    assert curve["series_id"] == loss
    assert curve["steps"] == [3, 3, 4, 5, 6, 8]
    assert curve["values"] == [0.3, 0.1, None, None, None, 0.8]
    assert curve["nonfinite"] == [0, 0, 1, 2, 3, 0]

    page = (await client.get(f"{base}/metrics", params={"after_id": 0})).json()
    assert [p["step"] for p in page] == [8, 3, 12, 3, 4, 5, 6]
    assert curve["ids"] == [page[i]["id"] for i in [1, 3, 4, 5, 6, 0]]

    zero = await client.post(url, json={**body, "snapshot_id": 0})
    assert zero.json()["series"][1]["ids"] == []


@pytest.mark.anyio
async def test_history_ownership_and_limits(client, test_session_factory, monkeypatch):
    from board.db import history

    async def seed():
        rid = await create_run(test_session_factory)
        base = f"/api/v1/runs/{rid}"
        for step in (1, 2, 3):
            response = await post_metrics(client, f"{base}/metrics", metric_body(step))
            assert response.status_code == 201
        catalog = (await client.get(f"{base}/series")).json()
        return base, catalog["series"][0]["series_id"]

    base, key = await seed()
    _, foreign = await seed()
    url = f"{base}/series/history"
    body = {"series_ids": [key], "start_step": 1, "end_step": 2}

    for cutoff in [None, 0]:
        for ids in [[foreign], [key, foreign], [2**53 - 1]]:
            response = await client.post(
                url, json={**body, "series_ids": ids, "snapshot_id": cutoff}
            )
            assert response.status_code == 404

        response = await client.post(
            f"/api/v1/runs/{uuid4()}/series/history",
            json={**body, "snapshot_id": cutoff},
        )
        assert response.status_code == 404

    future = await client.post(url, json={**body, "snapshot_id": 2**53 - 1})
    assert future.status_code == 200
    assert future.json()["snapshot_id"] == 2**53 - 1
    assert future.json()["series"][0]["steps"] == [1, 2]

    monkeypatch.setattr(history, "MAX_POINTS", 2)
    assert (await client.post(url, json=body)).status_code == 200
    oversized = await client.post(url, json={**body, "end_step": 3})
    assert oversized.status_code == 413


@pytest.mark.anyio
async def test_history_full_batch_and_integer_boundary(
    client, test_session_factory, monkeypatch
):
    from board.db import history

    rid = await create_run(test_session_factory)
    base = f"/api/v1/runs/{rid}"
    url = f"{base}/series/history"
    body = {"series_ids": [1], "start_step": 0, "end_step": 0}

    assert (await client.post(url, json=body)).status_code == 404

    data = {
        "step": 0,
        "metrics": [{"name": f"layer_{i}", "value": float(i)} for i in range(32)],
    }
    assert (await post_metrics(client, f"{base}/metrics", data)).status_code == 201

    catalog = (await client.get(f"{base}/series")).json()
    ids = [s["series_id"] for s in reversed(catalog["series"])]
    response = await client.post(url, json={**body, "series_ids": ids})

    assert response.status_code == 200
    assert [c["series_id"] for c in response.json()["series"]] == ids
    assert all(c["steps"] == [0] for c in response.json()["series"])

    for change in [
        {"series_ids": ids * 2},
        {"series_ids": ids[:1] * 2},
        {"end_step": 2**53},
    ]:
        assert (await client.post(url, json={**body, **change})).status_code == 422

    async def overflow(session, run_id, request):
        return 2**53

    monkeypatch.setattr(history, "resolve_history_snapshot", overflow)
    response = await client.post(url, json={**body, "series_ids": ids})
    assert response.status_code == 409


@pytest.mark.anyio
async def test_history_concurrent_correction(client, test_session_factory, monkeypatch):
    from board.db import history

    run_id = await create_run(test_session_factory)
    base = f"/api/v1/runs/{run_id}"
    url = f"{base}/series/history"

    assert (
        await post_metrics(client, f"{base}/metrics", metric_body(9))
    ).status_code == 201

    catalog = (await client.get(f"{base}/series")).json()
    body = {
        "series_ids": [catalog["series"][0]["series_id"]],
        "start_step": 0,
        "end_step": 9,
    }

    original = history.resolve_history_snapshot
    ready, resume = asyncio.Event(), asyncio.Event()

    async def pause(session, rid, request):
        snapshot = await original(session, rid, request)
        ready.set()
        await resume.wait()
        return snapshot

    with monkeypatch.context() as patch:
        patch.setattr(history, "resolve_history_snapshot", pause)

        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            pending = group.create_task(client.post(url, json=body))
            try:
                await ready.wait()
                response = await post_metrics(
                    client, f"{base}/metrics", metric_body(3, value=0.1)
                )
                assert response.status_code == 201
            finally:
                resume.set()

    initial = pending.result().json()
    assert initial["snapshot_id"] == catalog["snapshot_id"]
    assert initial["series"][0]["steps"] == [9]

    pinned = await client.post(
        url, json={**body, "snapshot_id": catalog["snapshot_id"]}
    )
    assert pinned.json() == initial

    current = (await client.post(url, json=body)).json()
    assert current["series"][0]["steps"] == [3, 9]
    assert current["snapshot_id"] > initial["snapshot_id"]

    page = (
        await client.get(
            f"{base}/metrics",
            params={"after_id": initial["snapshot_id"]},
        )
    ).json()
    assert [p["id"] for p in page] == [current["snapshot_id"]]


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["m4", "minmax"])
async def test_reduced_history_overflow_order_corrections_and_binary(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    method: str,
):
    import struct

    from board.api.history_binary import MEDIA_TYPE
    from board.db import history

    rid = await create_run(test_session_factory)
    base = f"/api/v1/runs/{rid}"
    url = f"{base}/series/history"

    async def write(step, value, name="loss"):
        resp = await post_metrics(
            client, f"{base}/metrics", metric_body(step, name, value)
        )
        assert resp.status_code == 201

    for step, value in [
        (10, 2.0),
        (11, 99.0),
        (12, "nan"),
        (13, -1.0),
        (14, "inf"),
        (15, 4.0),
        (16, "-inf"),
        (17, 3.0),
    ]:
        await write(step, value)
    await write(20, 1.0, "lr")
    catalog = (await client.get(f"{base}/series")).json()
    by_name = {s["name"]: s["series_id"] for s in catalog["series"]}
    ids = [by_name["lr"], by_name["loss"]]
    raw = {"series_ids": ids, "start_step": 10, "end_step": 17}
    body = {
        **raw,
        "resolution": method,
        "points_per_series": 4 if method == "m4" else 2,
    }
    await write(11, 0.0)
    await write(14, 0.5)
    full = (await client.post(url, json=raw)).json()["series"][1]
    assert full["steps"] == [10, 11, 11, 12, 13, 14, 14, 15, 16, 17]
    monkeypatch.setattr(history, "MAX_POINTS", 2)
    assert (await client.post(url, json=raw)).status_code == 413
    assert (await client.post(url + "?encoding=f64", json=raw)).status_code == 422
    assert (
        await client.post(url, json={**body, "series_ids": [max(ids) + 1]})
    ).status_code == 404
    assert (
        await client.post(url, json={**body, "points_per_series": 1})
    ).status_code == 422

    pinned = await client.post(
        url, json={**body, "snapshot_id": catalog["snapshot_id"]}
    )
    assert pinned.status_code == 200, pinned.text
    old = pinned.json()["series"][1]
    assert old["steps"] == ([10, 11, 13, 17] if method == "m4" else [11, 13])
    assert [a["kind"] for a in old["anomalies"]] == [1, 2, 3]
    current = (await client.post(url, json=body)).json()
    assert current["resolution"] == method
    assert current["bucket_width"] == 8
    empty, col = current["series"]
    assert empty["series_id"] == ids[0] and not empty["ids"]
    assert col["series_id"] == ids[1]
    picks = [0, 4, 7, 9] if method == "m4" else [4, 7]
    assert col["steps"] == [full["steps"][i] for i in picks]
    assert col["ids"] == [full["ids"][i] for i in picks]
    assert col["values"] == [full["values"][i] for i in picks]
    assert col["break_before"] == (
        [False, True, False, True] if method == "m4" else [False, False]
    )
    assert [a["kind"] for a in col["anomalies"]] == [1, 3]
    blank = await client.post(url, json={**body, "snapshot_id": 0})
    assert all(s["steps"] == [] for s in blank.json()["series"])

    binary = await client.post(url + "?encoding=f64", json=body)
    assert binary.headers["content-type"] == MEDIA_TYPE
    buf = binary.content
    tag, size = struct.unpack_from("<4sI", buf)
    assert tag == b"TBH1"
    decoded = json.loads(buf[8 : 8 + size])
    offset = 8 + ((size + 7) // 8) * 8
    for series in decoded["series"]:
        n = len(series["ids"])
        for key in ("steps", "values"):
            series[key] = list(struct.unpack_from(f"<{n}d", buf, offset))
            offset += n * 8
    assert offset == len(buf)
    assert decoded == current


@pytest.mark.anyio
async def test_history_driver_streams_all_rows_in_order_and_propagates_errors(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
):
    from threading import get_ident

    from board.db import history, reducer

    rid = await create_run(test_session_factory)
    base = f"/api/v1/runs/{rid}"
    for step in [1, 3, 1, 2, 4]:
        assert (
            await post_metrics(client, f"{base}/metrics", metric_body(step))
        ).status_code == 201
    catalog = (await client.get(f"{base}/series")).json()
    key = catalog["series"][0]["series_id"]
    url = f"{base}/series/history"
    body = {
        "series_ids": [key],
        "start_step": 1,
        "end_step": 4,
        "resolution": "m4",
        "points_per_series": 4,
    }
    main_thread = get_ident()
    events = []

    class Probe:
        def __init__(self, *args):
            pass

        def feed_chunk(self, rows):
            assert get_ident() != main_thread
            assert all(type(row) is tuple for row in rows)
            events.append([row[1] for row in rows])

        def finish(self):
            assert get_ident() != main_thread
            events.append("finish")
            return {}

    original = history.stream_reduce_history

    async def small(stmt, body, session):
        return await original(stmt, body, session, batch_size=1)

    monkeypatch.setattr(history, "stream_reduce_history", small)
    monkeypatch.setattr(reducer, "Reducer", Probe)
    monkeypatch.setattr(history, "MAX_POINTS", 1)
    response = await client.post(url, json=body)
    assert response.status_code == 200
    assert events == [[1], [1], [2], [3], [4], "finish"]

    class Broken(Probe):
        def feed_chunk(self, rows):
            raise RuntimeError("broken bucket")

    monkeypatch.setattr(reducer, "Reducer", Broken)
    events.clear()
    with pytest.raises(RuntimeError, match="broken bucket"):
        await client.post(url, json=body)
    assert not events
    assert (await client.get(f"{base}/series")).status_code == 200


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["m4", "minmax"])
async def test_recovered_dirty_buckets_match_a_fresh_reduction(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    method: str,
):
    """A pinned chart plus corrections must agree with a new read at the same cutoff."""
    run_id = await create_run(test_session_factory)
    base = f"/api/v1/runs/{run_id}"
    url = f"{base}/series/history"

    async def write(step, value):
        result = await post_metrics(
            client, f"{base}/metrics", metric_body(step, value=value)
        )
        assert result.status_code == 201

    for step, value in [
        (0, 1.0),
        (2, 8.0),
        (3, 7.0),
        (4, -2.0),
        (7, 1.0),
        (9, 2.0),
        (17, 3.0),
    ]:
        await write(step, value)
    catalog = (await client.get(f"{base}/series")).json()
    cursor = catalog["snapshot_id"]
    series_id = catalog["series"][0]["series_id"]
    picks = 4 if method == "m4" else 2
    body = {
        "series_ids": [series_id],
        "start_step": 0,
        "end_step": 23,
        "resolution": method,
        "points_per_series": 3 * picks,
    }

    async def read(**overrides):
        resp = await client.post(url, json={**body, **overrides})
        assert resp.status_code == 200, resp.text
        return resp.json()["series"][0]

    original = await read(snapshot_id=cursor)
    for step, value in [
        (2, -3.0),
        (2, 0.0),
        (8, "nan"),
        (10, 42.0),
        (17, "-inf"),
        (27, 15.0),
    ]:
        await write(step, value)
    cutoff = (await client.get(f"{base}/series")).json()["snapshot_id"]
    assert await read(snapshot_id=cursor) == original

    dirty = set()
    while cursor < cutoff:
        page = (
            await client.get(f"{base}/metrics", params={"after_id": cursor, "limit": 2})
        ).json()
        assert page
        for point in page:
            if point["step"] <= 23:
                dirty.add(point["step"] // 8)
            cursor = point["id"]
    assert dirty == {0, 1, 2}

    rebuilt = []
    anomalies = []
    for bucket in sorted(dirty):
        window = await read(
            start_step=8 * bucket,
            end_step=8 * bucket + 7,
            points_per_series=picks,
            snapshot_id=cutoff,
        )
        rebuilt.extend(
            zip(window["steps"], window["ids"], window["values"], strict=True)
        )
        anomalies.extend({**a, "bucket": bucket} for a in window["anomalies"])
    full = await read(snapshot_id=cutoff)
    assert rebuilt == list(zip(full["steps"], full["ids"], full["values"], strict=True))
    assert anomalies == full["anomalies"]
    assert 7.0 in full["values"] and 8.0 not in full["values"]
    first_after_gap = next(i for i, step in enumerate(full["steps"]) if step > 8)
    assert full["break_before"][first_after_gap]

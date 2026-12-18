"""
E2E tests

1. Send POST with metrics, retrieve them back. Tests persistance and endpoints
2. Send POST with run.start and run.end and with metrics, check if run is persisted correctly
3. Send incorrect messages and then send correct to see if everything is ok
"""

import asyncio
import time
from collections.abc import AsyncGenerator, Sequence
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi import WebSocketDisconnect
from httpx2 import ASGITransport, AsyncClient
from sqlalchemy import Connection, event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from board import main
from board.api.schemas import MetricFloatResponse, RunMetricsRequest
from board.db.database import TelemetryBase, get_db
from board.db.models import Experiment, MetricFloat, Run
from board.db.writer import MetricWrite, persist_metrics
from board.telemetry import processor
from board.telemetry.connections import WebSocketsManager
from board.telemetry.worker import TelemetryWorker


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

    @event.listens_for(engine.sync_engine, "connect")
    def enable_foreign_keys(connection, _record):
        cursor = connection.cursor()
        try:
            cursor.execute("PRAGMA foreign_keys=ON")
        finally:
            cursor.close()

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

        async def send_json(self, message: dict[str, object]) -> None:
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

    assert response.status_code == 202
    assert response.json()["status"] == "accepted"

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

    assert response.status_code == 202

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

    assert response.status_code == 202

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

    assert response.status_code == 202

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

    assert response.status_code == 202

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

    assert response.status_code == 202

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
                client.post(
                    f"/api/v1/runs/{run_id}/metrics", json=metric_body(1, value="nan")
                ),
                client.post("/api/v1/telemetry", json=message),
            )
            assert first.status_code == 201
            assert second.status_code == 202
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


def metric_body(step: int, name: str = "loss", value: str | float = 0.5):
    return {"step": step, "metrics": [{"name": name, "value": value}]}


@pytest.mark.anyio
async def test_direct_requests_share_one_core_commit(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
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
                client.post(url, json=metric_body(1, value="nan")),
                client.post(url, json=metric_body(2)),
            )
    finally:
        event.remove(bind.sync_engine, "commit", count_commit)

    for response in (first, second):
        assert response.status_code == 201
        assert response.json() == {"status": "committed", "inserted": 1}
    assert commits == 1

    response = await client.get(url)
    assert [
        (row["step"], row["value"], row["nonfinite"]) for row in response.json()
    ] == [(1, None, 1), (2, 0.5, 0)]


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
        session_factory: async_sessionmaker[AsyncSession], batch: Sequence[MetricWrite]
    ):
        entered.set()
        await release.wait()
        return await original_persist(session_factory, batch)

    async def check_publish(published_run: UUID, metric: dict[str, object]) -> None:
        assert published_run == run_id
        history = await client.get(url)
        assert metric in history.json()
        live_rows.append(metric)
        published.set()

    monkeypatch.setattr(processor, "persist_metrics", blocked_persist)
    monkeypatch.setattr(sockets, "publish_metric", check_publish)

    async with asyncio.timeout(3):
        async with asyncio.TaskGroup() as tasks:
            post = tasks.create_task(client.post(url, json=metric_body(1)))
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

    async def capture_publish(_run: UUID, metric: dict[str, object]) -> None:
        live_rows.append(metric)

    monkeypatch.setattr(sockets, "publish_metric", capture_publish)
    async with test_session_factory.begin() as session:
        await session.execute(
            text(
                "CREATE TRIGGER fail_metric BEFORE INSERT ON metric "
                "WHEN NEW.name = 'reject' "
                "BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"
            )
        )

    url = f"/api/v1/runs/{run_id}/metrics"
    async with asyncio.timeout(3):
        good, bad = await asyncio.gather(
            client.post(url, json=metric_body(1)),
            client.post(url, json=metric_body(2, name="reject")),
        )
        assert good.status_code == bad.status_code == 503
        assert (await client.get(url)).json() == []
        assert live_rows == []

        recovered = await client.post(url, json=metric_body(3))
        assert recovered.status_code == 201


@pytest.mark.anyio
async def test_direct_metric_rejects_missing_run(client: AsyncClient):
    response = await client.post(f"/api/v1/runs/{uuid4()}/metrics", json=metric_body(1))
    assert response.status_code == 404


@pytest.mark.anyio
@pytest.mark.parametrize("count", [0, 257])
async def test_direct_metric_rejects_invalid_sample_counts(
    client: AsyncClient, count: int
):
    response = await client.post(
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

    async def capture_publish(_run: UUID, metric: dict[str, object]) -> None:
        published.append(metric)

    def fail_validation(_row: object):
        return validate({})

    monkeypatch.setattr(sockets, "publish_metric", capture_publish)
    with monkeypatch.context() as context:
        context.setattr(MetricFloatResponse, "model_validate", fail_validation)
        response = await client.post(url, json=metric_body(1))

    assert response.status_code == 500
    assert (await client.get(url)).json() == []
    assert published == []

    response = await client.post(url, json=metric_body(2))
    assert response.status_code == 201
    assert len((await client.get(url)).json()) == 1

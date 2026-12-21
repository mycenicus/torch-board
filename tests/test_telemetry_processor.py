import asyncio
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from board.api.schemas import MetricFloatRequest, RunMetricsRequest
from board.db.database import TelemetryBase
from board.db.models import Experiment, MetricFloat, Run
from board.telemetry.processor import (
    RunStatusConflictError,
    UnknownRunError,
    process_telemetry_message,
    process_telemetry_messages,
)
from board.telemetry.protocol import TelemetryMessage, TelemetrySource
from board.telemetry.worker import PendingMetrics, WriteResult


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def test_session_factory(
    tmp_path: Path,
) -> AsyncGenerator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'processor.db'}")

    factory = async_sessionmaker(bind=engine)

    async with engine.begin() as conn:
        await conn.run_sync(TelemetryBase.metadata.create_all)

    try:
        yield factory
    finally:
        await engine.dispose()


@pytest.fixture
async def existing_run(test_session_factory: async_sessionmaker[AsyncSession]) -> Run:
    async with test_session_factory.begin() as session:
        experiment = Experiment(name="Test experiment")
        run = Run(experiment=experiment, name="Run 1", model_name="transformer")
        session.add(run)
        await session.flush()

        run_id = run.id

    return Run(id=run_id, name="Run 1", model_name="transformer")


@pytest.mark.anyio
async def get_run(
    test_session_factory: async_sessionmaker[AsyncSession], run_id: UUID
) -> Run:
    async with test_session_factory() as session:
        run = await session.get(Run, run_id)
        assert run is not None
        return run


def make_message_metrics_batch(run_id: UUID) -> TelemetryMessage:
    return TelemetryMessage(
        protocol_version="0.3",
        message_id=uuid4(),
        run_id=run_id,
        source=TelemetrySource(machine_id="some-machine"),
        sequence=1,
        event_type="metrics.batch",
        payload={
            "step": 10,
            "metrics": [
                {"name": "loss", "value": 0.42},
                {"name": "lr", "value": 0.001},
            ],
        },
    )


def make_message_run_status(
    run_id: UUID, timestamp: datetime, status: str
) -> TelemetryMessage:
    return TelemetryMessage(
        protocol_version="0.3",
        message_id=uuid4(),
        timestamp=timestamp,
        run_id=run_id,
        source=TelemetrySource(machine_id="some-machine"),
        sequence=1,
        event_type="run.status",
        payload={"status": status},
    )


@pytest.mark.anyio
async def test_persists_multiple_metrics(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    message = make_message_metrics_batch(existing_run.id)

    await process_telemetry_message(message, test_session_factory)

    async with test_session_factory() as session:
        stmt = await session.scalars(select(MetricFloat).order_by(MetricFloat.id))
        metrics = stmt.all()

        assert len(metrics) == 2
        assert metrics[0].name == "loss"
        assert metrics[0].value == pytest.approx(0.42)
        assert metrics[0].step == 10
        assert metrics[0].run_id == existing_run.id

        assert metrics[1].name == "lr"
        assert metrics[1].value == pytest.approx(0.001)
        assert metrics[1].step == 10
        assert metrics[1].run_id == existing_run.id


@pytest.mark.anyio
async def test_publishes_metrics_only_after_they_are_committed(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    message = make_message_metrics_batch(existing_run.id)
    published_ids: list[int] = []

    class VerifyingConnectionManager:
        async def publish_metric(self, run_id: UUID, metric: dict[str, object]) -> None:
            assert run_id == existing_run.id
            metric_id = metric["id"]
            assert isinstance(metric_id, int)

            async with test_session_factory() as session:
                stored_metric = await session.get(MetricFloat, metric_id)

            assert stored_metric is not None
            published_ids.append(metric_id)

    await process_telemetry_message(
        message,
        test_session_factory,
        # pyrefly: ignore[bad-argument-type]
        VerifyingConnectionManager(),  # pyright: ignore[reportArgumentType]
    )

    assert len(published_ids) == 2


@pytest.mark.anyio
async def test_unknown_run_is_not_persisted(
    test_session_factory: async_sessionmaker[AsyncSession],
):
    message = make_message_metrics_batch(uuid4())

    with pytest.raises(UnknownRunError):
        await process_telemetry_message(message, test_session_factory)

    async with test_session_factory() as session:
        metrics = (await session.scalars(select(MetricFloat))).all()
        assert metrics == []


@pytest.mark.anyio
async def test_metrics_are_associated_with_correct_run(
    test_session_factory: async_sessionmaker[AsyncSession],
):
    """
    Creates 2 runs with same metrics, makes sure if we pass a message with uuid
    of second run, then metrics in DB are associated with that run exactly,
    after message is processed
    """
    async with test_session_factory.begin() as session:
        experiment = Experiment(name="Test experiment")

        run1 = Run(experiment=experiment, name="Run 1", model_name="transformer")
        run2 = Run(experiment=experiment, name="Run 2", model_name="transformer")

        session.add_all([run1, run2])
        await session.flush()

        run1_id = run1.id
        run2_id = run2.id

    message = make_message_metrics_batch(run2_id)

    await process_telemetry_message(message, test_session_factory)

    async with test_session_factory() as session:
        metrics = (await session.scalars(select(MetricFloat))).all()

        assert len(metrics) == 2
        assert all(metric.run_id == run2_id for metric in metrics)
        assert all(metric.run_id != run1_id for metric in metrics)


@pytest.mark.anyio
async def test_pending_runs_become_running(
    existing_run: Run, test_session_factory: async_sessionmaker[AsyncSession]
):
    timestamp = datetime(2032, 11, 11, 11, 11, tzinfo=UTC)
    message = make_message_run_status(existing_run.id, timestamp, "running")

    await process_telemetry_message(message, test_session_factory)

    run = await get_run(test_session_factory, existing_run.id)

    assert run.status == "running"
    assert run.started_at == timestamp
    assert run.finished_at is None


@pytest.mark.parametrize("status", ["completed", "failed"])
@pytest.mark.anyio
async def test_pending_run_can_finish_without_start(
    existing_run: Run,
    test_session_factory: async_sessionmaker[AsyncSession],
    status: str,
):
    timestamp = datetime(2032, 11, 11, 11, 11, tzinfo=UTC)
    message = make_message_run_status(existing_run.id, timestamp, status)

    await process_telemetry_message(message, test_session_factory)

    run = await get_run(test_session_factory, existing_run.id)

    assert run.status == status
    assert run.started_at is None
    assert run.finished_at == timestamp


@pytest.mark.parametrize("status", ["completed", "failed"])
@pytest.mark.anyio
async def test_pending_run_can_finish(
    existing_run: Run,
    test_session_factory: async_sessionmaker[AsyncSession],
    status: str,
):
    started_at = datetime(2032, 11, 11, 11, 0, tzinfo=UTC)
    message_start = make_message_run_status(existing_run.id, started_at, "running")

    await process_telemetry_message(message_start, test_session_factory)

    finished_at = datetime(2032, 11, 11, 11, 11, tzinfo=UTC)
    message_finish = make_message_run_status(existing_run.id, finished_at, status)

    await process_telemetry_message(message_finish, test_session_factory)

    run = await get_run(test_session_factory, existing_run.id)

    assert run.status == status
    assert run.started_at == started_at
    assert run.finished_at == finished_at


@pytest.mark.anyio
async def test_repeated_running_does_not_overwrite_started_at(
    existing_run: Run, test_session_factory: async_sessionmaker[AsyncSession]
):
    started_at = datetime(2032, 11, 11, 0, 0, tzinfo=UTC)
    message1 = make_message_run_status(existing_run.id, started_at, "running")

    await process_telemetry_message(message1, test_session_factory)

    some_timestamp = datetime(2032, 11, 11, 11, tzinfo=UTC)
    message2 = make_message_run_status(existing_run.id, some_timestamp, "running")

    await process_telemetry_message(message2, test_session_factory)

    run = await get_run(test_session_factory, existing_run.id)

    assert run.status == "running"
    assert run.started_at == started_at


@pytest.mark.parametrize(
    ("initial_status", "incoming_status"),
    [
        ("completed", "running"),
        ("completed", "failed"),
        ("completed", "completed"),
        ("failed", "running"),
        ("failed", "completed"),
        ("failed", "failed"),
    ],
)
@pytest.mark.anyio
async def test_run_terminal_status_cannot_be_changed(
    existing_run: Run,
    test_session_factory: async_sessionmaker[AsyncSession],
    initial_status: str,
    incoming_status: str,
):
    original_timestamp = datetime(2032, 11, 11, 0, 0, tzinfo=UTC)
    message1 = make_message_run_status(
        existing_run.id, original_timestamp, initial_status
    )

    await process_telemetry_message(message1, test_session_factory)

    incoming_timestamp = datetime(2032, 11, 11, 11, 11, tzinfo=UTC)
    message2 = make_message_run_status(
        existing_run.id, incoming_timestamp, incoming_status
    )

    if incoming_status == initial_status:
        await process_telemetry_message(message2, test_session_factory)
    else:
        with pytest.raises(RunStatusConflictError):
            await process_telemetry_message(message2, test_session_factory)

    run = await get_run(test_session_factory, existing_run.id)

    assert run.status == initial_status
    assert run.finished_at == original_timestamp


@pytest.mark.anyio
async def test_unknown_run(
    test_session_factory: async_sessionmaker[AsyncSession],
):
    timestamp = datetime(2032, 11, 11, 0, 0, tzinfo=UTC)
    message = make_message_run_status(
        UUID("00000000-0000-0000-0000-000000000001"), timestamp, "running"
    )

    with pytest.raises(UnknownRunError):
        await process_telemetry_message(message, test_session_factory)


@pytest.mark.anyio
async def test_failed_flush_rolls_back_prior_rows_and_later_flush_commits(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    async with test_session_factory.begin() as session:
        await session.execute(
            text(
                "CREATE TRIGGER fail_metric_write BEFORE INSERT ON metric "
                "WHEN NEW.name = 'fail-write' BEGIN SELECT RAISE(ABORT, 'failed'); END"
            )
        )

    valid = make_message_metrics_batch(existing_run.id)
    invalid = valid.model_copy(
        update={
            "message_id": uuid4(),
            "payload": {"step": 11, "metrics": [{"name": "fail-write", "value": 1}]},
        }
    )
    await process_telemetry_messages([valid, invalid], test_session_factory)
    async with test_session_factory() as session:
        assert (await session.scalars(select(MetricFloat))).all() == []

    unknown = make_message_metrics_batch(uuid4())
    await process_telemetry_messages([unknown, valid], test_session_factory)
    async with test_session_factory() as session:
        assert len((await session.scalars(select(MetricFloat))).all()) == 2


@pytest.mark.anyio
async def test_status_event_is_a_commit_boundary_for_metrics(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    seen: list[tuple[object, str]] = []

    class VerifyingConnectionManager:
        async def publish_metric(self, run_id: UUID, metric: dict[str, object]) -> None:
            async with test_session_factory() as reader:
                run = await reader.get(Run, run_id)
                assert run is not None
                seen.append((metric["step"], run.status))

        async def publish_run_status(
            self, _run_id: UUID, run: dict[str, object]
        ) -> None:
            seen.append(("status", str(run["status"])))

    run_id = existing_run.id
    first = make_message_metrics_batch(run_id)
    running = make_message_run_status(run_id, datetime.now(UTC), "running")
    last = first.model_copy(
        update={"message_id": uuid4(), "payload": {**first.payload, "step": 11}}
    )
    outcome: asyncio.Future[WriteResult] = asyncio.get_running_loop().create_future()
    direct = PendingMetrics(
        run_id,
        RunMetricsRequest(
            step=10, metrics=[MetricFloatRequest(name="direct", value=0.5)]
        ),
        datetime.now(UTC),
        outcome,
    )

    await process_telemetry_messages(
        [first, direct, running, last],
        test_session_factory,
        VerifyingConnectionManager(),  # pyright: ignore[reportArgumentType]
    )

    assert outcome.result() == "committed"
    assert seen == [
        (10, "pending"),
        (10, "pending"),
        (10, "pending"),
        ("status", "running"),
        (11, "running"),
        (11, "running"),
    ]

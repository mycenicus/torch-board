import asyncio
from collections.abc import AsyncGenerator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import event, func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from board.api.schemas import (
    MetricFloatRequest,
    MetricFloatResponse,
    RunMetricsRequest,
    RunResponse,
)
from board.db.database import DBLimits, TelemetryBase, sqlite_limits
from board.db.idempotency import make_receipt
from board.db.models import (
    Experiment,
    IngestionReceipt,
    MetricCatalog,
    MetricFloat,
    MetricSeries,
    Run,
)
from board.db.writer import (
    MetricWrite,
    SeriesIdCache,
    insert_metric_rows,
    persist_metrics,
)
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
        metrics = (
            await session.execute(
                select(
                    MetricSeries.name,
                    MetricSeries.run_id,
                    MetricFloat.value,
                    MetricFloat.step,
                )
                .join_from(MetricFloat, MetricSeries)
                .order_by(MetricFloat.id)
            )
        ).all()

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
        async def publish_metric_batch(
            self, run_id: UUID, metrics: Sequence[MetricFloatResponse], *, last: bool
        ) -> None:
            assert last
            for metric in metrics:
                assert run_id == existing_run.id
                metric_id = metric.id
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
        metrics = (
            await session.execute(
                select(MetricSeries.run_id).select_from(MetricFloat).join(MetricSeries)
            )
        ).all()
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
        metrics = (
            await session.execute(
                select(MetricSeries.run_id).select_from(MetricFloat).join(MetricSeries)
            )
        ).all()

        assert len(metrics) == 2
        assert all(metric.run_id == run2_id for metric in metrics)
        assert all(metric.run_id != run1_id for metric in metrics)

    await process_telemetry_message(
        make_message_metrics_batch(run1_id), test_session_factory
    )
    async with test_session_factory() as session:
        summaries = await session.execute(
            select(
                MetricSeries.run_id, MetricSeries.name, MetricCatalog.point_count
            ).join_from(MetricCatalog, MetricSeries)
        )
        assert set(summaries.all()) == {
            (run_id, name, 1)
            for run_id in (run1_id, run2_id)
            for name in ("loss", "lr")
        }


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
                "WHEN (SELECT name FROM metric_series WHERE id = NEW.series_id) = 'fail-write' BEGIN SELECT RAISE(ABORT, 'failed'); END"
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
        async def publish_metric_batch(
            self, run_id: UUID, metrics: Sequence[MetricFloatResponse], *, last: bool
        ) -> None:
            assert last
            for metric in metrics:
                async with test_session_factory() as reader:
                    run = await reader.get(Run, run_id)
                    assert run is not None
                    seen.append((metric.step, run.status))

        async def publish_run_status(self, _run_id: UUID, run: RunResponse) -> None:
            seen.append(("status", run.status))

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


def catalog_write(run_id: UUID, step: int, value: float) -> MetricWrite:
    payload = RunMetricsRequest(
        step=step, metrics=[MetricFloatRequest(name="loss", value=value)]
    )
    return MetricWrite(
        make_receipt(run_id, "metrics", uuid4(), payload.model_dump()),
        payload,
        datetime.now(UTC),
    )


@pytest.mark.anyio
async def test_catalog_tracks_step_then_id_and_retries(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    factory = test_session_factory
    first, late, correction, replacement = [
        catalog_write(existing_run.id, step, value)
        for step, value in [(100, 0.82), (97, 0.61), (100, float("inf")), (100, 0.95)]
    ]
    _, points = await persist_metrics(factory, [first, late])
    async with factory() as session:
        summary = (await session.scalars(select(MetricCatalog))).one()
        assert summary.latest_id == points[0].id < points[1].id
        assert summary.first_step == 97
        assert summary.point_count == 2

    _, changed = await persist_metrics(factory, [correction])
    async with factory() as session:
        summary = (await session.scalars(select(MetricCatalog))).one()
        assert summary.latest_id == changed[0].id
        assert summary.latest_value is None
        assert summary.latest_nonfinite == 2

    _, winner = await persist_metrics(factory, [replacement])
    delayed = catalog_write(existing_run.id, 90, float("nan"))
    _, tail = await persist_metrics(factory, [delayed])
    _, replay = await persist_metrics(factory, [delayed])
    assert replay == []
    async with factory() as session:
        summary = (await session.scalars(select(MetricCatalog))).one()
        assert summary.latest_id == winner[0].id < tail[0].id
        assert summary.latest_step == 100
        assert summary.latest_value == pytest.approx(0.95)
        assert summary.latest_nonfinite == 0
        assert summary.point_count == 5
        assert summary.nonfinite_count == 2
        assert summary.first_step == 90
        assert (
            await session.scalar(select(func.count()).select_from(IngestionReceipt))
            == 5
        )


@pytest.mark.anyio
async def test_failure_after_catalog_flush_is_atomic(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    batch = catalog_write(existing_run.id, 1, 0.25)

    async def fail(session, rows):
        await insert_metric_rows(session, rows)
        assert (
            await session.scalar(select(func.count()).select_from(MetricCatalog)) == 1
        )
        raise RuntimeError("after summary")

    with pytest.raises(RuntimeError, match="after summary"):
        await persist_metrics(test_session_factory, [batch], insert_rows=fail)

    async with test_session_factory() as session:
        for model in (MetricSeries, MetricFloat, MetricCatalog, IngestionReceipt):
            assert await session.scalar(select(func.count()).select_from(model)) == 0

    outcomes, records = await persist_metrics(test_session_factory, [batch])
    assert outcomes == ["committed"]
    assert len(records) == 1


@pytest.mark.anyio
async def test_series_resolution_chunks_new_and_existing_names(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    async with test_session_factory.begin() as session:
        detected = await sqlite_limits(session)
        assert detected is await sqlite_limits(session)
        assert detected.max_vars > 0
        connection = await session.connection()
        bind_counts: list[int] = []

        def capture_lookup(conn, cursor, statement, parameters, context, many):
            if "FROM metric_series" in statement and " IN (" in statement:
                bind_counts.append(len(parameters))

        event.listen(
            connection.sync_connection, "before_cursor_execute", capture_lookup
        )
        try:
            connection.info["board.sqlite_limits"] = DBLimits(5)
            assert (await sqlite_limits(session)).calc_chunk_size(2) == 2
            names = ["a", "b", "c", "d", "e", "a"]
            for step in (0, 1):
                records = await insert_metric_rows(
                    session,
                    [
                        {
                            "run_id": existing_run.id,
                            "name": name,
                            "value": 0.1,
                            "nonfinite": 0,
                            "step": step,
                            "recorded_at": datetime.now(UTC),
                        }
                        for name in names
                    ],
                )
                assert sorted(record.name for record in records) == sorted(names)
            assert (
                await session.scalar(select(func.count()).select_from(MetricSeries))
                == 5
            )
            assert (
                await session.scalar(select(func.sum(MetricCatalog.point_count))) == 12
            )
        finally:
            event.remove(
                connection.sync_connection, "before_cursor_execute", capture_lookup
            )
            connection.info["board.sqlite_limits"] = detected
        # Three chunks, each reread after discovering a new key, then three existing-series lookups.
        assert bind_counts == [4, 4, 4, 4, 2, 2, 4, 4, 2]


def test_series_cache_is_run_scoped_and_evicts_the_least_recently_used_key():
    cache = SeriesIdCache(capacity=2)
    a, b = uuid4(), uuid4()
    cache.remember_committed({(a, "loss"): 1, (b, "loss"): 2})
    assert cache.get((a, "loss")) == 1
    cache.remember_committed({(a, "lr"): 3})
    assert cache.get((b, "loss")) is None
    assert cache.get((a, "loss")) == 1
    assert cache.get((a, "lr")) == 3


@pytest.mark.anyio
async def test_series_cache_only_remembers_commits_and_skips_warm_lookups(
    test_session_factory: async_sessionmaker[AsyncSession], existing_run: Run
):
    cache = SeriesIdCache()
    factory = test_session_factory
    run_id = existing_run.id
    batch = catalog_write(run_id, 1, 0.5)
    async with factory.begin() as session:
        await session.execute(
            text(
                "CREATE TRIGGER reject_point BEFORE INSERT ON metric BEGIN SELECT RAISE(ABORT, 'reject point'); END"
            )
        )
    with pytest.raises(IntegrityError, match="reject point"):
        await persist_metrics(factory, [batch], series_cache=cache)
    assert cache.get((run_id, "loss")) is None

    async with factory.begin() as session:
        await session.execute(text("DROP TRIGGER reject_point"))
        engine = (await session.connection()).engine.sync_engine
    lookups = []

    def trace(_conn, _cursor, statement, _params, _context, _many):
        if (
            statement.lstrip().upper().startswith("SELECT")
            and "FROM metric_series" in statement
        ):
            lookups.append(statement)

    event.listen(engine, "before_cursor_execute", trace)
    try:
        outcomes, first = await persist_metrics(factory, [batch], series_cache=cache)
        assert outcomes == ["committed"]
        assert lookups
        lookups.clear()
        assert cache.get((run_id, "loss")) is not None
        _, second = await persist_metrics(
            factory, [catalog_write(run_id, 2, 0.25)], series_cache=cache
        )
        assert not lookups
        assert second[0].id > first[0].id
        assert second[0].value == 0.25
        async with factory() as session:
            summary = await session.get(MetricCatalog, cache.get((run_id, "loss")))
            assert summary is not None and summary.point_count == 2
    finally:
        event.remove(engine, "before_cursor_execute", trace)

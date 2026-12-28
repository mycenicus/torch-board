from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, StatementError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import selectinload

from board.db.database import TelemetryBase, configure_sqlite_engine_runtime
from board.db.models import Experiment, MetricFloat, MetricSeries, Run


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def db_session() -> AsyncGenerator[AsyncSession]:
    # Use in-memory db
    test_engine = create_async_engine("sqlite+aiosqlite:///:memory:")

    configure_sqlite_engine_runtime(test_engine, file_backed=False)

    try:
        async with test_engine.begin() as conn:
            await conn.run_sync(TelemetryBase.metadata.create_all)

        test_session_factory = async_sessionmaker(
            bind=test_engine, expire_on_commit=False
        )

        async with test_session_factory() as session:
            yield session
    finally:
        await test_engine.dispose()


@pytest.mark.anyio
async def test_check_dev_db_connectivity(db_session: AsyncSession):
    result = await db_session.execute(text("SELECT 1"))
    assert result.scalar_one() == 1


@pytest.mark.anyio
async def test_create_experiment(db_session: AsyncSession):
    experiment = Experiment(
        id=1, name="Test experiment", description="Cool description"
    )

    db_session.add(experiment)
    await db_session.commit()

    assert experiment.id == 1
    assert experiment.name == "Test experiment"
    assert experiment.description == "Cool description"
    assert experiment.created_at is not None


@pytest.mark.anyio
async def test_create_experiment_without_description(db_session: AsyncSession):
    """Checks if nullable works"""
    experiment = Experiment(id=2, name="Test experiment")

    db_session.add(experiment)
    await db_session.commit()

    assert experiment.description is None


@pytest.mark.anyio
async def test_create_experiment_without_id(db_session: AsyncSession):
    experiment = Experiment(name="Test experiment")

    db_session.add(experiment)
    await db_session.flush()

    assert experiment.id is not None


@pytest.mark.anyio
async def test_create_runs(db_session: AsyncSession):
    experiment = Experiment(id=1, name="Test experiment")
    db_session.add(experiment)
    await db_session.flush()

    run = Run(
        experiment=experiment,
        experiment_id=experiment.id,
        name="First run",
        model_name="transformer",
    )

    db_session.add(run)
    await db_session.commit()

    assert run.id is not None and hasattr(run.id, "hex")
    assert run.name == "First run"
    assert run.model_name == "transformer"
    assert run.status == "pending"
    assert run.created_at is not None and hasattr(run.created_at, "now")
    assert run.started_at is None
    assert run.finished_at is None
    assert run.experiment is experiment


@pytest.mark.anyio
async def test_experiment_has_multiple_runs(db_session: AsyncSession):
    experiment = Experiment(id=1, name="Test experiment")

    experiment.runs = [
        Run(name="Run 1", model_name="transformer"),
        Run(name="Run 2", model_name="transformer"),
    ]

    db_session.add(experiment)
    await db_session.commit()

    assert len(experiment.runs) == 2
    assert experiment.runs[0].experiment is experiment
    assert experiment.runs[0].experiment_id is experiment.id
    assert experiment.runs[1].experiment is experiment
    assert experiment.runs[1].experiment_id is experiment.id


@pytest.mark.anyio
async def test_run_requires_existing_experiment(db_session: AsyncSession):
    run = Run(experiment_id=999, name="Test run", model_name="transformer")

    db_session.add(run)

    with pytest.raises(IntegrityError):
        await db_session.flush()


@pytest.mark.anyio
async def test_loaded_timestamps_are_normalized_to_utc(db_session: AsyncSession):
    offset = timezone(timedelta(hours=5, minutes=30))
    original = datetime(2026, 1, 2, 3, 4, tzinfo=offset)
    experiment = Experiment(name="UTC test", created_at=original)
    run = Run(
        experiment=experiment,
        name="run",
        model_name="model",
        created_at=original,
        started_at=original,
        finished_at=original,
    )
    metric = MetricFloat(
        series=MetricSeries(run=run, name="loss"),
        step=1,
        value=0.5,
        recorded_at=original,
    )
    db_session.add(metric)
    await db_session.commit()
    db_session.expunge_all()

    stored_metric = (await db_session.scalars(select(MetricFloat))).one()
    stored_run = (await db_session.scalars(select(Run))).one()
    stored_experiment = (await db_session.scalars(select(Experiment))).one()
    for timestamp in (
        stored_experiment.created_at,
        stored_run.created_at,
        stored_run.started_at,
        stored_run.finished_at,
        stored_metric.recorded_at,
    ):
        assert timestamp is not None
        assert timestamp.tzinfo is UTC
        assert timestamp == original.astimezone(UTC)


@pytest.mark.anyio
async def test_naive_timestamps_are_rejected(db_session: AsyncSession):
    db_session.add(Experiment(name="naive", created_at=datetime(2026, 1, 2)))
    with pytest.raises(StatementError, match="timezone-aware"):
        await db_session.flush()


@pytest.mark.anyio
@pytest.mark.parametrize("file_backed", [True, False])
async def test_sqlite_connection_settings(tmp_path: Path, file_backed: bool):
    path = tmp_path / "settings.db" if file_backed else ":memory:"
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    configure_sqlite_engine_runtime(engine, file_backed=file_backed)
    try:
        async with engine.connect() as connection:
            assert await connection.scalar(text("PRAGMA foreign_keys")) == 1
            assert await connection.scalar(text("PRAGMA busy_timeout")) == 5_000
            assert await connection.scalar(text("PRAGMA journal_mode")) == (
                "wal" if file_backed else "memory"
            )
    finally:
        await engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize(("value", "nonfinite"), [(None, 0), (0.5, 1), (None, 4)])
async def test_database_rejects_invalid_metric_encoding(
    db_session: AsyncSession, value: float | None, nonfinite: int
):
    experiment = Experiment(name="experiment")
    run = Run(experiment=experiment, name="run", model_name="model")
    db_session.add(
        MetricFloat(
            series=MetricSeries(run=run, name="loss"),
            step=1,
            value=value,
            nonfinite=nonfinite,
        )
    )
    with pytest.raises(IntegrityError, match="value_matches_nonfinite"):
        await db_session.flush()


@pytest.mark.anyio
async def test_metricfloat_rejects_empty_name(db_session: AsyncSession):
    """Check CHECK length(name) > 0 constraint works"""
    experiment = Experiment(name="Test experiment")
    run = Run(name="Run 1", model_name="transformer")
    metric = MetricFloat(series=MetricSeries(name=""), value=0.42, step=0)

    experiment.runs.append(run)
    run.series.append(metric.series)

    db_session.add(experiment)
    with pytest.raises(IntegrityError):
        await db_session.flush()


@pytest.mark.anyio
async def test_metricfloat_rejects_negative_step(db_session: AsyncSession):
    """Check CHECK step >= 0 constraint works"""
    experiment = Experiment(name="Test experiment")
    run = Run(name="Run 1", model_name="transformer")
    metric = MetricFloat(series=MetricSeries(name="loss"), value=0.42, step=-1)

    experiment.runs.append(run)
    run.series.append(metric.series)

    db_session.add(experiment)
    with pytest.raises(IntegrityError):
        await db_session.flush()


def test_create_multiple_metricfloat():
    """Test two-way relationships"""
    experiment = Experiment(name="Test experiment")
    run = Run(name="Run 1", model_name="transformer")
    metric1 = MetricFloat(series=MetricSeries(name="loss"), value=0.42, step=0)
    metric2 = MetricFloat(series=MetricSeries(name="lr"), value=0.001, step=0)

    experiment.runs.append(run)
    run.series.append(metric1.series)
    run.series.append(metric2.series)

    assert experiment.runs[0].series[0].name == "loss"
    assert experiment.runs[0].series[1].name == "lr"

    assert metric1.series.run.name == "Run 1"
    assert metric2.series.run.name == "Run 1"

    assert metric1.series.run.experiment.name == "Test experiment"
    assert metric2.series.run.experiment.name == "Test experiment"


@pytest.mark.anyio
async def test_persistance(db_session: AsyncSession):
    """
    Test persistance and that sqlalchemy loads ORM correctly
    In particular we hope to see that relationships are persisted
    """
    experiment = Experiment(name="Test experiment")
    run = Run(name="Run 1", model_name="transformer")
    metric1 = MetricFloat(series=MetricSeries(name="loss"), value=0.42, step=0)
    metric2 = MetricFloat(series=MetricSeries(name="lr"), value=0.001, step=0)

    experiment.runs.append(run)
    run.series.append(metric1.series)
    run.series.append(metric2.series)

    db_session.add(experiment)
    await db_session.commit()
    db_session.expire_all()

    stmt = select(Run).options(
        selectinload(Run.series).selectinload(MetricSeries.points)
    )
    loaded_run = (await db_session.execute(stmt)).scalar_one()

    assert len(loaded_run.series) == 2

    assert {s.name for s in loaded_run.series} == {"loss", "lr"}
    assert all(len(s.points) == 1 for s in loaded_run.series)

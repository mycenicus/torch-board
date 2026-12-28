from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from httpx2 import ASGITransport, AsyncClient
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from board.db.database import TelemetryBase, get_db
from board.db.models import Experiment, MetricFloat, MetricSeries, Run
from board.main import app


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def test_session_factory() -> AsyncGenerator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(
        "sqlite+aiosqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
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
    test_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncGenerator[AsyncClient]:
    async def override_get_db() -> AsyncGenerator[AsyncSession]:
        async with test_session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db

    try:
        async with (
            AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as test_client,
        ):
            yield test_client
    finally:
        app.dependency_overrides.clear()


async def create_experiment(
    test_session_factory: async_sessionmaker[AsyncSession],
    name: str = "Test experiment",
    created_at: datetime | None = None,
) -> int:
    async with test_session_factory() as session:
        experiment = Experiment(name=name, created_at=created_at)
        session.add(experiment)
        await session.commit()
        return experiment.id


# --------------------------- EXPERIMENT -------------------------------------


@pytest.mark.anyio
async def test_get_experiments_empty(client: AsyncClient):
    response = await client.get("/api/v1/experiments")

    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.anyio
async def test_get_experiments(
    client: AsyncClient, test_session_factory: async_sessionmaker[AsyncSession]
):
    await create_experiment(test_session_factory, "Experiment A")
    await create_experiment(test_session_factory, "Experiment B")

    response = await client.get("/api/v1/experiments")

    assert response.status_code == 200

    data = response.json()
    assert len(data) == 2
    assert {experiment["name"] for experiment in data} == {
        "Experiment A",
        "Experiment B",
    }


@pytest.mark.anyio
async def test_get_experiments_newest_first(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    await create_experiment(
        test_session_factory,
        "Older experiment",
        datetime(2026, 1, 1, tzinfo=UTC),
    )
    await create_experiment(
        test_session_factory,
        "Newer experiment",
        datetime(2026, 1, 2, tzinfo=UTC),
    )

    response = await client.get("/api/v1/experiments")

    assert response.status_code == 200
    assert [item["name"] for item in response.json()] == [
        "Newer experiment",
        "Older experiment",
    ]


@pytest.mark.anyio
async def test_get_experiment(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    experiment_id = await create_experiment(test_session_factory)

    response = await client.get(f"/api/v1/experiments/{experiment_id}")

    assert response.status_code == 200

    data = response.json()
    assert data["id"] == experiment_id
    assert data["name"] == "Test experiment"
    assert data["description"] is None
    assert data["created_at"] is not None


@pytest.mark.anyio
async def test_get_experiment_not_found(client: AsyncClient):
    response = await client.get("/api/v1/experiments/999")

    assert response.status_code == 404


@pytest.mark.anyio
async def test_create_experiment(client: AsyncClient):
    response = await client.post(
        "/api/v1/experiments",
        json={
            "name": "Test experiment",
            "description": "A test description",
        },
    )

    assert response.status_code == 201

    data = response.json()

    assert data["id"] is not None
    assert data["name"] == "Test experiment"
    assert data["description"] == "A test description"
    assert data["created_at"] is not None


@pytest.mark.anyio
async def test_create_experiment_without_description(client: AsyncClient):
    response = await client.post(
        "/api/v1/experiments",
        json={"name": "Test experiment"},
    )

    assert response.status_code == 201
    assert response.json()["description"] is None


@pytest.mark.parametrize(
    "name",
    [
        "",
        "a" * 31,
    ],
)
@pytest.mark.anyio
async def test_create_experiment_with_invalid_name(
    client: AsyncClient,
    name: str,
):
    response = await client.post(
        "/api/v1/experiments",
        json={"name": name},
    )

    assert response.status_code == 422


# -------------------- EXPERIMENT RUNS ---------------------------------------


async def create_run(
    test_session_factory: async_sessionmaker[AsyncSession],
    experiment_id: int,
    name: str = "Test run",
    created_at: datetime | None = None,
) -> UUID:
    async with test_session_factory() as session:
        run = Run(
            experiment_id=experiment_id,
            name=name,
            model_name="ResNet18",
            created_at=created_at,
        )
        session.add(run)
        await session.commit()
        return run.id


@pytest.mark.anyio
async def test_get_experiment_runs_empty(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    experiment_id = await create_experiment(test_session_factory)

    response = await client.get(f"/api/v1/experiments/{experiment_id}/runs")

    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.anyio
async def test_get_experiment_runs_not_found(client: AsyncClient):
    response = await client.get("/api/v1/experiments/999/runs")

    assert response.status_code == 404


@pytest.mark.anyio
async def test_get_experiment_runs(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    experiment_id = await create_experiment(test_session_factory)

    await create_run(test_session_factory, experiment_id, "Run A")
    await create_run(test_session_factory, experiment_id, "Run B")

    response = await client.get(f"/api/v1/experiments/{experiment_id}/runs")

    assert response.status_code == 200

    data = response.json()
    assert len(data) == 2
    assert {run["name"] for run in data} == {"Run A", "Run B"}

    for run in data:
        assert run["experiment_id"] == experiment_id
        assert run["status"] == "pending"
        assert run["model_name"] == "ResNet18"


@pytest.mark.anyio
async def test_get_experiment_runs_newest_first(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    experiment_id = await create_experiment(test_session_factory)

    await create_run(
        test_session_factory,
        experiment_id,
        "Older run",
        datetime(2026, 1, 1, tzinfo=UTC),
    )
    await create_run(
        test_session_factory,
        experiment_id,
        "Newer run",
        datetime(2026, 1, 2, tzinfo=UTC),
    )

    response = await client.get(f"/api/v1/experiments/{experiment_id}/runs")

    assert response.status_code == 200
    assert [item["name"] for item in response.json()] == [
        "Newer run",
        "Older run",
    ]


# -------------------------- RUN ---------------------------------------------


@pytest.mark.anyio
async def test_get_run(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    experiment_id = await create_experiment(test_session_factory)
    run_id = await create_run(test_session_factory, experiment_id)

    response = await client.get(f"/api/v1/runs/{run_id}")

    assert response.status_code == 200

    data = response.json()
    assert data["id"] == str(run_id)
    assert data["experiment_id"] == experiment_id
    assert data["name"] == "Test run"
    assert data["model_name"] == "ResNet18"
    assert data["status"] == "pending"
    assert data["created_at"] is not None


@pytest.mark.anyio
async def test_get_run_not_found(client: AsyncClient):
    response = await client.get(f"/api/v1/runs/{uuid4()}")

    assert response.status_code == 404


@pytest.mark.anyio
async def test_get_run_invalid_uuid(client: AsyncClient):
    response = await client.get("/api/v1/runs/not-a-uuid")

    assert response.status_code == 422


@pytest.mark.anyio
async def test_create_run(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    # First create an experiment.
    experiment_response = await client.post(
        "/api/v1/experiments",
        json={"name": "Test experiment"},
    )

    experiment_id = experiment_response.json()["id"]

    # Then create a run belonging to that experiment.
    response = await client.post(
        f"/api/v1/experiments/{experiment_id}/runs",
        json={
            "name": "First run",
            "model_name": "transformer",
        },
    )

    assert response.status_code == 201

    data = response.json()

    assert data["id"] is not None
    assert data["experiment_id"] == experiment_id
    assert data["name"] == "First run"
    assert data["model_name"] == "transformer"
    assert data["status"] == "pending"
    assert data["created_at"] is not None

    # Verify that the run was actually persisted.
    async with test_session_factory() as session:
        run = await session.scalar(
            select(Run).where(Run.experiment_id == experiment_id)
        )

        assert run is not None
        assert run.name == "First run"


@pytest.mark.anyio
async def test_create_run_for_nonexistent_experiment(client: AsyncClient):
    response = await client.post(
        "/api/v1/experiments/999/runs",
        json={
            "name": "First run",
            "model_name": "transformer",
        },
    )

    assert response.status_code == 404


@pytest.mark.parametrize(
    "payload",
    [
        {"name": "", "model_name": "transformer"},
        {"name": "First run", "model_name": ""},
    ],
)
@pytest.mark.anyio
async def test_create_run_with_invalid_data(
    client: AsyncClient,
    payload: dict[str, str],
):
    experiment_response = await client.post(
        "/api/v1/experiments",
        json={"name": "Test experiment"},
    )
    experiment_id = experiment_response.json()["id"]

    response = await client.post(
        f"/api/v1/experiments/{experiment_id}/runs",
        json=payload,
    )

    assert response.status_code == 422


# -------------------------- METRICFLOAT -------------------------------------


async def create_run_with_metrics(
    test_session_factory: async_sessionmaker[AsyncSession],
) -> str:
    async with test_session_factory() as session:
        experiment = Experiment(name="Test experiment")

        run = Run(
            experiment=experiment,
            name="Test run",
            model_name="ResNet18",
        )

        # Intentionally insert metrics out of step order.
        series = {
            name: MetricSeries(run=run, name=name)
            for name in ("lr", "loss", "gradient_norm")
        }
        session.add_all(
            [
                MetricFloat(id=1, series=series["lr"], value=0.001, step=2),
                MetricFloat(id=2, series=series["loss"], value=0.9, step=1),
                MetricFloat(id=3, series=series["gradient_norm"], value=1.5, step=1),
                MetricFloat(id=4, series=series["loss"], value=0.7, step=2),
            ]
        )

        session.add(experiment)
        await session.commit()

        return str(run.id)


@pytest.mark.anyio
async def test_get_run_metrics_empty(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    async with test_session_factory() as session:
        experiment = Experiment(name="Test experiment")
        run = Run(
            experiment=experiment,
            name="Test run",
            model_name="ResNet18",
        )
        session.add(experiment)
        await session.commit()
        run_id = str(run.id)

    response = await client.get(f"/api/v1/runs/{run_id}/metrics")

    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.anyio
async def test_get_run_metrics_not_found(client: AsyncClient):
    response = await client.get(f"/api/v1/runs/{uuid4()}/metrics")

    assert response.status_code == 404


@pytest.mark.anyio
async def test_get_run_metrics_invalid_uuid(client: AsyncClient):
    response = await client.get("/api/v1/runs/not-a-uuid/metrics")

    assert response.status_code == 422


@pytest.mark.anyio
async def test_get_run_metrics(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    run_id = await create_run_with_metrics(test_session_factory)

    response = await client.get(f"/api/v1/runs/{run_id}/metrics")

    assert response.status_code == 200

    data = response.json()

    assert len(data) == 4

    # All metric names should be returned.
    assert {metric["name"] for metric in data} == {
        "loss",
        "lr",
        "gradient_norm",
    }

    for metric in data:
        assert metric["run_id"] == run_id
        assert isinstance(metric["value"], float)
        assert isinstance(metric["step"], int)
        assert metric["recorded_at"] is not None


@pytest.mark.anyio
async def test_get_run_metrics_ordered_by_step_and_id(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    run_id = await create_run_with_metrics(test_session_factory)

    response = await client.get(f"/api/v1/runs/{run_id}/metrics")

    assert response.status_code == 200

    data = response.json()

    # First sort by step, then by ID for metrics sharing a step.
    expected = sorted(
        data,
        key=lambda metric: (metric["step"], metric["id"]),
    )

    assert data == expected

    assert [metric["step"] for metric in data] == [1, 1, 2, 2]


@pytest.mark.anyio
async def test_get_run_metrics_after_id_is_limited_and_ordered_by_id(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
):
    run_id = await create_run_with_metrics(test_session_factory)
    all_metrics = (await client.get(f"/api/v1/runs/{run_id}/metrics")).json()
    cursor = all_metrics[0]["id"]

    response = await client.get(
        f"/api/v1/runs/{run_id}/metrics",
        params={"after_id": cursor, "limit": 2},
    )

    assert response.status_code == 200
    expected = sorted(
        (metric for metric in all_metrics if metric["id"] > cursor),
        key=lambda metric: metric["id"],
    )[:2]
    assert [metric["id"] for metric in response.json()] == [
        metric["id"] for metric in expected
    ]

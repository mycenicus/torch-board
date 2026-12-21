from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from httpx2 import ASGITransport, AsyncClient
from sqlalchemy import inspect, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from board import main
from board.db import database
from board.db.models import Experiment, Run


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def configure_database(monkeypatch: pytest.MonkeyPatch, url: str) -> AsyncEngine:
    """Inject an isolated engine without reloading mapped ORM modules."""
    in_memory = database.is_in_memory_sqlite_url(url)
    engine_url = url
    options: dict[str, object] = {
        "echo": False,
        "pool_pre_ping": True,
        "pool_recycle": 3600,
    }
    if url.startswith("sqlite"):
        options["connect_args"] = {"check_same_thread": False}
    if in_memory:
        engine_url = (
            f"sqlite+aiosqlite:///file:torch_board_test_{uuid4().hex}"
            "?mode=memory&cache=shared&uri=true"
        )
        # Overlapping sessions need separate connections to the shared database.
        options["poolclass"] = AsyncAdaptedQueuePool

    engine = create_async_engine(engine_url, **options)
    session_factory = async_sessionmaker(bind=engine, expire_on_commit=False)

    # The lifespan and get_db must use the same test database.
    monkeypatch.setattr(database, "DATABASE_URL", url)
    monkeypatch.setattr(database, "IS_IN_MEMORY_DB", in_memory)
    monkeypatch.setattr(database, "engine", engine)
    monkeypatch.setattr(database, "AsyncSessionLocal", session_factory)
    monkeypatch.setattr(main, "IS_IN_MEMORY_DB", in_memory)
    monkeypatch.setattr(main, "AsyncSessionLocal", session_factory)
    return engine


@pytest.mark.parametrize(
    ("db_url"),
    [
        ("sqlite+aiosqlite://"),
        ("sqlite+aiosqlite:///"),
        ("sqlite+aiosqlite:///:memory:"),
        ("sqlite+aiosqlite:///file:test?mode=memory&cache=shared&uri=True"),
    ],
)
def test_correct_in_memory_url_parsing(db_url: str):
    assert database.is_in_memory_sqlite_url(db_url)


@pytest.mark.parametrize("driver", ["sqlite", "sqlite+pysqlite"])
@pytest.mark.parametrize(
    "location",
    [
        "/tmp/existing.db?timeout=12",
        "relative.db?timeout=12",
        "file:/tmp/existing%20run.db?uri=true&mode=rw&cache=private",
    ],
)
def test_legacy_sqlite_file_url_keeps_path_and_options(driver: str, location: str):
    original = f"{driver}:///{location}"
    normalized = make_url(database.normalize_database_url(original))

    assert normalized.drivername == "sqlite+aiosqlite"
    assert normalized.database == make_url(original).database
    assert normalized.query == make_url(original).query


def test_explicit_async_database_url_is_unchanged():
    url = "sqlite+aiosqlite:///file:/tmp/existing.db?uri=true&mode=rw"
    assert database.normalize_database_url(url) == url


@pytest.mark.parametrize(
    ("db_url", "expect_create_all"),
    [
        ("file", False),
        ("sqlite+aiosqlite://", True),
        ("sqlite+aiosqlite:///:memory:", True),
    ],
)
@pytest.mark.anyio
async def test_lifespan_calls_create_all_only_for_in_memory(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    db_url: str,
    expect_create_all: bool,
) -> None:
    if db_url == "file":
        db_url = f"sqlite+aiosqlite:///{tmp_path / 'file_mode.db'}"
    engine = configure_database(monkeypatch, db_url)

    if not expect_create_all:
        async with engine.begin() as conn:
            await conn.run_sync(database.TelemetryBase.metadata.create_all)
    mock_create_all = MagicMock(wraps=database.TelemetryBase.metadata.create_all)
    monkeypatch.setattr(database.TelemetryBase.metadata, "create_all", mock_create_all)

    try:
        async with main.app.router.lifespan_context(main.app):
            if expect_create_all:
                mock_create_all.assert_called_once()
                assert mock_create_all.call_args.args[0].engine is engine.sync_engine
            else:
                mock_create_all.assert_not_called()
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_in_memory_db_creates_tables_and_persists_api_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = configure_database(monkeypatch, "sqlite+aiosqlite://")

    try:
        async with (
            main.app.router.lifespan_context(main.app),
            AsyncClient(
                transport=ASGITransport(app=main.app), base_url="http://test"
            ) as client,
        ):
            async with engine.connect() as conn:
                tables = await conn.run_sync(
                    lambda sync_conn: inspect(sync_conn).get_table_names()
                )

            expected_tables = set(database.TelemetryBase.metadata.tables)
            assert expected_tables
            assert expected_tables.issubset(tables)

            experiment_response = await client.post(
                "/api/v1/experiments",
                json={"name": "Lifespan test"},
            )
            assert experiment_response.status_code == 201
            experiment_id = experiment_response.json()["id"]

            run_response = await client.post(
                f"/api/v1/experiments/{experiment_id}/runs",
                json={"name": "Database check", "model_name": "test-model"},
            )
            assert run_response.status_code == 201
            run_id = run_response.json()["id"]

            read_response = await client.get(f"/api/v1/runs/{run_id}")
            assert read_response.status_code == 200
            assert read_response.json()["name"] == "Database check"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_in_memory_sessions_have_isolated_commit_and_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = configure_database(monkeypatch, "sqlite+aiosqlite://")
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)

    try:
        async with engine.begin() as conn:
            await conn.run_sync(database.TelemetryBase.metadata.create_all)

        # A rollback in one session must not discard another session's write.
        async with factory() as first_session, factory() as second_session:
            first_session.add(Experiment(name="survives other rollback"))
            await first_session.flush()

            await second_session.scalars(select(Run))
            await second_session.rollback()
            await first_session.commit()

        async with factory() as verify_session:
            assert (
                await verify_session.scalar(
                    select(Experiment).where(
                        Experiment.name == "survives other rollback"
                    )
                )
                is not None
            )

        # A commit in one session must not commit another session's write.
        async with factory() as first_session, factory() as second_session:
            first_session.add(Experiment(name="must be rolled back"))
            await first_session.flush()

            await second_session.scalars(select(Run))
            await second_session.commit()
            await first_session.rollback()

        async with factory() as verify_session:
            assert (
                await verify_session.scalar(
                    select(Experiment).where(Experiment.name == "must be rolled back")
                )
                is None
            )
    finally:
        await engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize("stale_schema", [False, True])
async def test_file_db_rejects_missing_or_stale_schema(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stale_schema: bool
) -> None:
    db_file = tmp_path / "test_file_mode.db"
    engine = configure_database(monkeypatch, f"sqlite+aiosqlite:///{db_file}")

    try:
        if stale_schema:
            async with engine.begin() as conn:
                await conn.run_sync(database.TelemetryBase.metadata.create_all)
                await conn.execute(
                    text("ALTER TABLE ingestion_receipt DROP COLUMN confirmed_status")
                )

        with pytest.raises(
            RuntimeError, match="Database schema is unavailable or incompatible"
        ):
            async with main.app.router.lifespan_context(main.app):
                pytest.fail("Incompatible database must not start the worker")

        async with engine.connect() as conn:
            if not stale_schema:
                assert (
                    await conn.run_sync(
                        lambda sync_conn: inspect(sync_conn).get_table_names()
                    )
                    == []
                )
    finally:
        await engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize("worker_stopped", [False, True])
async def test_health_rejects_unready_worker_or_schema(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, worker_stopped: bool
) -> None:
    engine = configure_database(
        monkeypatch, f"sqlite+aiosqlite:///{tmp_path / 'health.db'}"
    )
    try:
        async with engine.begin() as conn:
            await conn.run_sync(database.TelemetryBase.metadata.create_all)
        async with (
            main.app.router.lifespan_context(main.app),
            AsyncClient(
                transport=ASGITransport(app=main.app), base_url="http://test"
            ) as client,
        ):
            assert (await client.get("/api/v1/health")).status_code == 200
            if worker_stopped:
                await main.app.state.telemetry_worker.stop()
            else:
                async with engine.begin() as conn:
                    await conn.execute(
                        text(
                            "ALTER TABLE ingestion_receipt DROP COLUMN confirmed_status"
                        )
                    )
            assert (await client.get("/api/v1/health")).status_code == 503
    finally:
        await engine.dispose()

"""Check if Alembic can correctly create, upgrade and recreate a db from scratch"""

from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import inspect, text
from sqlalchemy.engine import create_engine, make_url

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ALEMBIC_INI = PROJECT_ROOT / "alembic.ini"


@pytest.fixture  # pytest creates tmp_path for every individual test
def alembic_config(tmp_path: Path) -> Config:
    """
    Create a test db on which we can test migrations

    pytest creates for every individual test a temporary directory, where we
    create a db on which we test migrations. Directory is deleted after the test
    See tmp_path fixture
    """
    database_path = tmp_path / "test_migrations.db"
    database_url = f"sqlite:///{database_path}"

    config = Config(str(ALEMBIC_INI))

    config.set_main_option(
        "sqlalchemy.url",
        database_url.replace("%", "%%"),  # escape for .ini files
    )

    return config


def get_table_names(config: Config) -> set[str]:
    """Return the names of tables in the test database"""
    url = config.get_main_option("sqlalchemy.url")

    if not url:
        raise RuntimeError("Database URL is not set in the config")

    engine = create_engine(make_url(url).set(drivername="sqlite+pysqlite"))

    try:
        return set(inspect(engine).get_table_names())
    finally:
        engine.dispose()


def test_fresh_db_gets_upgraded(alembic_config: Config):
    command.upgrade(alembic_config, "head")

    table_names = get_table_names(alembic_config)

    assert "experiment" in table_names
    assert "run" in table_names
    assert "alembic_version" in table_names
    assert {"metric", "metric_series", "metric_catalog"} <= table_names
    assert "ingestion_receipt" in table_names


def test_upgrade_creates_correct_schema(alembic_config: Config):
    command.upgrade(alembic_config, "head")

    url = alembic_config.get_main_option("sqlalchemy.url")
    if not url:
        raise RuntimeError("Database URL is not set in the config")
    engine = create_engine(make_url(url).set(drivername="sqlite+pysqlite"))

    try:
        inspector = inspect(engine)

        assert inspector.get_pk_constraint("ingestion_receipt")[
            "constrained_columns"
        ] == ["request_id", "run_id", "scope"]
        assert any(
            index["column_names"] == ["run_id", "scope", "request_id"]
            for index in inspector.get_indexes("ingestion_receipt")
        )

        assert {column["name"] for column in inspector.get_columns("metric")} == {
            "id",
            "series_id",
            "step",
            "value",
            "nonfinite",
            "recorded_at",
        }
        assert {
            index["name"]: index["column_names"]
            for index in inspector.get_indexes("metric")
        } == {
            "metric_history": ["series_id", "step", "id", "value", "nonfinite"],
            "metric_cursor": ["series_id", "id"],
        }
        assert any(
            constraint["column_names"] == ["run_id", "name"]
            for constraint in inspector.get_unique_constraints("metric_series")
        )
        for table, column, parent in [
            ("metric", "series_id", "metric_series"),
            ("metric_series", "run_id", "run"),
            ("metric_catalog", "series_id", "metric_series"),
        ]:
            assert any(
                fk["constrained_columns"] == [column] and fk["referred_table"] == parent
                for fk in inspector.get_foreign_keys(table)
            )

        # Check the Run primary key
        primary_key = inspector.get_pk_constraint("run")
        assert primary_key["constrained_columns"] == ["id"]

        # Check the Run foreign key
        foreign_keys = inspector.get_foreign_keys("run")

        assert any(
            fk["constrained_columns"] == ["experiment_id"]
            and fk["referred_table"] == "experiment"
            and fk["referred_columns"] == ["id"]
            for fk in foreign_keys
        )

        # Check the allowed Run statuses
        check_constraints = inspector.get_check_constraints("run")

        status_constraint = next(
            (
                constraint
                for constraint in check_constraints
                if constraint["name"] == "run_status"
            ),
            None,
        )
        assert status_constraint is not None

        expression = status_constraint["sqltext"]

        for status in ("pending", "running", "completed", "failed"):
            assert status in expression

    finally:
        engine.dispose()


def test_downgrade_removes_schema(alembic_config: Config):
    command.upgrade(alembic_config, "head")
    command.downgrade(alembic_config, "base")

    table_names = get_table_names(alembic_config)

    assert "experiment" not in table_names
    assert "run" not in table_names
    assert {"metric", "metric_series", "metric_catalog"}.isdisjoint(table_names)
    assert "ingestion_receipt" not in table_names


def test_upgrade_after_downgrade(alembic_config: Config):
    command.upgrade(alembic_config, "head")
    command.downgrade(alembic_config, "base")
    command.upgrade(alembic_config, "head")

    table_names = get_table_names(alembic_config)

    assert "experiment" in table_names
    assert "run" in table_names


def test_no_pending_migrations(alembic_config: Config):
    command.upgrade(alembic_config, "head")

    # Fails if Alembic detects model changes not represented
    # in the existing migration files.
    command.check(alembic_config)


def test_initial_schema_preserves_monotonic_metric_ids(alembic_config: Config) -> None:
    command.upgrade(alembic_config, "head")
    url = alembic_config.get_main_option("sqlalchemy.url")
    assert url
    engine = create_engine(make_url(url).set(drivername="sqlite+pysqlite"))
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO experiment (id, name, created_at) VALUES (1, 'old', CURRENT_TIMESTAMP)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO run (id, experiment_id, name, model_name, status, created_at) "
                    "VALUES ('00000000000000000000000000000001', 1, 'old', 'model', 'pending', CURRENT_TIMESTAMP)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO metric_series (run_id, name) SELECT id, 'loss' FROM run"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO metric (id, series_id, value, nonfinite, step, recorded_at) "
                    "SELECT 9, id, 0.5, 0, 1, CURRENT_TIMESTAMP FROM metric_series "
                    "UNION ALL SELECT 10, id, NULL, 2, 2, CURRENT_TIMESTAMP FROM metric_series"
                )
            )

        with engine.begin() as conn:
            assert conn.execute(
                text("SELECT id, value, nonfinite FROM metric ORDER BY id")
            ).all() == [(9, 0.5, 0), (10, None, 2)]
            conn.execute(text("DELETE FROM metric WHERE id = 10"))
            new_id = conn.execute(
                text(
                    "INSERT INTO metric (series_id, value, step, recorded_at) "
                    "SELECT id, 0.2, 3, CURRENT_TIMESTAMP FROM metric_series RETURNING id"
                )
            ).scalar_one()
            assert new_id > 10
    finally:
        engine.dispose()


def test_single_initial_revision(alembic_config: Config):
    script = ScriptDirectory.from_config(alembic_config)
    assert script.get_bases() == ["9866ff292a3a"]
    assert script.get_heads() == ["9866ff292a3a"]
    assert len(list(script.walk_revisions())) == 1


def test_initial_schema_supports_confirmed_and_unconfirmed_receipts(
    alembic_config: Config,
):
    command.upgrade(alembic_config, "head")
    url = alembic_config.get_main_option("sqlalchemy.url")
    assert url
    engine = create_engine(make_url(url).set(drivername="sqlite+pysqlite"))
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO experiment (id, name, created_at) VALUES (1, 'old', CURRENT_TIMESTAMP)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO run (id, experiment_id, name, model_name, status, created_at) "
                    "VALUES ('00000000000000000000000000000001', 1, 'old', 'model', 'completed', CURRENT_TIMESTAMP)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO ingestion_receipt (request_id, run_id, scope, payload_hash) "
                    "SELECT '00000000000000000000000000000002', id, 'telemetry', 'unconfirmed-hash' FROM run"
                )
            )

            conn.execute(
                text(
                    "INSERT INTO ingestion_receipt (request_id, run_id, scope, payload_hash, confirmed_status) "
                    "SELECT '00000000000000000000000000000003', id, 'telemetry', 'confirmed-hash', 'completed' FROM run"
                )
            )

        with engine.begin() as conn:
            assert conn.execute(
                text(
                    "SELECT payload_hash, confirmed_status FROM ingestion_receipt ORDER BY request_id"
                )
            ).all() == [("unconfirmed-hash", None), ("confirmed-hash", "completed")]
            assert (
                conn.execute(text("SELECT status FROM run")).scalar_one() == "completed"
            )
    finally:
        engine.dispose()

# Database migrations

Use a fresh database file when switching from an earlier development schema.
The initial revision was updated before release, so a database already
stamped with its revision can have an outdated schema. Preserve those
database files separately if their historical data is needed.

The backend checks the required tables and columns during startup and
will fail with a migration error if the schema is missing or incompatible.
The health endpoint also verifies the schema and worker readiness.

Run Alembic from the repository root with the same `DATABASE_URL` as the
backend, for example:

```sh
mkdir -p data
export DATABASE_URL="sqlite+aiosqlite:///$PWD/data/training_monitor_v03.db"
uv run alembic upgrade head
uv run alembic current
uv run alembic check
```

For future schema changes, generate a revision and review its operations
before applying it:

```sh
uv run alembic revision --autogenerate -m "Describe schema change"
uv run alembic upgrade head
```

To downgrade a disposable test database (**data will be lost**):

```sh
uv run alembic downgrade base
```

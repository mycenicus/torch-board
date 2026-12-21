# Database migrations

Start from a fresh database file. Earlier development revisions are retired,
and their database files should be preserved separately if historical data is
needed. Importing old data requires a separate migration of that data.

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

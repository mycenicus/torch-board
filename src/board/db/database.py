"""
We use SQLite with aiosqlite driver.

SQLite is configured with WAL mode, though with sync=FULL for more data safety guarantees
(meaning data is written after every transaction and not around checkpoints)

A lot of code supports configuration for in-memory DB, for both tests and scripts
or whatever other usecase you might think of
"""

import os
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, override
from uuid import uuid4

from sqlalchemy import Dialect, event, select, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.pool import AsyncAdaptedQueuePool
from sqlalchemy.types import DateTime, TypeDecorator


# Clanker discovered that uri=true is not the only possibility in sqlalchemy
# source.
# Other options are uri=t, uri=1, uri=y, ...
def _query_flag_is_true(value: str | tuple[str, ...] | None) -> bool:
    # Repeated query parameters are ambiguous; require exactly one value.
    if isinstance(value, tuple):
        if len(value) != 1:
            return False
        value = value[0]

    if not isinstance(value, str):
        return False

    return value.strip().casefold() in {"1", "true", "yes", "on", "y", "t"}


def is_in_memory_sqlite_url(database_url: str | URL) -> bool:
    url = make_url(database_url)

    if url.get_backend_name() != "sqlite":
        return False

    if url.database in (None, "", ":memory:"):
        return True

    is_sqlite_uri = url.database.startswith("file:") and _query_flag_is_true(
        url.query.get("uri")
    )
    is_memory_uri = url.query.get("mode") == "memory" or url.database.startswith(
        "file::memory:"
    )

    return is_sqlite_uri and is_memory_uri


def normalize_database_url(database_url: str):
    """Use the async driver for SQLite URLs."""
    url = make_url(database_url)
    if url.drivername in {"sqlite", "sqlite+pysqlite"}:
        return url.set(drivername="sqlite+aiosqlite").render_as_string(
            hide_password=False
        )
    return database_url


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DATABASE_DIR = PROJECT_ROOT / "data"
DEFAULT_DATABASE_URL = f"sqlite+aiosqlite:///{DATABASE_DIR / 'training_monitor.db'}"


DATABASE_URL = normalize_database_url(
    os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)
)
IS_IN_MEMORY_DB = is_in_memory_sqlite_url(DATABASE_URL)
ENGINE_DATABASE_URL = DATABASE_URL


engine_options: dict[str, object] = {
    # "echo": True,
    "pool_size": 5,
    "max_overflow": 10,
    "pool_pre_ping": True,
    "pool_recycle": 3600,
}

if DATABASE_URL.startswith("sqlite"):
    engine_options["connect_args"] = {"check_same_thread": False}

if IS_IN_MEMORY_DB:
    # Distinct DBAPI connections share the memory database but retain their
    # own transaction state. The app lifespan keeps the database alive.
    # Using UUID is required for multiple app instances.
    ENGINE_DATABASE_URL = f"sqlite+aiosqlite:///file:torch_board_{uuid4().hex}?mode=memory&cache=shared&uri=true"  # pyright: ignore[reportConstantRedefinition]
    engine_options["poolclass"] = AsyncAdaptedQueuePool
else:
    DATABASE_DIR.mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True)
class DBLimits:
    max_vars: int

    def calc_chunk_size(self, binds_per_key: int) -> int:
        if not 0 < binds_per_key <= self.max_vars:
            raise ValueError("A lookup key must fit within SQLite's variable limit")
        return self.max_vars // binds_per_key


async def sqlite_limits(session: AsyncSession) -> DBLimits:
    """Cache the compile-time ceiling for the physical connection in this transaction."""
    connection = await session.connection()
    limits = connection.info.get("board.sqlite_limits")
    if isinstance(limits, DBLimits):
        return limits

    version_str = await connection.scalar(text("SELECT sqlite_version()"))
    version_tuple = tuple(int(p) for p in version_str.split(".")[:3])
    maximum = 32_766 if version_tuple >= (3, 32, 0) else 999

    # check if PRAGMA compile_options redefines it
    options = await connection.scalars(text("PRAGMA compile_options"))
    maximum = next(
        (
            int(option.split("=", 1)[1])
            for option in options
            if option.startswith("MAX_VARIABLE_NUMBER=")
        ),
        999,  # Conservative when SQLite omits compile-option diagnostics.
    )
    limits = DBLimits(maximum)
    connection.info["board.sqlite_limits"] = limits
    return limits


def configure_sqlite_engine_runtime(target: AsyncEngine, *, file_backed: bool) -> None:
    """
    Enforce foreign keys and let file-backed readers overlap writes in WAL mode.

    1. journal_mode=WAL: Turn on WAL mode
    2. foreign_keys: Turn on foreign keys
    3. busy_timeout: Wait for 5 seconds when write is blocked, instead of immediately database is locked
    4. temp_store=MEMORY: keep temporary tables and indexes in memory
    5. cache_size=-64000: allocate 64MB for page cache
    6. journal_size_limit=67108864: 64MB hard cap for WAL log
    7. mmap_size=134217728: 128MB for mmap
    """

    @event.listens_for(target.sync_engine, "connect")
    def _set_sqlite_pragmas(dbapi_connection: Any, _record: Any) -> None:  # pyright: ignore[reportExplicitAny, reportAny]
        cursor = dbapi_connection.cursor()  # pyright: ignore[reportAny]
        try:
            cursor.execute("PRAGMA foreign_keys=ON;")  # pyright: ignore[reportAny]
            cursor.execute("PRAGMA busy_timeout=5000;")  # pyright: ignore[reportAny]
            cursor.execute("PRAGMA temp_store=MEMORY;")  # pyright: ignore[reportAny]
            cursor.execute("PRAGMA cache_size=-64000;")  # pyright: ignore[reportAny]
            cursor.execute("PRAGMA journal_size_limit=67108864")  # pyright: ignore[reportAny]
            cursor.execute("PRAGMA mmap_size=134217728")  # pyright: ignore[reportAny]
            if file_backed:
                cursor.execute("PRAGMA journal_mode=WAL")  # pyright: ignore[reportAny]
        finally:
            cursor.close()  # pyright: ignore[reportAny]


engine = create_async_engine(ENGINE_DATABASE_URL, **engine_options)

if engine.dialect.name == "sqlite":
    configure_sqlite_engine_runtime(engine, file_backed=not IS_IN_MEMORY_DB)

AsyncSessionLocal = async_sessionmaker(bind=engine, expire_on_commit=False)


class TelemetryBase(DeclarativeBase):
    pass


async def check_database_schema(session: AsyncSession) -> None:
    """Check that all application tables and mapped columns can be queried."""
    for table in TelemetryBase.metadata.sorted_tables:
        await session.execute(select(table).limit(0))


async def get_db() -> AsyncGenerator[AsyncSession]:
    async with AsyncSessionLocal() as session:
        try:
            yield session
        finally:
            await session.close()


class TZDateTime(TypeDecorator[datetime]):
    """Store naive UTC and return an explicit UTC offset on reads."""

    impl = DateTime
    cache_ok = True

    @override
    def process_bind_param(
        self, value: datetime | None, dialect: Dialect
    ) -> datetime | None:
        if value is not None:
            if value.utcoffset() is None:
                raise ValueError("TZDateTime requires a timezone-aware datetime")
            value = value.astimezone(UTC).replace(tzinfo=None)
        return value

    @override
    def process_result_value(
        self, value: datetime | None, dialect: Dialect
    ) -> datetime | None:
        if value is not None:
            value = (
                value.replace(tzinfo=UTC)
                if value.utcoffset() is None
                else value.astimezone(UTC)
            )
        return value

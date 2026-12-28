"""Benchmark-only SQLAlchemy schemas, insert strategies and temporary file databases."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from uuid import UUID

from sqlalchemy import (
    URL,
    CheckConstraint,
    Constraint,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    MetaData,
    PrimaryKeyConstraint,
    Table,
    UniqueConstraint,
    insert,
    select,
    update,
)
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import SmallInteger

from board.api.schemas import MetricFloatResponse
from board.db.catalog import CatalogBatch
from board.db.database import TelemetryBase, TZDateTime, configure_sqlite_engine_runtime
from board.db.models import Experiment, IngestionReceipt, Run
from board.db.writer import (
    CATALOG,
    METRICS,
    MetricRow,
    MetricRowWriter,
    insert_metric_rows,
)
from board.db.writer import SERIES as PRODUCTION_SERIES

RUN_IDS = ("a" * 32, "b" * 32, *(f"{i:032x}" for i in range(2, 128)))
RUN_UUIDS = tuple(UUID(value) for value in RUN_IDS)
COMMON = [cast(Table, model.__table__) for model in (Experiment, Run, IngestionReceipt)]


class LegacyBase(DeclarativeBase):
    pass


for table in COMMON:
    table.to_metadata(LegacyBase.metadata)


class LegacyMetric(LegacyBase):
    __tablename__: str = "metric"
    __table_args__ = (
        CheckConstraint(
            "(nonfinite = 0 AND value IS NOT NULL) "
            "OR (nonfinite IN (1, 2, 3) AND value IS NULL)",
            name="value_matches_nonfinite",
        ),
        {"sqlite_autoincrement": True},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    run_id: Mapped[UUID] = mapped_column(ForeignKey("run.id"))
    name: Mapped[str] = mapped_column(
        CheckConstraint("length(name) > 0", name="name_not_empty")
    )
    value: Mapped[float | None] = mapped_column()
    nonfinite: Mapped[int] = mapped_column(SmallInteger, server_default="0")
    step: Mapped[int] = mapped_column(
        CheckConstraint("step >= 0", name="step_positive")
    )
    recorded_at: Mapped[datetime] = mapped_column(
        TZDateTime, default=lambda: datetime.now(UTC)
    )


METRIC = cast(Table, LegacyMetric.__table__)


async def insert_legacy_rows(
    session: AsyncSession, rows: list[MetricRow]
) -> list[MetricFloatResponse]:
    result = await session.execute(insert(METRIC).returning(*METRIC.c), rows)
    return [MetricFloatResponse.model_validate(row) for row in result.mappings()]


RUN_NAME = ("run_id", "name")
SERIES = ("series_id",)
SERIES_RUN = ("series_id", "run_id")
BY_ID = ("id",)
BY_SERIES_STEP = ("series_id", "step", "id")
RUN_CURSOR = ("run_id", "id")
SERIES_CURSOR = ("series_id", "id")
PAYLOAD = ("value", "nonfinite")


@dataclass(frozen=True)
class Candidate:
    """A complete point storage specification. Empty tuples mean no extra index."""

    code: str
    point_identity: tuple[str, ...]
    history_index: tuple[str, ...] = ()
    cursor_index: tuple[str, ...] = ()
    primary_key: tuple[str, ...] = BY_ID
    allocator: bool = False
    catalog: bool = False

    @property
    def stores_run_id(self) -> bool:
        return "run_id" in self.point_identity

    @property
    def uses_series(self) -> bool:
        return "series_id" in self.point_identity

    @property
    def label(self) -> str:
        identity = " + ".join(self.point_identity)
        if self.primary_key == BY_SERIES_STEP:
            history = "series/step primary key"
        elif self.history_index:
            history = "index (" + ", ".join(self.history_index) + ")"
        else:
            history = "no history index"
        cursor = ", ".join(self.cursor_index) or "none"
        return f"{self.code} · {identity} · {history} · cursor=({cursor}) · allocator={'yes' if self.allocator else 'no'} · catalog={'yes' if self.catalog else 'no'}"

    def describe(self) -> dict[str, Any]:
        tables = [table.name for table in COMMON] + ["metric"]
        if self.uses_series:
            tables.append("metric_series")
        if self.allocator:
            tables.append("metric_id_allocator")
        if self.catalog:
            tables.append("metric_catalog")
        return {
            "code": self.code,
            "description": self.label,
            "tables": tables,
            "point_identity": self.point_identity,
            "metric_series": self.uses_series,
            "metric_id_allocator": self.allocator,
            "metric_catalog": self.catalog,
            "metric_primary_key": self.primary_key,
            "without_rowid": self.primary_key == BY_SERIES_STEP,
            "observation_id": "transactional counter + unique(id)"
            if self.allocator
            else "INTEGER PRIMARY KEY AUTOINCREMENT",
            "metric_history_index": self.history_index,
            "metric_cursor_index": self.cursor_index,
        }


# Each case spells out point identity and secondary indexes. B4 adds the
# summary table to B3. D1 adds only a cursor index to D0.
CANDIDATES = (
    Candidate("A0", RUN_NAME),
    Candidate("A1", RUN_NAME, (*RUN_NAME, "step", "id"), RUN_CURSOR),
    Candidate("A2", RUN_NAME, (*RUN_NAME, "step", "id", *PAYLOAD), RUN_CURSOR),
    Candidate("B0", SERIES),
    Candidate("B1", SERIES, (*SERIES, "step"), SERIES_CURSOR),
    Candidate("B2", SERIES, BY_SERIES_STEP, SERIES_CURSOR),
    Candidate("B3", SERIES, (*BY_SERIES_STEP, *PAYLOAD), SERIES_CURSOR),
    Candidate("B4", SERIES, (*BY_SERIES_STEP, *PAYLOAD), SERIES_CURSOR, catalog=True),
    Candidate("C1", SERIES_RUN, (*BY_SERIES_STEP, *PAYLOAD), RUN_CURSOR),
    Candidate("D0", SERIES, primary_key=BY_SERIES_STEP, allocator=True),
    Candidate(
        "D1",
        SERIES,
        cursor_index=SERIES_CURSOR,
        primary_key=BY_SERIES_STEP,
        allocator=True,
    ),
    Candidate("D2", SERIES, primary_key=BY_SERIES_STEP, allocator=True, catalog=True),
)
BY_CODE = {candidate.code: candidate for candidate in CANDIDATES}


def candidate_matrix() -> str:
    """The same table is available from the command line and the Markdown report."""
    lines = [
        "| ID | Identity on metric | Primary key | Extra history index | Extra cursor index | Series table | ID allocator | Catalog |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for candidate in CANDIDATES:
        fields = [
            candidate.code,
            ", ".join(candidate.point_identity),
            ", ".join(candidate.primary_key),
            ", ".join(candidate.history_index) or "—",
            ", ".join(candidate.cursor_index) or "—",
            *(
                "yes" if flag else "no"
                for flag in (
                    candidate.uses_series,
                    candidate.allocator,
                    candidate.catalog,
                )
            ),
        ]
        lines.append("| " + " | ".join(fields) + " |")
    return "\n".join(lines)


@dataclass
class Storage:
    candidate: Candidate
    metric: Table
    series: Table | None = None
    allocator: Table | None = None
    catalog: Table | None = None

    @property
    def writer(self) -> MetricRowWriter:
        if self.series is None:
            return insert_legacy_rows
        if self.candidate.code == "B4":
            return insert_metric_rows
        return self.insert_normalized

    async def insert_normalized(
        self, session: AsyncSession, rows: list[MetricRow]
    ) -> list[MetricFloatResponse]:
        assert self.series is not None
        series = self.series

        # Production-style lookup inside the writer transaction. An external cache
        # would need commit-aware updates and invalidation; do not assume one here.
        keys = {(row["run_id"], row["name"]) for row in rows}
        run_ids = {key[0] for key in keys}
        lookup = select(series.c.run_id, series.c.name, series.c.id).where(
            series.c.run_id.in_(run_ids)
        )
        by_key = {(r.run_id, r.name): r.id for r in await session.execute(lookup)}
        missing = keys - by_key.keys()
        if missing:
            await session.execute(
                sqlite_insert(series).on_conflict_do_nothing(
                    index_elements=[series.c.run_id, series.c.name]
                ),
                [
                    {"run_id": run_id, "name": name}
                    for run_id, name in sorted(missing, key=str)
                ],
            )
            by_key = {(r.run_id, r.name): r.id for r in await session.execute(lookup)}

        identities = {sid: key for key, sid in by_key.items()}
        payload = []
        for row in rows:
            point = {
                name: value
                for name, value in row.items()
                if name not in ("run_id", "name")
            }
            point["series_id"] = by_key[row["run_id"], row["name"]]
            if self.candidate.stores_run_id:
                point["run_id"] = row["run_id"]
            payload.append(point)

        if self.allocator is not None:
            end = await session.scalar(
                update(self.allocator)
                .values(last_id=self.allocator.c.last_id + len(payload))
                .returning(self.allocator.c.last_id)
            )
            assert end is not None
            for observation_id, point in enumerate(payload, end - len(payload) + 1):
                point["id"] = observation_id

        result = await session.execute(
            insert(self.metric).returning(*self.metric.c), payload
        )
        records = []
        summaries = CatalogBatch()
        for mapping in result.mappings():
            series_id = mapping["series_id"]
            run_id, name = identities[series_id]
            record = MetricFloatResponse.model_validate(
                {
                    "id": mapping["id"],
                    "run_id": run_id,
                    "name": name,
                    "step": mapping["step"],
                    "value": mapping["value"],
                    "nonfinite": mapping["nonfinite"],
                    "recorded_at": mapping["recorded_at"],
                }
            )
            records.append(record)
            if self.catalog is not None:
                summaries.add(series_id, record)

        if self.catalog is not None:
            await summaries.flush(session, self.catalog)
        return records


def define_storage(candidate: Candidate) -> Storage:
    """Bind B4 to the application schema and isolate experimental mappings."""
    if candidate.code == "B4":
        return Storage(candidate, METRICS, PRODUCTION_SERIES, catalog=CATALOG)
    if not candidate.uses_series:
        return Storage(candidate, METRIC)

    class Base(DeclarativeBase):
        pass

    for table in COMMON:
        table.to_metadata(Base.metadata)

    class MetricSeries(Base):
        __tablename__ = "metric_series"
        __table_args__ = (
            UniqueConstraint("run_id", "name"),
            CheckConstraint("length(name)>0", name="series_name_not_empty"),
        )
        id: Mapped[int] = mapped_column(primary_key=True)
        run_id: Mapped[UUID] = mapped_column(ForeignKey("run.id"))
        name: Mapped[str] = mapped_column()

    series = cast(Table, MetricSeries.__table__)
    constraints: list[Constraint] = [
        CheckConstraint("step>=0"),
        CheckConstraint(
            "(nonfinite=0 AND value IS NOT NULL) OR (nonfinite IN (1,2,3) AND value IS NULL)"
        ),
    ]
    if candidate.stores_run_id:
        series.append_constraint(UniqueConstraint("id", "run_id"))
        constraints.append(
            ForeignKeyConstraint(
                ["series_id", "run_id"], ["metric_series.id", "metric_series.run_id"]
            )
        )
    if candidate.allocator:
        constraints.extend(
            (PrimaryKeyConstraint(*candidate.primary_key), UniqueConstraint("id"))
        )

    class MetricPoint(Base):
        __tablename__ = "metric"
        __table_args__ = (
            *constraints,
            {
                "sqlite_autoincrement": not candidate.allocator,
                "sqlite_with_rowid": not candidate.allocator,
            },
        )
        id: Mapped[int] = mapped_column(
            primary_key=not candidate.allocator, autoincrement=not candidate.allocator
        )
        series_id: Mapped[int] = mapped_column(ForeignKey("metric_series.id"))
        if candidate.stores_run_id:
            run_id: Mapped[UUID] = mapped_column(ForeignKey("run.id"))
        step: Mapped[int] = mapped_column()
        value: Mapped[float | None] = mapped_column()
        nonfinite: Mapped[int] = mapped_column(
            SmallInteger, default=0, server_default="0"
        )
        recorded_at: Mapped[datetime] = mapped_column(TZDateTime)

    allocator = None
    if candidate.allocator:

        class MetricIdAllocator(Base):
            __tablename__ = "metric_id_allocator"
            singleton: Mapped[int] = mapped_column(
                CheckConstraint("singleton=1"), primary_key=True
            )
            last_id: Mapped[int] = mapped_column()

        allocator = cast(Table, MetricIdAllocator.__table__)

    catalog = None
    if candidate.catalog:

        class MetricCatalog(Base):
            __tablename__ = "metric_catalog"
            series_id: Mapped[int] = mapped_column(
                ForeignKey("metric_series.id"), primary_key=True
            )
            point_count: Mapped[int] = mapped_column()
            nonfinite_count: Mapped[int] = mapped_column()
            first_step: Mapped[int] = mapped_column()
            latest_id: Mapped[int] = mapped_column()
            latest_step: Mapped[int] = mapped_column()
            latest_value: Mapped[float | None] = mapped_column()
            latest_nonfinite: Mapped[int] = mapped_column()

        catalog = cast(Table, MetricCatalog.__table__)

    return Storage(
        candidate, cast(Table, MetricPoint.__table__), series, allocator, catalog
    )


def create_indexes(conn: Connection, storage: Storage) -> None:
    # Attaching indexes to a copy keeps the production model metadata intact.
    metric = storage.metric.to_metadata(MetaData())
    for name, columns in (
        ("metric_history", storage.candidate.history_index),
        ("metric_cursor", storage.candidate.cursor_index),
    ):
        if columns:
            Index(name, *(metric.c[key] for key in columns)).create(conn)


@asynccontextmanager
async def open_database(
    path: Path,
) -> AsyncIterator[tuple[AsyncEngine, async_sessionmaker[AsyncSession]]]:
    """Use the application's connection configuration on an isolated file."""
    engine = create_async_engine(
        URL.create("sqlite+aiosqlite", database=str(path.resolve()))
    )
    configure_sqlite_engine_runtime(engine, file_backed=True)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield engine, factory
    finally:
        await engine.dispose()


@asynccontextmanager
async def database(
    path: Path, candidate: Candidate, run_count: int
) -> AsyncIterator[tuple[async_sessionmaker[AsyncSession], Storage]]:
    storage = define_storage(candidate)
    async with open_database(path) as (engine, factory):
        async with engine.begin() as conn:
            if candidate.code == "B4":
                await conn.run_sync(TelemetryBase.metadata.create_all)
            else:
                await conn.run_sync(
                    lambda sync: TelemetryBase.metadata.create_all(sync, tables=COMMON)
                )
                if storage.series is None:
                    await conn.run_sync(METRIC.create)
                if storage.series is not None:
                    tables = [storage.series, storage.metric]
                    if storage.allocator is not None:
                        tables.append(storage.allocator)
                    if storage.catalog is not None:
                        tables.append(storage.catalog)
                    await conn.run_sync(
                        lambda sync: storage.metric.metadata.create_all(
                            sync, tables=tables
                        )
                    )
                    if storage.allocator is not None:
                        await conn.execute(
                            insert(storage.allocator).values(singleton=1, last_id=0)
                        )
                await conn.run_sync(create_indexes, storage)
        async with factory.begin() as session:
            session.add_all(
                [
                    Run(
                        id=run_id,
                        experiment=Experiment(name="benchmark"),
                        name="benchmark",
                        model_name="attention",
                    )
                    for run_id in RUN_UUIDS[:run_count]
                ]
            )
        yield factory, storage

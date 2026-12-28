"""Shared workload, SQLAlchemy storage candidates and actual board writer benchmarks."""

from __future__ import annotations

import asyncio
import json
import math
import platform
import random
import resource
import statistics
import subprocess
import sys
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from itertools import groupby, pairwise
from pathlib import Path
from time import perf_counter
from typing import Any, cast
from uuid import UUID

from algorithms import Point, Row  # pyright: ignore[reportImplicitRelativeImport]
from sqlalchemy import (
    Select,
    case,
    func,
    select,
    text,
)
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
)
from storage import RUN_IDS, RUN_UUIDS, Storage, open_database  # pyright: ignore[reportImplicitRelativeImport]

from board.api.schemas import RunMetricsRequest
from board.db.idempotency import make_receipt
from board.db.models import IngestionReceipt
from board.db.writer import (
    MetricWrite,
    persist_metrics,
)
from board.telemetry.processor import MAX_METRICS_PER_FLUSH
from board.telemetry.schemas import MAX_METRICS_PER_BATCH

Report = dict[str, Any]


STATISTICS = (
    ("grad_norm", ""),
    ("grad_norm", ".q"),
    ("grad_norm", ".k"),
    ("grad_norm", ".v"),
    ("grad_norm", ".out"),
    ("param_norm", ""),
)
STAMP = datetime(2026, 12, 22, tzinfo=UTC)


@dataclass(frozen=True)
class Workload:
    steps: int = 1000
    layers: int = 32
    metrics_per_layer: int = 6
    seed: int = 42
    runs: int = 2
    mixed: bool = False
    batch_steps: int = 51

    def __post_init__(self) -> None:
        if not (
            self.steps > 0 and self.layers > 0 and 1 <= self.metrics_per_layer <= 6
        ):
            raise ValueError("Use positive steps/layers and 1–6 metrics per layer")
        if not 1 <= self.runs <= len(RUN_IDS) or not 1 <= self.batch_steps <= 200:
            raise ValueError("Use 1–128 runs and 1–200 steps per transaction")
        if self.series_count + int(self.mixed) > MAX_METRICS_PER_BATCH:
            raise ValueError(
                f"A logged step must fit within the {MAX_METRICS_PER_BATCH}-sample request limit"
            )
        if (
            self.batch_steps * (self.series_count + int(self.mixed))
            > MAX_METRICS_PER_FLUSH
        ):
            raise ValueError(
                "A transaction must fit within the 10,000-observation limit"
            )

    @property
    def series_count(self) -> int:
        return self.layers * self.metrics_per_layer

    @property
    def names(self) -> list[str]:
        return [
            f"{stat}/h.{layer}.attn{suffix}"
            for layer in range(self.layers)
            for stat, suffix in STATISTICS[: self.metrics_per_layer]
        ]


@dataclass(frozen=True)
class Request:
    run_id: str
    number: int
    samples: list[tuple[int, str, int, float | None, int]]


def requests(
    workload: Workload, start: int = 0, stop: int | None = None
) -> Iterator[Request]:
    """Each step uses an independent seed, allowing an exact reproducible tail."""
    names = workload.names
    for step in range(start, workload.steps if stop is None else stop):
        for run_index in range(workload.runs):
            rng = random.Random(
                workload.seed + step * max(2, workload.runs) + run_index
            )
            samples = []
            for ordinal, name in enumerate(names):
                if workload.mixed and (step + ordinal) % (17 + ordinal % 7) == 0:
                    continue
                value = 1.0 + math.sin(step / 80 + ordinal / 19) + rng.random() * 0.03
                if step % 97 == 21 and ordinal % 13 == 0:
                    value += 100.0
                if step % 101 == 23 and ordinal % 11 == 0:
                    value -= 100.0
                code = 0
                if workload.mixed:
                    if step % 101 in (31, 32, 33) and ordinal % 5 == 0:
                        code = step % 101 - 30
                    elif step % 211 in range(80, 91) and ordinal % 7 == 0:
                        code = 1
                    if step % 47 == 7 and ordinal % 3 == 0:
                        value = 0.0
                recorded_step = (
                    max(0, step - 4)
                    if workload.mixed and step % 29 == 5 and ordinal % 31 == 0
                    else step
                )
                samples.append(
                    (ordinal, name, recorded_step, None if code else value, code)
                )
            if workload.mixed and step % 19 == 5 and samples:
                ordinal, name, recorded_step, _, _ = samples[0]
                samples.append((ordinal, name, recorded_step, 0.125, 0))
            yield Request(RUN_IDS[run_index], step * workload.runs + run_index, samples)


def writes(
    workload: Workload, start: int = 0, stop: int | None = None
) -> Iterable[MetricWrite]:
    # Each application request has one step. Split mixed fixtures at step
    # changes, preserving ingestion order and the endpoint's validation rules.
    for request in requests(workload, start, stop):
        run_id = UUID(request.run_id)
        for part, (step, samples) in enumerate(
            groupby(request.samples, key=lambda sample: sample[2])
        ):
            payload = RunMetricsRequest.model_validate(
                {
                    "step": step,
                    "metrics": [
                        {
                            "name": name,
                            "value": value
                            if kind == 0
                            else (None, float("nan"), float("inf"), float("-inf"))[
                                kind
                            ],
                        }
                        for _, name, _, value, kind in samples
                    ],
                }
            )
            receipt = make_receipt(
                run_id,
                "metrics",
                UUID(int=request.number * 256 + part + 1),
                payload.model_dump(),
            )
            yield MetricWrite(receipt, payload, STAMP)


async def populate(
    factory: async_sessionmaker[AsyncSession],
    storage: Storage,
    workload: Workload,
    start: int = 0,
    stop: int | None = None,
) -> Report:
    times: list[float] = []
    count = receipt_count = 0
    batch: list[MetricWrite] = []
    batch_points = 0
    end = perf_counter()

    async def flush() -> None:
        nonlocal count, receipt_count, batch_points
        tick = perf_counter()
        outcomes, records = await persist_metrics(
            factory, batch, insert_rows=storage.writer
        )
        times.append(perf_counter() - tick)
        assert outcomes == ["committed"] * len(batch)
        assert len(records) == batch_points
        assert all(a.id < b.id for a, b in pairwise(records))
        count += len(records)
        receipt_count += len(batch)
        batch.clear()
        batch_points = 0

    for write in writes(workload, start, stop):
        size = len(write.payload.metrics)
        if batch and (
            len(batch) >= workload.batch_steps
            or batch_points + size > MAX_METRICS_PER_FLUSH
        ):
            await flush()
        batch.append(write)
        batch_points += size
    if batch:
        await flush()
    return {
        "observations": count,
        "receipts": receipt_count,
        "transactions": len(times),
        "writer_seconds": sum(times),
        "wall_seconds": perf_counter() - end,
        "points_per_second": count / sum(times),
        "transaction_latency": quantiles(times),
    }


async def check_counts(
    factory: async_sessionmaker[AsyncSession],
    storage: Storage,
    observations: int,
    receipts: int,
) -> None:
    async with factory() as session:
        assert (
            await session.scalar(select(func.count()).select_from(storage.metric))
            == observations
        )
        assert (
            await session.scalar(select(func.count()).select_from(IngestionReceipt))
            == receipts
        )
        if storage.catalog is not None:
            assert (
                await session.scalar(
                    select(func.coalesce(func.sum(storage.catalog.c.point_count), 0))
                )
                == observations
            )


async def history_keys(
    session: AsyncSession,
    storage: Storage,
    names: list[str],
    run_id: UUID = RUN_UUIDS[0],
) -> list[str | int]:
    if storage.series is None:
        return list(names)
    table = storage.series
    return list(
        await session.scalars(
            select(table.c.id).where(table.c.run_id == run_id, table.c.name.in_(names))
        )
    )


def history_statement(
    storage: Storage,
    keys: list[str | int],
    start: int,
    end: int,
    watermark: int,
    run_id: UUID = RUN_UUIDS[0],
) -> Select[*tuple[Any, ...]]:
    metric = storage.metric.c
    key = metric.name if storage.series is None else metric.series_id
    statement = select(
        key.label("series"), metric.step, metric.id, metric.value, metric.nonfinite
    ).where(
        key.in_(keys),
        metric.step.between(start, end),
        metric.id <= watermark,
    )
    if storage.series is None:
        statement = statement.where(metric.run_id == run_id)
    return statement.order_by(key, metric.step, metric.id)


async def timed_query(
    session: AsyncSession, statement: Select[*tuple[Any, ...]], repeats: int
) -> Report:
    samples = []
    rows = []
    for iteration in range(repeats + 1):
        start = perf_counter()
        rows = (await session.execute(statement)).all()
        if iteration:
            samples.append(perf_counter() - start)
    # SQLite EXPLAIN accepts a SQLAlchemy-compiled, literal-bound statement.
    connection = await session.connection()
    compiled = statement.compile(
        dialect=connection.dialect, compile_kwargs={"literal_binds": True}
    )
    plan = [
        cast(str, row._mapping["detail"])
        for row in await connection.exec_driver_sql(f"EXPLAIN QUERY PLAN {compiled}")
    ]
    return {"latency": quantiles(samples), "rows": len(rows), "plan": plan}


def run_points(
    storage: Storage, run_id: UUID = RUN_UUIDS[0]
) -> Select[*tuple[Any, ...]]:
    metric = storage.metric
    key = metric.c.name if storage.series is None else metric.c.series_id
    base = select(
        key.label("series"),
        metric.c.step,
        metric.c.id,
        metric.c.value,
        metric.c.nonfinite,
        metric.c.recorded_at,
    )
    if storage.series is None or storage.candidate.stores_run_id:
        base = base.where(metric.c.run_id == run_id)
    else:
        base = base.join(
            storage.series, storage.series.c.id == metric.c.series_id
        ).where(storage.series.c.run_id == run_id)
    return base


def cursor_statement(
    storage: Storage, after_id: int, limit: int = 500, run_id: UUID = RUN_UUIDS[0]
) -> Select[*tuple[Any, ...]]:
    return (
        run_points(storage, run_id)
        .where(storage.metric.c.id > after_id)
        .order_by(storage.metric.c.id)
        .limit(limit)
    )


async def catalog_and_cursor(
    factory: async_sessionmaker[AsyncSession], storage: Storage, repeats: int
) -> Report:
    metric = storage.metric
    base = run_points(storage)
    points = base.add_columns(
        func.row_number()
        .over(
            partition_by=base.selected_columns.series,
            order_by=(metric.c.step.desc(), metric.c.id.desc()),
        )
        .label("position")
    ).subquery()
    stats = (
        select(
            points.c.series,
            func.count().label("count"),
            func.sum(case((points.c.nonfinite != 0, 1), else_=0)).label(
                "nonfinite_count"
            ),
            func.min(points.c.step).label("first"),
            func.max(case((points.c.position == 1, points.c.id))).label("latest"),
        )
        .group_by(points.c.series)
        .subquery()
    )
    catalog = (
        select(
            stats.c.series,
            stats.c.count,
            stats.c.nonfinite_count,
            stats.c.first,
            stats.c.latest,
            points.c.step,
            points.c.value,
            points.c.nonfinite,
        )
        .select_from(stats)
        .join(points, points.c.id == stats.c.latest)
        .order_by(stats.c.series)
    )
    async with factory() as session:
        watermark = await session.scalar(select(func.max(metric.c.id)))
        assert watermark is not None
        derived = await timed_query(session, catalog, repeats)
        result = {
            "derived_catalog": derived,
            "cursor_start": await timed_query(
                session,
                cursor_statement(storage, 0),
                repeats,
            ),
            "cursor_head": await timed_query(
                session,
                cursor_statement(storage, max(0, watermark - 2000)),
                repeats,
            ),
        }
        if storage.catalog is not None:
            assert storage.series is not None
            c = storage.catalog.c
            maintained = (
                select(
                    c.series_id,
                    c.point_count,
                    c.nonfinite_count,
                    c.first_step,
                    c.latest_id,
                    c.latest_step,
                    c.latest_value,
                    c.latest_nonfinite,
                )
                .join(storage.series, storage.series.c.id == c.series_id)
                .where(storage.series.c.run_id == RUN_UUIDS[0])
                .order_by(c.series_id)
            )
            assert (await session.execute(maintained)).all() == (
                await session.execute(catalog)
            ).all()
            result["maintained_catalog"] = await timed_query(
                session, maintained, repeats
            )
        return result


async def concurrent_reads(
    factory: async_sessionmaker[AsyncSession],
    storage: Storage,
    workload: Workload,
    tail_steps: int,
) -> Report:
    done = asyncio.Event()
    ready = [asyncio.Event(), asyncio.Event()]

    async def reader(index: int, names: list[str]) -> Report:
        times = []
        try:
            async with factory() as session:
                keys = await history_keys(session, storage, names)
                ready[index].set()
                while not done.is_set() or not times:
                    start = perf_counter()
                    watermark = await session.scalar(
                        select(func.max(storage.metric.c.id))
                    )
                    assert watermark is not None
                    statement = history_statement(
                        storage, keys, 0, workload.steps + tail_steps - 1, watermark
                    )
                    (await session.execute(statement)).all()
                    times.append(perf_counter() - start)
                    await session.rollback()
        finally:
            ready[index].set()
        return {"latency": quantiles(times)}

    tasks = [
        asyncio.create_task(reader(0, workload.names[:: workload.metrics_per_layer])),
        asyncio.create_task(reader(1, workload.names[-workload.metrics_per_layer :])),
    ]
    try:
        await asyncio.gather(*(event.wait() for event in ready))
        writer = await populate(
            factory, storage, workload, workload.steps, workload.steps + tail_steps
        )
    finally:
        done.set()
        readers = await asyncio.gather(*tasks)
    return {"writer": writer, "readers": readers}


def quantiles(samples: list[float]) -> Report:
    if not samples:
        return {"count": 0}
    ordered = sorted(samples)
    return {
        "count": len(samples),
        "p50_ms": statistics.median(ordered) * 1000,
        "p95_ms": ordered[math.ceil(len(ordered) * 0.95) - 1] * 1000,
        "max_ms": ordered[-1] * 1000,
    }


def grouped_rows(rows: Iterable[Row]) -> dict[str | int, list[Point]]:
    result: dict[str | int, list[Point]] = {}
    for series, step, observation_id, value, nonfinite in rows:
        result.setdefault(series, []).append((step, observation_id, value, nonfinite))
    return result


def encode_columns(rows: Iterable[Row]) -> bytes:
    return json.dumps(
        {
            str(key): {
                "steps": [p[0] for p in points],
                "ids": [p[1] for p in points],
                "values": [p[2] for p in points],
                "nonfinite": [p[3] for p in points],
            }
            for key, points in grouped_rows(rows).items()
        },
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


async def sqlite_version(factory: async_sessionmaker[AsyncSession]) -> str:
    async with factory() as session:
        version = await session.scalar(select(func.sqlite_version()))
        assert isinstance(version, str)
        return version


async def database_stats(
    factory: async_sessionmaker[AsyncSession], path: Path
) -> Report:
    async with factory() as session:
        settings = {
            key: (await session.execute(text(f"PRAGMA {key}"))).scalar_one()
            for key in (
                "journal_mode",
                "synchronous",
                "foreign_keys",
                "busy_timeout",
                "temp_store",
                "cache_size",
                "journal_size_limit",
                "mmap_size",
                "wal_autocheckpoint",
                "page_size",
            )
        }
        ddl = dict(
            (
                await session.execute(
                    text(
                        "SELECT name, sql FROM sqlite_schema WHERE type IN ('table','index') "
                        "AND name NOT LIKE 'sqlite_%' AND sql IS NOT NULL ORDER BY name"
                    )
                )
            )
            .tuples()
            .all()
        )
        wal = path.with_name(path.name + "-wal")
        wal_size = wal.stat().st_size if wal.exists() else 0
        await session.execute(text("PRAGMA wal_checkpoint(TRUNCATE)"))
        try:
            objects = dict(
                (
                    await session.execute(
                        text("SELECT name,sum(pgsize) FROM dbstat GROUP BY name")
                    )
                )
                .tuples()
                .all()
            )
        except OperationalError:
            # dbstat is an optional SQLite build feature.
            objects = {}
    return {
        "settings": settings,
        "database_bytes": path.stat().st_size,
        "wal_bytes_before_checkpoint": wal_size,
        "objects_bytes": objects,
        "schema_sql": ddl,
    }


def metadata(workload: Workload, version: str) -> Report:
    return {
        "python": sys.version.split()[0],
        "sqlite": version,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "revision": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip(),
        "workload": asdict(workload),
        "peak_process_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }


async def analyze(factory: async_sessionmaker[AsyncSession]) -> None:
    async with factory.begin() as session:
        await session.execute(text("ANALYZE"))


async def storage_reads(
    factory: async_sessionmaker[AsyncSession],
    storage: Storage,
    workload: Workload,
    repeat: int,
    fresh_path: Path | None = None,
) -> Report:
    names = workload.names
    family = names[:: workload.metrics_per_layer]
    scenarios = {
        "one_full": ([names[0]], 0, workload.steps - 1, RUN_UUIDS[0]),
        "one_zoom": (
            [names[0]],
            max(0, workload.steps // 2 - 50),
            min(workload.steps - 1, workload.steps // 2 + 49),
            RUN_UUIDS[0],
        ),
        "family_full": (family, 0, workload.steps - 1, RUN_UUIDS[0]),
        "representatives_full": (
            names[-workload.metrics_per_layer :],
            0,
            workload.steps - 1,
            RUN_UUIDS[0],
        ),
    }
    if workload.runs == 2:
        scenarios["second_run_family"] = (family, 0, workload.steps - 1, RUN_UUIDS[1])
    results = {}
    async with factory() as session:
        watermark = await session.scalar(select(func.max(storage.metric.c.id)))
        assert watermark is not None
        for label, (selected, start, end, run_id) in scenarios.items():
            keys = await history_keys(session, storage, selected, run_id)
            statement = history_statement(storage, keys, start, end, watermark, run_id)
            result = await timed_query(session, statement, repeat)
            if fresh_path is not None:
                async with (
                    open_database(fresh_path) as (_, fresh_factory),
                    fresh_factory() as fresh,
                ):
                    tick = perf_counter()
                    await fresh.connection()
                    opened = perf_counter() - tick
                    tick = perf_counter()
                    rows = (await fresh.execute(statement)).all()
                    assert len(rows) == result["rows"]
                    result["fresh_connection"] = {
                        "open_ms": opened * 1000,
                        "query_ms": (perf_counter() - tick) * 1000,
                    }
            results[label] = result
        keys = await history_keys(session, storage, family)
        statements = [
            history_statement(storage, [key], 0, workload.steps - 1, watermark)
            for key in keys
        ]
        times = []
        count = 0
        for iteration in range(repeat + 1):
            start = perf_counter()
            count = 0
            for statement in statements:
                count += len((await session.execute(statement)).all())
            if iteration:
                times.append(perf_counter() - start)
            assert count == results["family_full"]["rows"]
        results["family_individual_queries"] = {
            "rows": count,
            "queries_per_iteration": len(statements),
            "latency": quantiles(times),
        }
    results.update(await catalog_and_cursor(factory, storage, repeat))
    return results


def encode_response(points: Iterable[Row], annotations: list[tuple[Any, ...]]) -> bytes:
    return (
        b'{"series":'
        + encode_columns(points)
        + b',"annotations":'
        + json.dumps(annotations, separators=(",", ":"), allow_nan=False).encode()
        + b"}"
    )

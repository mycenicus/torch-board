import asyncio
from array import array
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import cast
from uuid import UUID

import aiosqlite
from sqlalchemy import Select, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from board.api.history import (
    MAX_POINTS,
    MAX_SAFE,
    HistoryRequest,
    ReducedHistory,
    ReducedSeries,
    RunHistory,
    SeriesColumns,
)
from board.db.catalog import series_tail_id
from board.db.history_types import HistoryRow, SeriesId
from board.db.models import MetricFloat, MetricSeries, NonfiniteCode

__all__ = [
    "HistoryRow",
    "SeriesId",
    "UnsafeChartInteger",
    "WindowTooLarge",
    "history_chunks",
    "history_query",
    "read_history",
    "resolve_history_snapshot",
    "stream_reduce_history",
]


class UnsafeChartInteger(Exception):
    pass


class WindowTooLarge(Exception):
    pass


async def resolve_history_snapshot(
    session: AsyncSession, run_id: UUID, body: HistoryRequest
) -> int | None:
    requested = MetricSeries.id.in_(body.series_ids)

    if body.snapshot_id is not None:
        stmt = (  # Count how many MetricSeries rows matched run_id
            select(func.count(MetricSeries.id)).where(
                MetricSeries.run_id == run_id, requested
            )
        )
        count = await session.scalar(stmt)
        if count != len(body.series_ids):
            return None
        return body.snapshot_id

    summary = (
        select(
            func.count(MetricSeries.id).filter(requested),
            func.coalesce(func.max(series_tail_id()), 0),
        )
        .select_from(MetricSeries)
        .where(MetricSeries.run_id == run_id)
    )
    count, snapshot = (await session.execute(summary)).one()
    if count != len(body.series_ids):
        return None
    return snapshot


type HistoryQuery = Select[int, int, int, float | None, NonfiniteCode]


async def history_chunks(
    session: AsyncSession, stmt: HistoryQuery, batch_size: int
) -> AsyncGenerator[list[HistoryRow]]:
    """Stream the five scalar columns on this session's SQLite connection."""
    if batch_size < 1:
        raise ValueError("Expected a positive history batch size")

    connection = await session.connection()
    raw = await connection.get_raw_connection()
    driver = raw.driver_connection
    if not isinstance(driver, aiosqlite.Connection):
        raise TypeError("History streaming requires aiosqlite")

    # Expand IN placeholders, leaving the values bound. This query binds only
    # integer limits/IDs and a UUID, stored by SQLAlchemy's SQLite Uuid as hex.
    compiled = stmt.compile(
        dialect=connection.dialect, compile_kwargs={"render_postcompile": True}
    )
    if compiled.positiontup is None:
        raise RuntimeError("Expected positional SQLite parameters")

    params = compiled.params
    values: list[str | int] = []
    for name in compiled.positiontup:
        value = params[name]
        if isinstance(value, UUID):
            values.append(value.hex)
        elif isinstance(value, int):
            values.append(value)
        else:
            raise TypeError(f"Unsupported history parameter: {name}")

    async with driver.execute(str(compiled), values) as cursor:
        while rows := await cursor.fetchmany(batch_size):
            yield cast(list[HistoryRow], rows)


async def stream_reduce_history(
    stmt: HistoryQuery,
    body: HistoryRequest,
    session: AsyncSession,
    *,
    batch_size: int = 32_768,
) -> dict[SeriesId, ReducedSeries]:
    from board.db.reducer import Reducer

    if body.resolution == "raw":
        raise ValueError("Expected a reduction method")

    reducer = Reducer(
        body.start_step,
        body.end_step,
        body.width,
        body.resolution,
    )

    async with aclosing(history_chunks(session, stmt, batch_size)) as chunks:
        async for chunk in chunks:
            # One mutable reducer: enforce order, propagate failures and bound pending work.
            await asyncio.to_thread(reducer.feed_chunk, chunk)
    return await asyncio.to_thread(reducer.finish)


def history_query(run_id: UUID, body: HistoryRequest, snapshot: int) -> HistoryQuery:
    """Project scalar columns in reducer order. The caller applies the raw limit."""
    owned_series = select(MetricSeries.id).where(
        MetricSeries.run_id == run_id,
        MetricSeries.id.in_(body.series_ids),
    )

    return (
        select(
            MetricFloat.series_id,
            MetricFloat.step,
            MetricFloat.id,
            MetricFloat.value,
            MetricFloat.nonfinite,
        )
        .where(
            MetricFloat.series_id.in_(owned_series),
            MetricFloat.step.between(body.start_step, body.end_step),
            MetricFloat.id <= snapshot,
        )
        .order_by(MetricFloat.series_id, MetricFloat.step, MetricFloat.id)
    )


async def read_history(
    session: AsyncSession, run_id: UUID, body: HistoryRequest
) -> RunHistory | ReducedHistory | None:
    snapshot = await resolve_history_snapshot(session, run_id, body)
    if snapshot is None:
        return None
    if snapshot > MAX_SAFE:
        raise UnsafeChartInteger

    stmt = history_query(run_id, body, snapshot)
    if body.resolution != "raw":
        reduced_series = await stream_reduce_history(stmt, body, session)

        return ReducedHistory(
            run_id=run_id,
            snapshot_id=snapshot,
            start_step=body.start_step,
            end_step=body.end_step,
            bucket_width=body.width,
            resolution=body.resolution,
            series=[
                reduced_series[key]
                if key in reduced_series
                else ReducedSeries(
                    series_id=key,
                    steps=array("d"),
                    values=array("d"),
                    ids=[],
                    break_before=[],
                    anomalies=[],
                )
                for key in body.series_ids
            ],
        )

    rows = (await session.execute(stmt.limit(MAX_POINTS + 1))).all()
    if len(rows) > MAX_POINTS:
        raise WindowTooLarge

    columns = {
        key: SeriesColumns(series_id=key, steps=[], ids=[], values=[], nonfinite=[])
        for key in body.series_ids
    }
    for key, step, point_id, value, kind in rows:
        column = columns[key]
        column.steps.append(step)
        column.ids.append(point_id)
        column.values.append(value)
        column.nonfinite.append(kind)

    return RunHistory(
        run_id=run_id, snapshot_id=snapshot, series=list(columns.values())
    )

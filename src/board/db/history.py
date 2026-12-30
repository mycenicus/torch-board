from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from board.api.history import (
    MAX_POINTS,
    MAX_SAFE,
    HistoryRequest,
    RunHistory,
    SeriesColumns,
)
from board.db.catalog import series_tail_id
from board.db.models import MetricFloat, MetricSeries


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


async def read_history(
    session: AsyncSession, run_id: UUID, body: HistoryRequest
) -> RunHistory | None:
    snapshot = await resolve_history_snapshot(session, run_id, body)
    if snapshot is None:
        return None
    if snapshot > MAX_SAFE:
        raise UnsafeChartInteger

    owned_series = select(MetricSeries.id).where(
        MetricSeries.run_id == run_id,
        MetricSeries.id.in_(body.series_ids),
    )
    stmt = (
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
        .limit(MAX_POINTS + 1)
    )
    rows = (await session.execute(stmt)).all()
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

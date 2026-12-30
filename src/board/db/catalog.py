from typing import Any
from uuid import UUID

from sqlalchemy import ScalarSelect, Table, case, func, select, tuple_
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from board.api.schemas import MetricFloatResponse, MetricSeriesSummary, RunSeriesCatalog
from board.db.models import MetricCatalog, MetricFloat, MetricSeries, Run


class CatalogBatch:
    def __init__(self) -> None:
        self.entries: dict[int, dict[str, Any]] = {}

    def add(self, series_id: int, point: MetricFloatResponse) -> None:
        entry = self.entries.setdefault(
            series_id,
            {
                "series_id": series_id,
                "point_count": 0,
                "nonfinite_count": 0,
                "first_step": point.step,
                "latest_step": -1,
                "latest_id": 0,
            },
        )
        entry["point_count"] += 1
        entry["nonfinite_count"] += int(point.nonfinite != 0)
        entry["first_step"] = min(entry["first_step"], point.step)

        if (point.step, point.id) > (entry["latest_step"], entry["latest_id"]):
            entry.update(
                latest_id=point.id,
                latest_step=point.step,
                latest_value=point.value,
                latest_nonfinite=point.nonfinite,
            )

    async def flush(self, session: AsyncSession, table: Table) -> None:
        if not self.entries:
            return

        stmt = sqlite_insert(table)
        excluded = stmt.excluded
        current = table.c
        wins = tuple_(excluded.latest_step, excluded.latest_id) > tuple_(
            current.latest_step, current.latest_id
        )
        updates: dict[str, Any] = {
            "point_count": current.point_count + excluded.point_count,
            "nonfinite_count": current.nonfinite_count + excluded.nonfinite_count,
            "first_step": func.min(current.first_step, excluded.first_step),
        }
        for field in (
            "latest_id",
            "latest_step",
            "latest_value",
            "latest_nonfinite",
        ):
            updates[field] = case((wins, excluded[field]), else_=current[field])

        await session.execute(
            stmt.on_conflict_do_update(
                index_elements=[current.series_id],
                set_=updates,
            ),
            list(self.entries.values()),
        )


def series_tail_id() -> ScalarSelect[int]:
    return (
        select(MetricFloat.id)
        .where(MetricFloat.series_id == MetricSeries.id)
        .order_by(MetricFloat.id.desc())
        .limit(1)
        .correlate(MetricSeries)
        .scalar_subquery()
    )


async def read_run_catalog(
    session: AsyncSession, run_id: UUID
) -> RunSeriesCatalog | None:

    statement = (
        select(
            Run.id,
            MetricSeries.id,
            MetricSeries.name,
            MetricCatalog,
            series_tail_id().label("tail_id"),
        )
        .select_from(Run)
        .outerjoin(MetricSeries, MetricSeries.run_id == Run.id)
        .outerjoin(MetricCatalog, MetricCatalog.series_id == MetricSeries.id)
        .where(Run.id == run_id)
        .order_by(MetricSeries.name, MetricSeries.id)
    )

    rows = (await session.execute(statement)).all()
    if not rows:
        return None

    summaries: list[MetricSeriesSummary] = []
    snapshot_id = 0

    for _, series_id, name, catalog, tail_id in rows:
        if series_id is None:
            # LEFT JOIN produced NULL because Run is empty
            continue

        if catalog is None or tail_id is None:
            raise RuntimeError(
                f"Incomplete catalog for run {run_id}, series {series_id}"
            )

        snapshot_id = max(snapshot_id, tail_id)
        summaries.append(
            MetricSeriesSummary(
                series_id=series_id,
                name=name,
                point_count=catalog.point_count,
                nonfinite_count=catalog.nonfinite_count,
                first_step=catalog.first_step,
                latest_id=catalog.latest_id,
                latest_step=catalog.latest_step,
                latest_value=catalog.latest_value,
                latest_nonfinite=catalog.latest_nonfinite,
            )
        )

    return RunSeriesCatalog(run_id=run_id, snapshot_id=snapshot_id, series=summaries)

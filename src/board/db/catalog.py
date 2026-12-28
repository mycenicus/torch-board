from typing import Any

from sqlalchemy import Table, case, func, tuple_
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from board.api.schemas import MetricFloatResponse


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

"""Min/max and M4 reducers for ordered metric history from SQLAlchemy."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from itertools import groupby
from typing import Any, Literal, cast

from sqlalchemy import Select, case, func, literal, null, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session
from sqlalchemy.sql.selectable import CTE

Point = tuple[int, int, float | None, int]
FinitePoint = tuple[int, int, float, int]
Row = tuple[str | int, int, int, float | None, int]
Annotation = tuple[str | int, int, int, int, int, int]
Reduction = tuple[list[Row], list[Annotation]]
Method = Literal["minmax", "m4"]


def bucket_width(start: int, end: int, target: int, method: Method) -> int:
    points_per_bucket = 4 if method == "m4" else 2
    if target < points_per_bucket or end < start:
        raise ValueError("Invalid point budget or step interval")
    bucket_count = target // points_per_bucket
    return max(1, (end - start + bucket_count) // bucket_count)


class Aggregation:
    @staticmethod
    def _projected(points: Iterable[Point]) -> Iterator[Point]:
        last = None
        for point in points:
            if last is not None and last[0] != point[0]:
                yield last
            last = point
        if last is not None:
            yield last

    def python_minmax_m4(
        self, rows: Iterable[Row], start: int, width: int, method: Method
    ) -> Reduction:
        """Reference reducer for rows ordered by series, step, observation ID."""
        selected: list[Row] = []
        anomalies: list[Annotation] = []
        for series, series_rows in groupby(rows, key=lambda row: row[0]):
            points = self._projected(
                (step, observation_id, value, kind)
                for _, step, observation_id, value, kind in series_rows
            )
            for bucket, observations_iter in groupby(
                points, key=lambda point: (point[0] - start) // width
            ):
                observations = list(observations_iter)
                finite = cast(
                    list[FinitePoint],
                    [point for point in observations if point[3] == 0],
                )
                if finite:
                    low = min(finite, key=lambda point: (point[2], point[0], point[1]))
                    high = min(
                        finite, key=lambda point: (-point[2], point[0], point[1])
                    )
                    picks = {low, high}
                    if method == "m4":
                        picks.update((finite[0], finite[-1]))
                    selected.extend((series, *point) for point in sorted(picks))
                for kind in (1, 2, 3):
                    marked = [point[0] for point in observations if point[3] == kind]
                    if marked:
                        anomalies.append(
                            (
                                series,
                                bucket,
                                kind,
                                len(marked),
                                min(marked),
                                max(marked),
                            )
                        )
        return sorted(selected), sorted(anomalies)

    async def reduce_python(
        self,
        session: AsyncSession,
        statement: Select[*tuple[Any, ...]],
        start: int,
        width: int,
        method: Method,
    ) -> Reduction:
        # The SQLAlchemy async bridge lets the ordered cursor stream batches
        # while the synchronous reducer consumes one series/bucket at a time.
        def consume(sync_session: Session) -> Reduction:
            with sync_session.execute(
                statement.execution_options(yield_per=2048)
            ) as result:
                return self.python_minmax_m4(
                    (cast(Row, tuple(row)) for row in result), start, width, method
                )

        return await session.run_sync(consume)

    @staticmethod
    def _buckets(statement: Select[*tuple[Any, ...]], start: int, width: int) -> CTE:
        raw = statement.order_by(None).cte("raw")
        # SQLite bare columns with exactly one MAX come from the max-ID row.
        # Observation IDs are unique, making highest-ID-per-step deterministic.
        latest = (
            select(
                raw.c.series,
                raw.c.step,
                func.max(raw.c.id).label("id"),
                raw.c.value,
                raw.c.nonfinite,
            )
            .group_by(raw.c.series, raw.c.step)
            .cte("latest")
        )
        # Use integer division (SQLite's / operator), not SQLAlchemy true division.
        bucket = (latest.c.step - start).self_group().op("/")(width).label("bucket")
        return (
            select(latest, bucket)
            .cte("buckets")
            .prefix_with("MATERIALIZED", dialect="sqlite")
        )

    @staticmethod
    def _annotations(buckets: CTE) -> Select[*tuple[Any, ...]]:
        return (
            select(
                literal(1),
                buckets.c.series,
                buckets.c.bucket,
                buckets.c.nonfinite,
                func.count(),
                func.min(buckets.c.step),
                func.max(buckets.c.step),
            )
            .where(buckets.c.nonfinite != 0)
            .group_by(buckets.c.series, buckets.c.bucket, buckets.c.nonfinite)
        )

    async def reduce_sql_minmax_m4(
        self,
        session: AsyncSession,
        statement: Select[*tuple[Any, ...]],
        start: int,
        width: int,
        method: Method,
    ) -> Reduction:
        buckets = self._buckets(statement, start, width)
        c = buckets.c
        partition = (c.series, c.bucket)
        ranks = [
            func.row_number()
            .over(partition_by=partition, order_by=(c.value, c.step, c.id))
            .label("lo"),
            func.row_number()
            .over(partition_by=partition, order_by=(c.value.desc(), c.step, c.id))
            .label("hi"),
        ]
        if method == "m4":
            ranks.extend(
                (
                    func.row_number()
                    .over(partition_by=partition, order_by=(c.step, c.id))
                    .label("first"),
                    func.row_number()
                    .over(partition_by=partition, order_by=(c.step.desc(), c.id.desc()))
                    .label("last"),
                )
            )
        ranked = select(buckets, *ranks).where(c.nonfinite == 0).cte("ranked")
        r = ranked.c
        matches = [r.lo == 1, r.hi == 1]
        if method == "m4":
            matches.extend((r.first == 1, r.last == 1))
        finite = select(
            literal(0), r.series, r.step, r.id, r.value, r.nonfinite, null()
        ).where(or_(*matches))
        return self._split_reduction(
            await session.execute(finite.union_all(self._annotations(buckets)))
        )

    async def reduce_sql_grouped(
        self,
        session: AsyncSession,
        statement: Select[*tuple[Any, ...]],
        start: int,
        width: int,
        method: Method,
    ) -> Reduction:
        buckets = self._buckets(statement, start, width)
        c = buckets.c
        stats = (
            select(
                c.series,
                c.bucket,
                func.min(c.step).label("first_step"),
                func.max(c.step).label("last_step"),
                func.min(c.value).label("low"),
                func.max(c.value).label("high"),
            )
            .where(c.nonfinite == 0)
            .group_by(c.series, c.bucket)
            .cte("stats")
        )
        s = stats.c
        picks = (
            select(
                s.series,
                s.bucket,
                s.first_step,
                s.last_step,
                func.min(case((c.value == s.low, c.step))).label("low_step"),
                func.min(case((c.value == s.high, c.step))).label("high_step"),
            )
            .select_from(stats)
            .join(buckets, (c.series == s.series) & (c.bucket == s.bucket))
            .where(c.nonfinite == 0)
            .group_by(s.series, s.bucket, s.first_step, s.last_step)
            .cte("picks")
        )
        p = picks.c
        matches = [c.step.in_((p.low_step, p.high_step))]
        if method == "m4":
            matches.append(c.step.in_((p.first_step, p.last_step)))
        finite = (
            select(literal(0), c.series, c.step, c.id, c.value, c.nonfinite, null())
            .select_from(picks)
            .join(buckets, (c.series == p.series) & (c.bucket == p.bucket))
            .where(c.nonfinite == 0, or_(*matches))
        )
        return self._split_reduction(
            await session.execute(finite.union_all(self._annotations(buckets)))
        )

    @staticmethod
    def _split_reduction(result: Iterable[Any]) -> Reduction:
        finite: list[Row] = []
        annotations: list[Annotation] = []
        for is_annotation, series, a, b, c, d, e in result:
            if is_annotation:
                annotations.append((series, int(a), int(b), int(c), int(d), int(e)))
            else:
                finite.append((series, int(a), int(b), c, int(d)))
        return sorted(finite), sorted(annotations)

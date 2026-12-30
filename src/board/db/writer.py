import math
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from itertools import batched
from typing import TypedDict, cast
from uuid import UUID

from sqlalchemy import Table, insert, select, tuple_
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from board.api.schemas import MetricFloatResponse, RunMetricsRequest
from board.db.cache import SeriesIdCache, SeriesKey
from board.db.catalog import CatalogBatch
from board.db.database import sqlite_limits
from board.db.idempotency import (
    TelemetryReceipt,
    TelemetryReceiptOutcome,
    claim_receipts,
)
from board.db.models import (
    NONFINITE_NAN,
    NONFINITE_NEG_INF,
    NONFINITE_NONE,
    NONFINITE_POS_INF,
    MetricCatalog,
    MetricFloat,
    MetricSeries,
    Run,
)
from board.telemetry.schemas import MetricBatch

METRICS = cast(Table, MetricFloat.__table__)
SERIES = cast(Table, MetricSeries.__table__)
CATALOG = cast(Table, MetricCatalog.__table__)
RUNS = cast(Table, Run.__table__)


class MetricRow(TypedDict):
    run_id: UUID
    name: str
    value: float | None
    nonfinite: int
    step: int
    recorded_at: datetime


class MetricFloatDict(TypedDict):
    series_id: int
    step: int
    value: float | None
    nonfinite: int
    recorded_at: datetime


MetricRowWriter = Callable[
    [AsyncSession, list[MetricRow]], Awaitable[list[MetricFloatResponse]]
]


@dataclass(frozen=True, slots=True)
class MetricWrite:
    receipt: TelemetryReceipt
    payload: MetricBatch | RunMetricsRequest
    recorded_at: datetime


def encode_metric_value(value: float) -> tuple[float | None, int]:
    if math.isfinite(value):
        return value, NONFINITE_NONE
    if math.isnan(value):
        return None, NONFINITE_NAN
    if value > 0:
        return None, NONFINITE_POS_INF
    return None, NONFINITE_NEG_INF


async def resolve_series(
    session: AsyncSession, rows: list[MetricRow], *, cache: SeriesIdCache | None = None
) -> dict[SeriesKey, int]:
    # Called inside a transaction. Function never commits, if transaction fails
    # this also should fail
    keys = {(row["run_id"], row["name"]) for row in rows}
    result: dict[SeriesKey, int] = {}

    if cache is not None:
        for key in keys:
            series_id = cache.get(key)
            if series_id is not None:
                result[key] = series_id
        if len(result) == len(keys):
            return result

    limits = await sqlite_limits(session)
    for chunk in batched(sorted(keys - result.keys()), limits.calc_chunk_size(2)):
        lookup = select(SERIES.c.run_id, SERIES.c.name, SERIES.c.id).where(
            tuple_(SERIES.c.run_id, SERIES.c.name).in_(chunk)
        )
        for row in await session.execute(lookup):
            result[row.run_id, row.name] = row.id

        missing = [key for key in chunk if key not in result]
        if not missing:
            continue

        await session.execute(
            sqlite_insert(SERIES).on_conflict_do_nothing(
                index_elements=[SERIES.c.run_id, SERIES.c.name]
            ),
            [{"run_id": run_id, "name": name} for run_id, name in missing],
        )

        for row in await session.execute(lookup):
            result[row.run_id, row.name] = row.id

    if len(result) != len(keys):
        raise RuntimeError("Unable to resolve every metric series")

    return result


async def insert_metric_rows(
    session: AsyncSession,
    rows: list[MetricRow],
    *,
    series_ids: dict[SeriesKey, int] | None = None,
) -> list[MetricFloatResponse]:
    # Called inside a transaction. Function never commits, if transaction fails
    # this also should fail
    if not rows:
        return []

    if series_ids is None:
        series_ids = await resolve_series(session, rows)
    identities = {series_id: key for key, series_id in series_ids.items()}
    points: list[MetricFloatDict] = []

    for row in rows:
        key = (row["run_id"], row["name"])
        points.append(
            {
                "series_id": series_ids[key],
                "step": row["step"],
                "value": row["value"],
                "nonfinite": row["nonfinite"],
                "recorded_at": row["recorded_at"],
            }
        )

    result = await session.execute(insert(METRICS).returning(*METRICS.c), points)

    summaries = CatalogBatch()
    records: list[MetricFloatResponse] = []
    for point in result.mappings():
        series_id = point["series_id"]
        run_id, name = identities[series_id]
        record = MetricFloatResponse.model_validate(
            {
                "id": point["id"],
                "run_id": run_id,
                "name": name,
                "step": point["step"],
                "value": point["value"],
                "nonfinite": point["nonfinite"],
                "recorded_at": point["recorded_at"],
            }
        )
        summaries.add(series_id, record)
        records.append(record)

    await summaries.flush(session, CATALOG)
    return records


async def persist_metrics(
    session_factory: async_sessionmaker[AsyncSession],
    batches: Sequence[MetricWrite],
    *,
    insert_rows: MetricRowWriter | None = None,
    series_cache: SeriesIdCache | None = None,
) -> tuple[list[TelemetryReceiptOutcome], list[MetricFloatResponse]]:
    """
    Insert validated sample batches in one transaction and return committed rows.
    Batches are persisted only if they weren't committed before (idempotency),
    by checking it's idempotency receipt.

    The observation writer must use the supplied session without committing,
    and return the inserted records. This keeps receipts and observations
    atomic even when an alternative storage implementation is injected.
    """
    resolved: dict[SeriesKey, int] = {}
    async with session_factory.begin() as session:
        outcomes = await claim_receipts(
            session, [batch.receipt for batch in batches], require_open_run=True
        )

        rows: list[MetricRow] = []

        for batch, outcome in zip(batches, outcomes, strict=True):
            if outcome != "committed":
                continue

            for sample in batch.payload.metrics:
                value, nonfinite = encode_metric_value(sample.value)
                rows.append(
                    {
                        "run_id": batch.receipt.run_id,
                        "name": sample.name,
                        "value": value,
                        "nonfinite": nonfinite,
                        "step": batch.payload.step,
                        "recorded_at": batch.recorded_at,
                    }
                )

        records: list[MetricFloatResponse] = []

        if rows:
            if insert_rows is not None:
                records = await insert_rows(session, rows)
            else:
                resolved = await resolve_series(session, rows, cache=series_cache)
                records = await insert_metric_rows(session, rows, series_ids=resolved)

    # Leaving begin() successfully includes the commit, which can itself fail.
    if series_cache is not None:
        series_cache.remember_committed(resolved)

    records.sort(key=lambda record: record.id)
    return outcomes, records

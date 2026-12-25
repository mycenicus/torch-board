import math
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import cast

from sqlalchemy import Table, insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from board.api.schemas import MetricFloatResponse, RunMetricsRequest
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
    MetricFloat,
    Run,
)
from board.telemetry.schemas import MetricBatch

METRICS = cast(Table, MetricFloat.__table__)
RUNS = cast(Table, Run.__table__)

MetricRowWriter = Callable[
    [AsyncSession, list[dict[str, object]]], Awaitable[list[MetricFloatResponse]]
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


async def insert_metric_rows(
    session: AsyncSession, rows: list[dict[str, object]]
) -> list[MetricFloatResponse]:
    result = await session.execute(insert(METRICS).returning(*METRICS.c), rows)
    return [MetricFloatResponse.model_validate(row) for row in result.mappings()]


async def persist_metrics(
    session_factory: async_sessionmaker[AsyncSession],
    batches: Sequence[MetricWrite],
    *,
    insert_rows: MetricRowWriter = insert_metric_rows,
) -> tuple[list[TelemetryReceiptOutcome], list[MetricFloatResponse]]:
    """
    Insert validated sample batches in one transaction and return committed rows.
    Batches are persisted only if they weren't committed before (idempotency),
    by checking it's idempotency receipt.

    The observation writer must use the supplied session without committing,
    and return the inserted records. This keeps receipts and observations
    atomic even when an alternative storage implementation is injected.
    """
    async with session_factory.begin() as session:
        outcomes = await claim_receipts(
            session, [batch.receipt for batch in batches], require_open_run=True
        )

        rows: list[dict[str, object]] = []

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
            records = await insert_rows(session, rows)

    records.sort(key=lambda record: record.id)
    return outcomes, records

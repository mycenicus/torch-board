"""
Processor for POST requests, defines a function passed to a bounded queue async
as a handler for requests and it's surrounding logic.
Serves both POST /api/v1/telemetry and POST /api/v1/runs/{run_id}/metrics.
This is done so because SQLite supports only one writer a time, so it doesn't
make sense to write another worker. We let a single worker handle both endpoints.
Messages can have different meaning based on event_type, complicating a logic.
The flow upon receiving a message is following:

1. Validate it. Parse it's event_type (change of run status or simply metrics)
2. Create an idempotency receipt, based on event type
3. 1. If it's a metric, add it to pending (batch writer writes only after 10ms timeout)
   2. If it's a run status, flush immediately
4. After both flushes, return transaction's status (for both receipt and payload)
5. Publish to websockets after the acknowledgement
"""

import logging
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from itertools import batched
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from board.api.schemas import MetricFloatResponse, RunResponse
from board.db.cache import SeriesIdCache
from board.db.database import AsyncSessionLocal
from board.db.idempotency import (
    TelemetryReceipt,
    TelemetryReceiptOutcome,
    claim_receipts,
    make_receipt,
)
from board.db.models import IngestionReceipt, Run
from board.db.writer import MetricWrite, persist_metrics
from board.telemetry.connections import MAX_POINTS_PER_MESSAGE, WebSocketsManager
from board.telemetry.protocol import TelemetryMessage
from board.telemetry.schemas import (
    MetricBatch,
    RunStatus,
    parse_event_payload,
)
from board.telemetry.worker import (
    PendingMetrics,
    PendingTelemetry,
    TelemetryItem,
    WriteResult,
)

logger = logging.getLogger(__name__)

MAX_METRICS_PER_FLUSH = 10_000


class UnknownRunError(Exception):
    """Raised when Run is not found in DB."""


class RunStatusConflictError(Exception):
    """The requested transition cannot be confirmed."""


def finish(item: TelemetryItem, outcome: WriteResult) -> None:
    match item:
        case PendingMetrics():
            item.finish(outcome)
        case PendingTelemetry():
            item.finish(outcome)
        case TelemetryMessage() if outcome not in {"committed", "duplicate"}:
            logger.warning("Telemetry message %s: %s", item.message_id, outcome)


def envelope_receipt(
    message: TelemetryMessage, payload: MetricBatch | RunStatus
) -> TelemetryReceipt:
    return make_receipt(
        message.run_id,
        "telemetry",
        message.message_id,
        {
            "protocol_version": message.protocol_version,
            "event_type": message.event_type,
            "source": message.source.model_dump(),
            "sequence": message.sequence,
            "timestamp": (
                message.timestamp.astimezone(UTC).isoformat()
                if "timestamp" in message.model_fields_set
                else None
            ),
            "payload": payload.model_dump(),
            "extensions": message.extensions,
        },
    )


@dataclass(frozen=True, slots=True)
class StatusWrite:
    message: TelemetryMessage
    payload: RunStatus


def _prepare_envelope(
    message: TelemetryMessage, payload: MetricBatch | RunStatus | None = None
) -> MetricWrite | StatusWrite | None:
    parsed = (
        parse_event_payload(message.event_type, message.payload)
        if payload is None
        else payload
    )

    match parsed:
        case MetricBatch() as metrics if message.event_type == "metrics.batch":
            return MetricWrite(
                envelope_receipt(message, metrics), metrics, message.timestamp
            )
        case RunStatus() as run_status if message.event_type == "run.status":
            return StatusWrite(message, run_status)
        case _:
            return None


def _prepare_item(item: TelemetryItem) -> MetricWrite | StatusWrite | None:
    match item:
        case PendingMetrics():
            receipt = make_receipt(
                item.run_id, "metrics", item.request_id, item.payload.model_dump()
            )
            return MetricWrite(receipt, item.payload, item.received_at)
        case PendingTelemetry():
            return _prepare_envelope(item.message, item.payload)
        case TelemetryMessage():
            return _prepare_envelope(item)


async def process_telemetry_message(
    message: TelemetryMessage,
    session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    ws_connection_manager: WebSocketsManager | None = None,
) -> None:
    """Persist a standalone envelope, propagating its errors to the caller."""
    match _prepare_envelope(message):
        case MetricWrite() as write:
            (outcome,), records = await persist_metrics(session_factory, [write])
            await _publish_metrics(ws_connection_manager, records)
        case StatusWrite() as write:
            outcome, record = await persist_status(
                session_factory, write.message, write.payload
            )
            await _publish_status(ws_connection_manager, record)
        case None:
            return

    if outcome == "missing_run":
        raise UnknownRunError(f"Run {message.run_id} does not exist")
    if outcome == "conflict":
        raise ValueError("Message ID reused with a different payload")
    if outcome == "run_closed":
        raise RunStatusConflictError("Run is closed to new metrics")


async def process_telemetry_messages(
    messages: Sequence[TelemetryItem],
    session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    ws_connection_manager: WebSocketsManager | None = None,
    *,
    series_cache: SeriesIdCache | None = None,
) -> None:
    """Commit adjacent metric requests together around lifecycle events."""
    pending: list[tuple[TelemetryItem, MetricWrite]] = []
    row_count = 0

    async def flush() -> None:
        nonlocal row_count
        if pending:
            await _flush_and_publish(
                session_factory, ws_connection_manager, pending, series_cache
            )
            pending.clear()
            row_count = 0

    for item in messages:
        try:
            write = _prepare_item(item)
        except ValidationError:
            finish(item, "validation_error")
            continue
        except Exception:
            logger.exception("Could not prepare telemetry for persistence")
            finish(item, "internal_error")
            continue

        match write:
            case MetricWrite():
                if row_count + len(write.payload.metrics) > MAX_METRICS_PER_FLUSH:
                    await flush()
                pending.append((item, write))
                row_count += len(write.payload.metrics)
            case StatusWrite():
                await flush()
                await _process_status(
                    item, write, session_factory, ws_connection_manager
                )
            case None:
                await flush()
                finish(item, "validation_error")

    await flush()


async def _process_status(
    item: TelemetryItem,
    write: StatusWrite,
    session_factory: async_sessionmaker[AsyncSession],
    sockets: WebSocketsManager | None,
) -> None:
    try:
        outcome, record = await persist_status(
            session_factory, write.message, write.payload
        )
    except RunStatusConflictError:
        finish(item, "status_conflict")
        return
    except Exception as exc:
        logger.exception("Failed to persist run status")
        finish(item, persistence_error(exc))
        return

    finish(item, outcome)
    await _publish_status(sockets, record)


def persistence_error(exc: Exception) -> WriteResult:
    if isinstance(exc, UnknownRunError):
        return "missing_run"
    if isinstance(exc, PoolTimeout):
        return "unavailable"
    if isinstance(exc, DBAPIError):
        code = getattr(exc.orig, "sqlite_errorcode", None)
        if exc.connection_invalidated or (
            isinstance(code, int)
            and code & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
        ):
            return "unavailable"
    return "internal_error"


async def _flush_and_publish(
    session_factory: async_sessionmaker[AsyncSession],
    sockets: WebSocketsManager | None,
    pending: list[tuple[TelemetryItem, MetricWrite]],
    series_cache: SeriesIdCache | None = None,
) -> None:
    try:
        outcomes, records = await persist_metrics(
            session_factory, [write for _, write in pending], series_cache=series_cache
        )
    except Exception as exc:
        logger.exception("Failed metric flush containing %d requests", len(pending))
        for item, _ in pending:
            finish(item, persistence_error(exc))
        return

    # persist_metrics returns only after the transaction commits.
    for (item, _), outcome in zip(pending, outcomes, strict=True):
        finish(item, outcome)

    await _publish_metrics(sockets, records)


async def _publish_metrics(
    sockets: WebSocketsManager | None,
    records: list[MetricFloatResponse],
) -> None:
    if sockets is None or not records:
        return

    by_run: dict[UUID, list[MetricFloatResponse]] = {}
    for record in records:
        by_run.setdefault(record.run_id, []).append(record)

    for run_id, points in by_run.items():
        try:
            for chunk in batched(points, MAX_POINTS_PER_MESSAGE):
                await sockets.publish_metric_batch(
                    run_id,
                    chunk,
                    last=chunk[-1].id == points[-1].id,
                )
        except Exception:
            logger.exception(
                "Metric publication failed for run %s, IDs %d through %d",
                run_id,
                points[0].id,
                points[-1].id,
            )
            sockets.require_metric_recovery(run_id)


async def _publish_status(
    sockets: WebSocketsManager | None, record: RunResponse | None
) -> None:
    if sockets is not None and record is not None:
        try:
            await sockets.publish_run_status(record.id, record)
        except Exception:
            logger.exception("Could not publish committed status for %s", record.id)


async def persist_status(
    session_factory: async_sessionmaker[AsyncSession],
    message: TelemetryMessage,
    payload: RunStatus,
) -> tuple[TelemetryReceiptOutcome, RunResponse | None]:
    async with session_factory.begin() as session:
        receipt = envelope_receipt(message, payload)
        (outcome,) = await claim_receipts(session, [receipt])
        if outcome not in {"committed", "duplicate"}:
            return outcome, None

        stored_receipt = await session.get(
            IngestionReceipt, (receipt.request_id, receipt.run_id, receipt.scope)
        )
        if stored_receipt is None:
            raise RuntimeError("Claimed status receipt is missing")

        if outcome == "duplicate":
            if stored_receipt.confirmed_status == payload.status:
                return "duplicate", None
            raise RunStatusConflictError(
                f"Receipt {receipt.request_id} cannot confirm {payload.status}"
            )

        run = await session.get(Run, message.run_id)
        if run is None:
            raise UnknownRunError(f"Run {message.run_id} does not exist")

        changed = run.status != payload.status
        if changed:
            if run.status in ("completed", "failed"):
                # Raising inside the transaction also rolls back the receipt claim.
                raise RunStatusConflictError(
                    f"Run {run.id} is {run.status}; cannot confirm {payload.status}"
                )
            _apply_status(run, message, payload)

        # Confirm the applied or already-matching status in the same transaction.
        stored_receipt.confirmed_status = payload.status
        await session.flush()
        record = RunResponse.model_validate(run) if changed else None

    return "committed", record


def _apply_status(run: Run, message: TelemetryMessage, payload: RunStatus) -> None:
    """Apply a lifecycle transition that has already been checked."""
    run.status = payload.status
    timestamp = message.timestamp.astimezone(UTC)
    if payload.status == "running":
        run.started_at = timestamp
    else:
        run.finished_at = timestamp

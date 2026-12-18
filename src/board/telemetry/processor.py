import logging
from collections.abc import Sequence

from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from board.api.schemas import MetricFloatResponse
from board.db.database import AsyncSessionLocal
from board.db.models import Run
from board.db.writer import MetricWrite, persist_metrics
from board.telemetry.connections import WebSocketsManager
from board.telemetry.protocol import TelemetryMessage
from board.telemetry.schemas import (
    MAX_METRICS_PER_BATCH,
    MetricBatch,
    RunStatus,
    parse_event_payload,
)
from board.telemetry.worker import PendingMetrics, TelemetryItem, WriteResult

logger = logging.getLogger(__name__)


class UnknownRunError(Exception):
    """Raised when something is not found in DB."""


async def process_telemetry_message(
    message: TelemetryMessage,
    session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    ws_connection_manager: WebSocketsManager | None = None,
) -> None:
    """Validate and persist one telemetry envelope."""
    payload = parse_event_payload(message.event_type, message.payload)

    match message.event_type:
        case "metrics.batch":
            if not isinstance(payload, MetricBatch):
                raise TypeError("Unexpected payload type for metrics.batch")
            existing, records = await persist_metrics(
                session_factory,
                [MetricWrite(message.run_id, payload, message.timestamp)],
            )
            if message.run_id not in existing:
                raise UnknownRunError(f"Run {message.run_id} does not exist")
            await _publish_metrics(ws_connection_manager, records)

        case "run.status":
            if not isinstance(payload, RunStatus):
                raise TypeError("Unexpected payload type for run.status")
            await handle_run_status(session_factory, message, payload)

        case _:
            logger.info("Ignoring unsupported event: %s", message.event_type)


async def process_telemetry_messages(
    messages: Sequence[TelemetryItem],
    session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
    ws_connection_manager: WebSocketsManager | None = None,
) -> None:
    """Commit adjacent metric requests together around lifecycle events."""
    pending: list[tuple[TelemetryItem, MetricWrite]] = []
    row_count = 0

    for item in messages:
        if isinstance(item, PendingMetrics):
            # The run-scoped endpoint already validated this schema.
            write = MetricWrite(item.run_id, item.payload, item.received_at)
        elif item.event_type == "metrics.batch":
            try:
                payload = MetricBatch.model_validate(item.payload)
            except ValidationError:
                logger.exception("Invalid metric batch %s", item.message_id)
                continue
            write = MetricWrite(item.run_id, payload, item.timestamp)
        else:
            if pending:
                await _flush_and_publish(
                    session_factory, ws_connection_manager, pending
                )
                pending.clear()
                row_count = 0

            try:
                await process_telemetry_message(
                    item, session_factory, ws_connection_manager
                )
            except Exception:
                logger.exception(
                    "Failed to process telemetry message %s", item.message_id
                )
            continue

        if row_count + len(write.payload.metrics) > MAX_METRICS_PER_BATCH:
            await _flush_and_publish(session_factory, ws_connection_manager, pending)
            pending.clear()
            row_count = 0

        pending.append((item, write))
        row_count += len(write.payload.metrics)

    if pending:
        await _flush_and_publish(session_factory, ws_connection_manager, pending)


async def _flush_and_publish(
    session_factory: async_sessionmaker[AsyncSession],
    ws_connection_manager: WebSocketsManager | None,
    pending: list[tuple[TelemetryItem, MetricWrite]],
) -> None:
    try:
        existing, records = await persist_metrics(
            session_factory, [write for _, write in pending]
        )
    except Exception as exc:
        logger.exception("Failed metric flush containing %d requests", len(pending))
        outcome: WriteResult = (
            "unavailable" if isinstance(exc, SQLAlchemyError) else "internal_error"
        )
        for item, _ in pending:
            if isinstance(item, PendingMetrics):
                item.finish(outcome)
        return

    # persist_metrics returns only after the transaction commits.
    for item, write in pending:
        if isinstance(item, PendingMetrics):
            item.finish("committed" if write.run_id in existing else "missing_run")
        elif write.run_id not in existing:
            logger.warning(
                "Run %s does not exist; dropped metric message %s",
                write.run_id,
                item.message_id,
            )

    await _publish_metrics(ws_connection_manager, records)


async def _publish_metrics(
    ws_connection_manager: WebSocketsManager | None,
    records: list[MetricFloatResponse],
) -> None:
    if ws_connection_manager is None:
        return

    for record in records:
        try:
            await ws_connection_manager.publish_metric(
                record.run_id, record.model_dump(mode="json")
            )
        except Exception:
            logger.exception("Could not publish committed metric %s", record.id)


async def handle_run_status(
    session_factory: async_sessionmaker[AsyncSession],
    message: TelemetryMessage,
    payload: RunStatus,
) -> None:
    async with session_factory.begin() as session:
        run = await session.get(Run, message.run_id)

        if run is None:
            raise UnknownRunError(f"Run {message.run_id} does not exist")

        old_status = run.status

        if old_status in ("completed", "failed"):
            logger.debug(
                "Ignoring change of status for %s: status=%s",
                message.run_id,
                old_status,
            )
            return

        if payload.status == "running":
            if old_status == "pending":
                run.status = payload.status
                run.started_at = message.timestamp
        elif payload.status in ("completed", "failed"):
            run.status = payload.status
            run.finished_at = message.timestamp

    logger.debug(
        'Changed run status for %s: from "%s" to "%s"',
        message.run_id,
        old_status,
        payload.status,
    )

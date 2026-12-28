"""
Async worker with a bounded queue that receives and handles messages.
Message handler is defined in processor.py.
Defines a base async worker, with a correct start, stop and submit.

Every worker that inherits from this base must implement a task (_run method)
that drains the queue by passing messages to the handler.

In our implementation, we implement a batch handler that flushes metrics to a db
in batches of 200 or after a 10ms timeout (see reasoning behind the benchmarks).
It relies on SQLAlchemy bulk insert
"""

from __future__ import annotations

import asyncio
import logging
import math
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, override
from uuid import UUID, uuid4

from board.api.schemas import RunMetricsRequest
from board.telemetry.protocol import TelemetryMessage
from board.telemetry.schemas import MetricBatch, RunStatus

logger = logging.getLogger(__name__)

MessageHandler = Callable[[TelemetryMessage], Awaitable[None]]
WriteResult = Literal[
    "committed",
    "duplicate",
    "conflict",
    "status_conflict",
    "run_closed",
    "missing_run",
    "unavailable",
    "internal_error",
    "validation_error",
]


@dataclass(slots=True)
class PendingMetrics:
    run_id: UUID
    payload: RunMetricsRequest
    received_at: datetime
    result: asyncio.Future[WriteResult]
    request_id: UUID = field(default_factory=uuid4)

    def finish(self, outcome: WriteResult) -> None:
        if not self.result.done():
            self.result.set_result(outcome)


@dataclass(slots=True)
class PendingTelemetry:
    message: TelemetryMessage
    result: asyncio.Future[WriteResult]
    payload: MetricBatch | RunStatus | None = None

    def finish(self, outcome: WriteResult) -> None:
        if not self.result.done():
            self.result.set_result(outcome)


TelemetryItem = TelemetryMessage | PendingMetrics | PendingTelemetry
BatchHandler = Callable[[list[TelemetryItem]], Awaitable[None]]


def requests_flush(item: TelemetryItem) -> bool:
    if isinstance(item, PendingTelemetry):
        return item.message.flush_requested
    if isinstance(item, TelemetryMessage):
        return item.flush_requested
    return False


def metric_count(item: TelemetryItem) -> int:
    if isinstance(item, PendingMetrics):
        return len(item.payload.metrics)

    if isinstance(item, PendingTelemetry):
        if isinstance(item.payload, MetricBatch):
            return len(item.payload.metrics)
        message = item.message
    else:
        message = item

    if message.event_type != "metrics.batch":
        return 0

    metrics = message.payload.get("metrics")
    return len(metrics) if isinstance(metrics, list) else 0


class BaseAsyncWorker[ItemT](ABC):
    """Asyncio worker with a bounded queue"""

    def __init__(self, name: str, max_queue_size: int = 1000):
        if max_queue_size < 1:
            raise ValueError("max_queue_size must be positive")

        self.name: str = name
        self._queue: asyncio.Queue[ItemT] = asyncio.Queue(maxsize=max_queue_size)
        self._task: asyncio.Task[None] | None = None
        self._stopping: bool = False

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def queue_size(self) -> int:
        return self._queue.qsize()

    @property
    def queue_maxsize(self) -> int:
        return self._queue.maxsize

    @property
    def stopping(self) -> bool:
        return self._stopping

    @abstractmethod
    async def _run(self) -> None:
        """
        Main loop for reading from self._queue

        Make sure it calls task_done()
        """

    def start(self) -> None:
        """Start the background worker"""
        if self._task is not None:
            raise RuntimeError(f"{self.name} is already running")

        if self._stopping:
            self._queue = asyncio.Queue(maxsize=self._queue.maxsize)
            self._stopping = False
        self._task = asyncio.create_task(self._run(), name=self.name)
        logger.info("%s started", self.name)

    def submit_many(self, items: list[ItemT]) -> None:
        """Add a list of messages without waiting for queue capacity"""
        if not self.is_running or self._stopping:
            raise RuntimeError(f"{self.name} is not accepting messages")

        if self._queue.qsize() + len(items) > self._queue.maxsize:
            raise asyncio.QueueFull(
                f"{self.name}: Not enough capacity in queue for the whole batch"
            )

        for item in items:
            self._queue.put_nowait(item)

    async def join(self) -> None:
        """Wait until the queued work has finished."""
        await self._queue.join()

    def _finish_item(self, item: ItemT) -> None:
        """Release work after processing or during shutdown."""

    async def stop(self, timeout: float = 10.0) -> None:
        """Drain pending messages, then stop the worker"""
        if self._task is None:
            return

        task = self._task

        self._stopping = True
        self._queue.shutdown()
        try:
            await asyncio.wait_for(self._queue.join(), timeout=timeout)
        except TimeoutError:
            logger.warning(
                "%s: Queue did not drain within %.1f seconds", self.name, timeout
            )
        finally:
            task.cancel()

            try:
                await task
            except asyncio.CancelledError:
                pass
            finally:
                while not self._queue.empty():
                    self._finish_item(self._queue.get_nowait())
                    self._queue.task_done()
                self._task = None

        logger.info("%s stopped", self.name)


class TelemetryWorker(BaseAsyncWorker[TelemetryItem]):
    """Process telemetry envelopes and direct metric requests in FIFO batches."""

    def __init__(
        self,
        handler: MessageHandler | None = None,
        max_queue_size: int = 20_000,
        *,
        batch_handler: BatchHandler | None = None,
        batch_size: int = 200,
        flush_interval: float = 0.01,
        max_pending_points: int = 100_000,
    ) -> None:
        if (handler is None) == (batch_handler is None):
            raise ValueError("Provide one telemetry handler")
        if batch_size < 1:
            raise ValueError("Batch size must be positive")
        if not math.isfinite(flush_interval) or flush_interval <= 0:
            raise ValueError("Flush interval must be finite and positive")
        if max_pending_points < 1:
            raise ValueError("max_pending_points must be positive")

        super().__init__(name="telemetry-worker", max_queue_size=max_queue_size)
        self.handler: MessageHandler | None = handler
        self.batch_handler: BatchHandler | None = batch_handler
        self.batch_size: int = batch_size if batch_handler is not None else 1
        self.flush_interval: float = flush_interval
        self.max_pending_points: int = max_pending_points
        self._pending_points: int = 0
        # This single consumer finishes in FIFO order, including on shutdown.
        # Snapshot the charge because frozen payloads still contain mutable lists.
        self._charges: deque[int] = deque()

    @property
    def pending_points(self) -> int:
        return self._pending_points

    @override
    def submit_many(self, items: list[TelemetryItem]) -> None:
        """Add a list of messages without waiting for queue capacity"""
        charges = [metric_count(item) for item in items]
        cost = sum(charges)
        if self._pending_points + cost > self.max_pending_points:
            raise asyncio.QueueFull("Telemetry observation budget exhausted")

        super().submit_many(items)
        self._charges.extend(charges)
        self._pending_points += cost

    def submit(self, message: TelemetryMessage) -> None:
        """Enqueue an internal message for processing."""
        self.submit_many([message])

    async def submit_metrics(
        self, run_id: UUID, payload: RunMetricsRequest, request_id: UUID | None = None
    ) -> WriteResult:
        """Queue validated metrics and await their transaction result."""
        if self.batch_handler is None:
            return "unavailable"

        result: asyncio.Future[WriteResult] = asyncio.get_running_loop().create_future()

        try:
            self.submit_many(
                [
                    PendingMetrics(
                        run_id,
                        payload,
                        datetime.now(UTC),
                        result,
                        request_id or uuid4(),
                    )
                ]
            )
        except RuntimeError:
            return "unavailable"

        return await result

    async def submit_telemetry(
        self, message: TelemetryMessage, payload: MetricBatch | RunStatus | None = None
    ) -> WriteResult:
        """Queue validated metrics and await their transaction result."""
        if self.batch_handler is None:
            return "unavailable"

        result: asyncio.Future[WriteResult] = asyncio.get_running_loop().create_future()

        try:
            self.submit_many([PendingTelemetry(message, result, payload)])
        except RuntimeError:
            return "unavailable"

        return await result

    @override
    def _finish_item(self, item: TelemetryItem) -> None:
        self._pending_points -= self._charges.popleft()
        if isinstance(item, (PendingMetrics, PendingTelemetry)):
            item.finish("unavailable")

    @override
    async def _run(self) -> None:
        loop = asyncio.get_running_loop()

        while True:
            try:
                batch = [await self._queue.get()]
            except asyncio.QueueShutDown:
                return
            try:
                if len(batch) < self.batch_size and not requests_flush(batch[0]):
                    deadline = loop.time() + self.flush_interval
                    try:
                        async with asyncio.timeout_at(deadline):
                            while len(batch) < self.batch_size:
                                item = await self._queue.get()
                                batch.append(item)
                                if requests_flush(item):
                                    break
                    except TimeoutError, asyncio.QueueShutDown:
                        pass

                if self.batch_handler is not None:
                    await self.batch_handler(batch)
                elif self.handler is not None and isinstance(
                    batch[0], TelemetryMessage
                ):
                    await self.handler(batch[0])
            except Exception:
                logger.exception(
                    "Failed to process %d ingestion requests",
                    len(batch),
                )
            finally:
                # Is called if we get CancelledError or any other error
                for item in batch:
                    self._finish_item(item)
                    self._queue.task_done()

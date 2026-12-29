"""
WebSockets manager. Data is received only after it's been committed to a DB.
Manager is implemented as a bounded queue (maxsize=256), each metric upon commit
is immediately sent to a frontend by draining a queue.

Each WebSocket connection is a separate client with a unique queue. Each client
is assigned to a unique run_id (for a run there's only 1 client). Shutting client
down is another task so that client has a chance to drain it's queue before closing.
"""

import asyncio
import logging
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal, TypedDict
from uuid import UUID

from fastapi import WebSocket, WebSocketDisconnect
from pydantic_core import to_json

from board.api.schemas import MetricFloatResponse, RunResponse

logger = logging.getLogger(__name__)
CLIENT_QUEUE_SIZE = 256
MAX_POINTS_PER_MESSAGE = 256
BATCH_QUEUE_SIZE = 64


class MetricUpdate(TypedDict):
    type: Literal["metric_update"]
    run_id: str
    metric: MetricFloatResponse


class MetricBatchUpdate(TypedDict):
    type: Literal["metric_batch"]
    run_id: str
    through_id: int
    last: bool
    metrics: Sequence[MetricFloatResponse]


class RunStatusUpdate(TypedDict):
    type: Literal["run_status_update"]
    run_id: str
    run: RunResponse


WebSocketMessage = MetricUpdate | MetricBatchUpdate | RunStatusUpdate


def encode_ws_message(message: WebSocketMessage) -> str:
    return to_json(message, inf_nan_mode="null").decode("utf-8")


@dataclass(eq=False)
class WebSocketClient:
    websocket: WebSocket
    queue: asyncio.Queue[str] = field(
        default_factory=lambda: asyncio.Queue(maxsize=CLIENT_QUEUE_SIZE)
    )
    sender_task: asyncio.Task[None] | None = None
    disconnect_scheduled: bool = False
    batched: bool = False


class WebSocketsManager:
    """
    Manager creates WebSocket async workers with a bounded queue

    For each run, spawns a new client that handles WebSocket messages
    """

    def __init__(self) -> None:
        self._clients: dict[UUID, set[WebSocketClient]] = defaultdict(set)
        self._retiring: set[WebSocketClient] = set()
        self._background_tasks: set[asyncio.Task[None]] = set()

        self._lifecycle_lock: asyncio.Lock = asyncio.Lock()
        self._closing: bool = False
        self.CLIENT_CLEANUP_TIMEOUT: float = 0.5

    async def _reject_connection(self, websocket: WebSocket) -> None:
        try:
            async with asyncio.timeout(self.CLIENT_CLEANUP_TIMEOUT):
                await websocket.close(code=1001, reason="Server is shutting down.")
        except TimeoutError:
            logger.warning("Timed out rejecting WebSocket during shutdown")
        except RuntimeError, WebSocketDisconnect, OSError:
            logger.debug("WebSocket was already closed during rejection.")

    async def connect(
        self, run_id: UUID, websocket: WebSocket, *, batched: bool = False
    ) -> WebSocketClient | None:
        async with self._lifecycle_lock:
            if self._closing:
                await self._reject_connection(websocket)
                return None

            try:
                async with asyncio.timeout(self.CLIENT_CLEANUP_TIMEOUT):
                    await websocket.accept()
            except TimeoutError:
                logger.warning("Timed out accepting WebSocket for run %s", run_id)
                return None

            client = WebSocketClient(
                websocket=websocket,
                batched=batched,
                queue=asyncio.Queue(
                    maxsize=BATCH_QUEUE_SIZE if batched else CLIENT_QUEUE_SIZE
                ),
            )
            self._clients[run_id].add(client)
            client.sender_task = asyncio.create_task(
                self._send_loop(run_id, client),
                name=f"websocket-sender-{run_id}",
            )
            self._track_task(client.sender_task)
            return client

    async def _send_loop(self, run_id: UUID, client: WebSocketClient) -> None:
        try:
            while True:
                payload = await client.queue.get()
                try:
                    await client.websocket.send_text(payload)
                finally:
                    client.queue.task_done()
        except asyncio.CancelledError:
            raise
        except WebSocketDisconnect, RuntimeError, OSError:
            logger.info("WebSocket client disconnected for run %s", run_id)
            self._schedule_disconnect(run_id, client, close_code=1011)
        except Exception:
            logger.exception("WebSocket sender failed for run %s", run_id)
            logger.info("Scheduling disconnect and waiting for browser to reconnect")
            self._schedule_disconnect(run_id, client, close_code=1011)
        finally:
            self._remove(run_id, client)

    def _remove(self, run_id: UUID, client: WebSocketClient) -> None:
        clients = self._clients.get(run_id)
        if clients is not None:
            clients.discard(client)
            if not clients:
                self._clients.pop(run_id, None)

    def _track_task(self, task: asyncio.Task[None]) -> None:
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def _schedule_disconnect(
        self,
        run_id: UUID,
        client: WebSocketClient,
        *,
        close_code: int | None,
        reason: str | None = None,
    ) -> None:
        if client.disconnect_scheduled:
            return

        client.disconnect_scheduled = True

        self._remove(run_id, client)
        self._retiring.add(client)

        # If client was sending a message, schedule it for cancel
        sender = client.sender_task
        current_task = asyncio.current_task()
        if sender is not None and sender is not current_task and not sender.done():
            sender.cancel()
            self._track_task(sender)

        # The actual client cancel is a scheduled teardown
        teardown = asyncio.create_task(
            self._teardown_client(client, close_code=close_code, reason=reason)
        )
        self._track_task(teardown)

        def finish_retirement(_: asyncio.Task[None]) -> None:
            if teardown.done() and (sender is None or sender.done()):
                self._retiring.discard(client)

        teardown.add_done_callback(finish_retirement)
        if sender is not None:
            sender.add_done_callback(finish_retirement)

    async def _teardown_client(
        self, client: WebSocketClient, *, close_code: int | None, reason: str | None
    ) -> None:
        sender = client.sender_task
        if sender is not None and sender is not asyncio.current_task():
            sender.cancel()
            _, pending = await asyncio.wait(
                {sender}, timeout=self.CLIENT_CLEANUP_TIMEOUT
            )
            if pending:
                logger.warning("WebSocket sender exceeded cleanup deadline")

        if close_code is None:
            return

        try:
            async with asyncio.timeout(self.CLIENT_CLEANUP_TIMEOUT):
                await client.websocket.close(code=close_code, reason=reason)
        except TimeoutError:
            logger.warning("WebSocket close exceeded cleanup deadline")
        except RuntimeError, WebSocketDisconnect, OSError:
            pass

    async def disconnect(
        self,
        run_id: UUID,
        client: WebSocketClient,
        *,
        close_code: int | None = None,
        reason: str | None = None,
    ) -> None:
        self._schedule_disconnect(run_id, client, close_code=close_code, reason=reason)

    async def _publish(
        self, run_id: UUID, message: WebSocketMessage, *, batched: bool | None = None
    ) -> None:
        clients = tuple(self._clients.get(run_id, ()))
        if not clients:
            return

        payload: str | None = None

        # If the queue fills, close the client so it can reconnect and
        # recover over HTTP
        for client in clients:
            if batched is not None and client.batched != batched:
                continue

            if payload is None:
                payload = encode_ws_message(message)

            try:
                client.queue.put_nowait(payload)
            except asyncio.QueueFull:
                logger.warning(
                    "Disconnecting slow WebSocket client for run: %s", run_id
                )
                self._schedule_disconnect(
                    run_id,
                    client,
                    close_code=1013,
                    reason="Client fell behind; reconnect to recover metrics.",
                )

        # put_nowait() doesn't suspend. Give sender tasks a chance to drain
        # their queues before the next metric is published.
        if payload is not None:
            await asyncio.sleep(0)

    async def publish_metric(self, run_id: UUID, metric: MetricFloatResponse) -> None:
        message: MetricUpdate = {
            "type": "metric_update",
            "run_id": str(run_id),
            "metric": metric,
        }

        await self._publish(
            run_id,
            message,
            batched=False,
        )

    async def publish_metric_batch(
        self, run_id: UUID, metrics: Sequence[MetricFloatResponse], *, last: bool
    ) -> None:
        if not 1 <= len(metrics) <= MAX_POINTS_PER_MESSAGE:
            raise ValueError("Invalid batch size")

        previous = 0
        for point in metrics:
            if point.id <= previous or point.run_id != run_id:
                raise ValueError("Expected one run in increasing observation order")
            previous = point.id

        clients = tuple(self._clients.get(run_id, ()))

        if any(client.batched for client in clients):
            await self._publish(
                run_id,
                MetricBatchUpdate(
                    type="metric_batch",
                    run_id=str(run_id),
                    through_id=previous,
                    last=last,
                    metrics=metrics,
                ),
                batched=True,
            )

        if any(not client.batched for client in clients):
            for point in metrics:
                await self.publish_metric(run_id, point)

    def require_metric_recovery(self, run_id: UUID) -> None:
        for client in tuple(self._clients.get(run_id, ())):
            self._schedule_disconnect(
                run_id,
                client,
                close_code=1013,
                reason="Metric delivery interrupted; reconnect to recover history",
            )

    async def publish_run_status(self, run_id: UUID, run: RunResponse) -> None:
        message: RunStatusUpdate = {
            "type": "run_status_update",
            "run_id": str(run_id),
            "run": run,
        }
        await self._publish(run_id, message)

    async def close_all(self) -> None:
        async with self._lifecycle_lock:
            self._closing = True

            for run_id, clients in tuple(self._clients.items()):
                for client in tuple(clients):
                    self._schedule_disconnect(
                        run_id,
                        client,
                        close_code=1001,
                        reason="Server is shutting down.",
                    )

        deadline = asyncio.get_running_loop().time() + (2 * self.CLIENT_CLEANUP_TIMEOUT)

        while self._background_tasks:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break

            tasks = tuple(self._background_tasks)
            _, pending = await asyncio.wait(tasks, timeout=remaining)

            if pending:
                break

        pending = tuple(task for task in self._background_tasks if not task.done())

        if pending:
            logger.warning(
                "WebSocket cleanup tasks remained after shutdown deadline: %s",
                len(pending),
            )
            for task in pending:
                task.cancel()

            await asyncio.gather(*pending, return_exceptions=True)

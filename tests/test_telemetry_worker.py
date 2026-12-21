import asyncio
from uuid import uuid4

import pytest

from board.api.schemas import MetricFloatRequest, RunMetricsRequest
from board.telemetry.protocol import TelemetryMessage, TelemetrySource
from board.telemetry.worker import PendingMetrics, TelemetryItem, TelemetryWorker


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def make_message(sequence: int = 1) -> TelemetryMessage:
    return TelemetryMessage(
        protocol_version="0.3",
        message_id=uuid4(),
        run_id=uuid4(),
        event_type="metrics.batch",
        sequence=sequence,
        source=TelemetrySource(
            machine_id="training-node-01",
            hostname="gpu-server-01",
            software_version="0.1.0",
        ),
        payload={
            "metrics": [
                {
                    "name": "loss",
                    "value": 0.42,
                    "unit": None,
                    "tags": {"split": "train"},
                }
            ]
        },
    )


@pytest.mark.anyio
async def test_create_worker():
    worker = TelemetryWorker(handler=lambda message: asyncio.sleep(0), max_queue_size=2)

    assert worker.queue_maxsize == 2
    assert worker.queue_size == 0
    assert worker.flush_interval == 0.01


@pytest.mark.anyio
async def test_queue_rejects_when_full():
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_handler(message):
        started.set()
        await release.wait()

    worker = TelemetryWorker(handler=slow_handler, max_queue_size=1)

    worker.start()

    worker.submit(make_message(1))

    # Wait until the first message is being processed,
    await started.wait()

    # The worker is busy
    worker.submit(make_message(2))

    # The next message must be rejected immediately
    with pytest.raises(asyncio.QueueFull):
        worker.submit(make_message(3))

    release.set()

    await worker.join()
    await worker.stop()


@pytest.mark.anyio
async def test_worker_processes_messages_on_stop():
    processed = []

    async def handler(message):
        processed.append(message.sequence)

    worker = TelemetryWorker(handler=handler, max_queue_size=10)

    worker.start()

    worker.submit(make_message(1))
    worker.submit(make_message(2))
    worker.submit(make_message(3))

    await worker.join()
    await worker.stop()

    assert processed == [1, 2, 3]


@pytest.mark.anyio
async def test_worker_survives_handler_exception():
    processed = []

    async def handler(message):
        if message.sequence == 1:
            raise ValueError("Simulated processing failure")

        processed.append(message.sequence)

    worker = TelemetryWorker(handler=handler, max_queue_size=10)

    worker.start()

    worker.submit(make_message(1))
    worker.submit(make_message(2))

    await worker.join()
    await worker.stop()

    assert processed == [2]


@pytest.mark.anyio
async def test_worker_stops_cleanly():
    worker = TelemetryWorker(handler=lambda message: asyncio.sleep(0))

    worker.start()

    assert worker.is_running

    await worker.stop()

    assert not worker.is_running


def test_cannot_submit_before_start():
    worker = TelemetryWorker(handler=lambda message: asyncio.sleep(0))

    with pytest.raises(RuntimeError):
        worker.submit(make_message())


@pytest.mark.anyio
async def test_worker_flushes_at_size_without_waiting_for_deadline():
    flushed = asyncio.Event()
    batches: list[list[int]] = []

    async def handle_batch(messages: list[TelemetryItem]) -> None:
        batches.append(
            [
                message.sequence
                for message in messages
                if isinstance(message, TelemetryMessage)
            ]
        )
        flushed.set()

    worker = TelemetryWorker(
        batch_handler=handle_batch, batch_size=2, flush_interval=30
    )
    worker.start()
    try:
        worker.submit(make_message(1))
        worker.submit(make_message(2))
        await asyncio.wait_for(flushed.wait(), timeout=1)
        assert batches == [[1, 2]]
    finally:
        await worker.stop()


@pytest.mark.anyio
async def test_worker_flushes_partial_batch_and_drains_on_stop():
    batches: list[list[int]] = []

    async def handle_batch(messages: list[TelemetryItem]) -> None:
        batches.append(
            [
                message.sequence
                for message in messages
                if isinstance(message, TelemetryMessage)
            ]
        )

    worker = TelemetryWorker(
        batch_handler=handle_batch, batch_size=10, flush_interval=0.02
    )
    worker.start()
    worker.submit(make_message(1))
    await asyncio.wait_for(worker.join(), timeout=1)
    assert batches == [[1]]
    worker.submit(make_message(2))
    await worker.stop(timeout=1)
    assert batches == [[1], [2]]
    assert not worker.is_running


@pytest.mark.anyio
async def test_worker_can_restart_after_shutdown_timeout():
    started = asyncio.Event()
    processed = []

    async def process(message: TelemetryMessage):
        if message.sequence == 1:
            started.set()
            await asyncio.Event().wait()
        processed.append(message.sequence)

    worker = TelemetryWorker(handler=process)
    worker.start()
    worker.submit(make_message(1))
    await asyncio.wait_for(started.wait(), timeout=1)
    worker.submit(make_message(2))
    await worker.stop(timeout=0)

    worker.start()
    worker.submit(make_message(3))
    await asyncio.wait_for(worker.join(), timeout=1)
    await worker.stop()
    assert processed == [3]


@pytest.mark.anyio
async def test_direct_requests_and_envelopes_share_queue_capacity():
    entered = asyncio.Event()
    release = asyncio.Event()

    async def handle_batch(items: list[TelemetryItem]) -> None:
        entered.set()
        await release.wait()
        for item in items:
            if isinstance(item, PendingMetrics):
                item.finish("committed")

    worker = TelemetryWorker(batch_handler=handle_batch, max_queue_size=1, batch_size=1)
    body = RunMetricsRequest(
        step=1, metrics=[MetricFloatRequest(name="loss", value=0.5)]
    )
    worker.start()
    try:
        worker.submit(make_message())
        await asyncio.wait_for(entered.wait(), timeout=1)
        pending = asyncio.create_task(worker.submit_metrics(uuid4(), body))
        await asyncio.sleep(0)
        with pytest.raises(asyncio.QueueFull):
            worker.submit(make_message())
        release.set()
        assert await asyncio.wait_for(pending, timeout=1) == "committed"
    finally:
        release.set()
        await worker.stop()


@pytest.mark.anyio
async def test_shutdown_timeout_releases_inflight_and_queued_metric_requests():
    entered = asyncio.Event()

    async def handle_batch(_items: list[TelemetryItem]) -> None:
        entered.set()
        await asyncio.Event().wait()

    worker = TelemetryWorker(batch_handler=handle_batch, batch_size=1)
    body = RunMetricsRequest(
        step=1, metrics=[MetricFloatRequest(name="loss", value=0.5)]
    )
    worker.start()
    first = asyncio.create_task(worker.submit_metrics(uuid4(), body))
    await asyncio.wait_for(entered.wait(), timeout=1)
    second = asyncio.create_task(worker.submit_metrics(uuid4(), body))
    await asyncio.sleep(0)
    await worker.stop(timeout=0)

    assert await asyncio.wait_for(first, timeout=1) == "unavailable"
    assert await asyncio.wait_for(second, timeout=1) == "unavailable"

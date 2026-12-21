from collections.abc import AsyncGenerator
from uuid import uuid4

import pytest
from httpx2 import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from board import main
from board.db.database import TelemetryBase
from board.telemetry.protocol import TelemetryMessage
from board.telemetry.schemas import MetricBatch, RunStatus
from board.telemetry.worker import PendingTelemetry, TelemetryItem, WriteResult


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def client(monkeypatch: pytest.MonkeyPatch) -> AsyncGenerator[AsyncClient]:
    async def ignore_persistence(
        messages: list[TelemetryItem], **_kwargs: object
    ) -> None:
        for item in messages:
            assert isinstance(item, PendingTelemetry)
            assert isinstance(item.payload, MetricBatch)
            item.finish("committed")

    # Startup captures the handler when it constructs the worker.
    monkeypatch.setattr(main, "process_telemetry_messages", ignore_persistence)

    app = main.app
    engine = create_async_engine("sqlite+aiosqlite://")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(TelemetryBase.metadata.create_all)
        monkeypatch.setattr(
            app.state, "session_factory", async_sessionmaker(engine), raising=False
        )
        async with (
            app.router.lifespan_context(app),
            AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as test_client,
        ):
            yield test_client
    finally:
        await engine.dispose()


def valid_message():
    return {
        "run_id": uuid4().hex,
        "protocol_version": "0.3",
        "message_id": uuid4().hex,
        "sequence": 1,
        "event_type": "metrics.batch",
        "source": {
            "machine_id": "training-node-01",
            "hostname": "gpu-server-01",
            "software_version": "0.1.0",
        },
        "payload": {
            "step": 0,
            "metrics": [
                {
                    "name": "loss",
                    "value": 0.42,
                    "unit": None,
                    "tags": {"split": "train"},
                }
            ],
        },
    }


@pytest.mark.anyio
async def test_receive_telemetry(client: AsyncClient):
    response = await client.post(
        "/api/v1/telemetry",
        json=valid_message(),
    )

    assert response.status_code == 200
    assert response.json()["status"] == "committed"
    assert "message_id" in response.json()


@pytest.mark.anyio
async def test_invalid_telemetry_envelope(client: AsyncClient):
    payload = valid_message()
    payload["sequence"] = -1

    response = await client.post(
        "/api/v1/telemetry",
        json=payload,
    )

    assert response.status_code == 422


@pytest.mark.anyio
async def test_invalid_event_payload(client: AsyncClient):
    payload = valid_message()
    payload["payload"] = {"metrics": [{"value": 0.42}]}

    response = await client.post(
        "/api/v1/telemetry",
        json=payload,
    )

    assert response.status_code == 422


@pytest.mark.anyio
async def test_telemetry_status(client: AsyncClient):
    response = await client.get("/api/v1/telemetry/status")

    assert response.status_code == 200

    data = response.json()

    assert data["worker_running"] is True
    assert data["queue_capacity"] == 10_000
    assert data["queue_size"] == 0


@pytest.mark.anyio
@pytest.mark.parametrize(("name", "step"), [("\0loss", 1), ("loss", 2**63)])
async def test_rejects_metrics_that_cannot_be_stored(
    client: AsyncClient, name: str, step: int
):
    payload = valid_message()
    payload["payload"] = {"step": step, "metrics": [{"name": name, "value": 0.5}]}
    response = await client.post("/api/v1/telemetry", json=payload)
    assert response.status_code == 422


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("outcome", "expected_status"),
    [
        ("unavailable", 503),
        ("validation_error", 422),
        ("internal_error", 500),
        ("status_conflict", 409),
        ("run_closed", 409),
    ],
)
async def test_failed_worker_result_is_not_acknowledged(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    outcome: WriteResult,
    expected_status: int,
):
    async def fail_submission(
        _message: TelemetryMessage, _payload: MetricBatch | RunStatus
    ) -> WriteResult:
        return outcome

    monkeypatch.setattr(
        main.app.state.telemetry_worker, "submit_telemetry", fail_submission
    )
    response = await client.post("/api/v1/telemetry", json=valid_message())
    assert response.status_code == expected_status


@pytest.mark.anyio
@pytest.mark.parametrize("version", [None, "0.2"])
async def test_unsupported_protocol_is_rejected(
    client: AsyncClient, version: str | None
):
    body = valid_message()
    if version is None:
        body.pop("protocol_version")
    else:
        body["protocol_version"] = version
    response = await client.post("/api/v1/telemetry", json=body)
    assert response.status_code == 422


@pytest.mark.anyio
async def test_commit_envelope_without_id_is_rejected(client: AsyncClient):
    body = valid_message()
    body.pop("message_id")

    response = await client.post("/api/v1/telemetry", json=body)

    assert response.status_code == 422


@pytest.mark.anyio
@pytest.mark.parametrize(
    "timestamp", ["0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"]
)
@pytest.mark.parametrize("event_type", ["metrics.batch", "run.status"])
async def test_timestamp_outside_utc_range_is_rejected(
    client: AsyncClient, timestamp: str, event_type: str
):
    message = valid_message()
    message["timestamp"] = timestamp
    message["event_type"] = event_type
    if event_type == "run.status":
        message["payload"] = {"status": "running"}
    response = await client.post("/api/v1/telemetry", json=message)
    assert response.status_code == 422

from collections.abc import AsyncGenerator
from uuid import uuid4

import pytest
from httpx2 import ASGITransport, AsyncClient

from board import main
from board.telemetry.protocol import TelemetryMessage


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def client(monkeypatch: pytest.MonkeyPatch) -> AsyncGenerator[AsyncClient]:
    async def ignore_persistence(_message: TelemetryMessage, **_kwargs: object) -> None:
        pass

    # Startup captures the handler when it constructs the worker.
    monkeypatch.setattr(main, "process_telemetry_message", ignore_persistence)

    app = main.app
    async with (
        app.router.lifespan_context(app),
        AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as test_client,
    ):
        yield test_client


def valid_message():
    return {
        "run_id": uuid4().hex,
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

    assert response.status_code == 202
    assert response.json()["status"] == "accepted"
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
    assert data["queue_capacity"] == 1000
    assert data["queue_size"] == 0

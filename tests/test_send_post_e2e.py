"""Spawn application process and send requests"""

import os
import subprocess
import sys
import time
from uuid import UUID, uuid4

import pytest
import requests

from board.telemetry.protocol import TelemetryMessage, TelemetrySource

url = "http://127.0.0.1:8000/api/v1/telemetry"


@pytest.fixture
def source() -> TelemetrySource:
    return TelemetrySource(
        machine_id="training-node-01",
        hostname="gpu-server-01",
        software_version="0.1.0",
    )


@pytest.fixture
def message_data(source: TelemetrySource) -> dict[str, object]:
    return {
        "protocol_version": "0.3",
        "message_id": uuid4().hex,
        "run_id": uuid4().hex,
        "source": source.model_dump(),
        "sequence": 1,
        "event_type": "metrics.batch",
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


@pytest.fixture
def message(message_data: dict[str, object]) -> TelemetryMessage:
    return TelemetryMessage.model_validate(message_data)


def test_telemetry_server_accepts_message(message: TelemetryMessage):
    port = 8000

    server = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "board.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--app-dir",
            "src",
        ],
        env={**os.environ, "DATABASE_URL": "sqlite+aiosqlite://"},
    )

    try:
        url = f"http://127.0.0.1:{port}"

        # wait for the server to become ready
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                response = requests.get(url=f"{url}/api/v1/telemetry/status", timeout=1)
                if response.status_code == 200:
                    break
            except requests.ConnectionError:
                pass

            time.sleep(0.1)
        else:
            raise AssertionError("Server did not start")

        experiment = requests.post(
            f"{url}/api/v1/experiments", json={"name": "test"}, timeout=2
        )
        experiment.raise_for_status()
        run = requests.post(
            f"{url}/api/v1/experiments/{experiment.json()['id']}/runs",
            json={"name": "run", "model_name": "model"},
            timeout=2,
        )
        run.raise_for_status()
        message = message.model_copy(update={"run_id": UUID(run.json()["id"])})
        response = requests.post(
            f"{url}/api/v1/telemetry", json=message.model_dump(mode="json"), timeout=5
        )
        assert response.status_code == 200
        assert response.json()["status"] == "committed"

    finally:
        server.terminate()

        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()

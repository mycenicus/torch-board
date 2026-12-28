"""Verify the demo producer's commit-aware retry and lifecycle behavior."""

import importlib.util
import io
import json
import math
import sys
import urllib.error
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

# The standalone script has its own NumPy dependency; import the HTTP helpers
# without installing that dependency into the backend's environment.
spec = importlib.util.spec_from_file_location(
    "demo_training", Path(__file__).resolve().parents[1] / "scripts/demo_training.py"
)
assert spec is not None and spec.loader is not None
demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(demo)


def http_error(code: int = 503) -> urllib.error.HTTPError:
    headers = Message()
    headers["Retry-After"] = "1"
    return urllib.error.HTTPError(
        "http://test", code, "test", headers, io.BytesIO(b"test")
    )


@pytest.mark.parametrize("failure", ["503", "timeout", "wrong-id", "malformed"])
def test_event_retries_identical_envelope(
    monkeypatch: pytest.MonkeyPatch, failure: str
):
    bodies: list[bytes] = []
    delays: list[float] = []

    def open_request(request, timeout):
        assert timeout == 10
        bodies.append(request.data)
        if len(bodies) == 1:
            if failure == "503":
                raise http_error()
            if failure == "timeout":
                raise TimeoutError()
            if failure == "wrong-id":
                return io.BytesIO(b'{"status":"committed","message_id":"wrong"}')
            return io.BytesIO(b"not json")
        envelope = json.loads(request.data)
        return io.BytesIO(
            json.dumps(
                {
                    "status": "committed",
                    "message_id": envelope["message_id"],
                    "duplicate": True,
                }
            ).encode()
        )

    monkeypatch.setattr(demo.urllib.request, "urlopen", open_request)
    monkeypatch.setattr(demo.time, "sleep", delays.append)
    demo.send_event(
        str(uuid4()),
        1,
        "metrics.batch",
        {"step": 1, "metrics": [{"name": "loss", "value": 1.0}]},
    )

    assert len(bodies) == 2 and bodies[0] == bodies[1]
    assert json.loads(bodies[0])["extensions"] == {"board.flush": True}
    assert delays == [1.0 if failure == "503" else 0.25]


@pytest.mark.parametrize("retry_safe,code", [(False, 503), (True, 409)])
def test_non_retryable_requests_are_sent_once(
    monkeypatch: pytest.MonkeyPatch, retry_safe: bool, code: int
):
    attempts = 0

    def open_request(_request, timeout):
        nonlocal attempts
        attempts += 1
        raise http_error(code)

    monkeypatch.setattr(demo.urllib.request, "urlopen", open_request)
    with pytest.raises(RuntimeError, match=f"HTTP {code}"):
        demo.post_json("/test", {"message_id": str(uuid4())}, retry_safe=retry_safe)
    assert attempts == 1


@pytest.mark.parametrize("mode", ["success", "exhaust", "interrupt"])
def test_demo_drains_metric_retries_before_terminal_event(
    monkeypatch: pytest.MonkeyPatch, mode: str
):
    events: list[dict[str, object]] = []
    run_id = str(uuid4())
    metric_attempts = 0

    def open_request(request, timeout):
        nonlocal metric_attempts
        body = json.loads(request.data)
        if request.full_url.endswith("/experiments"):
            return io.BytesIO(b'{"id":1}')
        if request.full_url.endswith("/runs"):
            return io.BytesIO(json.dumps({"id": run_id}).encode())
        events.append(body)
        if body["event_type"] == "metrics.batch" and body["payload"]["step"] == 0:
            metric_attempts += 1
            if mode == "interrupt":
                raise KeyboardInterrupt()
            if mode == "exhaust" or metric_attempts == 1:
                raise TimeoutError()
        return io.BytesIO(
            json.dumps(
                {
                    "status": "committed",
                    "message_id": body["message_id"],
                    "duplicate": False,
                }
            ).encode()
        )

    # The test exercises the real command flow without needing NumPy installed.
    numpy = SimpleNamespace(
        exp=math.exp,
        random=SimpleNamespace(
            default_rng=lambda _seed: SimpleNamespace(normal=lambda **_kwargs: 0.0)
        ),
    )
    monkeypatch.setitem(sys.modules, "numpy", numpy)
    monkeypatch.setattr(
        sys, "argv", ["demo_training", "--steps", "2", "--interval", "0"]
    )
    monkeypatch.setattr(demo.urllib.request, "urlopen", open_request)
    monkeypatch.setattr(demo.time, "sleep", lambda _delay: None)

    if mode != "success":
        with pytest.raises(demo.UnconfirmedTelemetryError):
            demo.main()
        assert metric_attempts == (4 if mode == "exhaust" else 1)
        assert len(events) == metric_attempts + 1
        assert all(event == events[1] for event in events[1:])
    else:
        demo.main()
        assert metric_attempts == 2
        assert events[1] == events[2]
        assert [event["event_type"] for event in events] == [
            "run.status",
            "metrics.batch",
            "metrics.batch",
            "metrics.batch",
            "run.status",
        ]
        assert events[-1]["payload"] == {"status": "completed"}


@pytest.mark.parametrize(
    ("count", "sizes"),
    [
        (768, [768]),
        (1000, [1000]),
        (4096, [4096]),
        (4097, [4096, 1]),
        (9000, [4096, 4096, 808]),
    ],
)
def test_send_step_chunks_in_order(
    monkeypatch: pytest.MonkeyPatch, count: int, sizes: list[int]
):
    calls = []

    def capture(run_id, sequence, event_type, payload):
        calls.append((run_id, sequence, event_type, payload))

    monkeypatch.setattr(demo, "send_event", capture)
    points = [{"name": f"m{i}", "value": 0.25} for i in range(count)]
    assert demo.send_step("run", 17, 99, points) == 17 + len(sizes)
    assert [len(body["metrics"]) for _, _, _, body in calls] == sizes
    assert [seq for _, seq, _, _ in calls] == list(range(17, 17 + len(sizes)))
    assert all(
        run == "run" and kind == "metrics.batch" and body["step"] == 99
        for run, _, kind, body in calls
    )
    assert [point for _, _, _, body in calls for point in body["metrics"]] == points


def test_empty_step_is_invalid():
    with pytest.raises(ValueError, match="at least one metric"):
        demo.send_step("run", 1, 0, [])

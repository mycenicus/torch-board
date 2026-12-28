# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "numpy>=2.5.5",
# ]
# ///
import argparse
import http.client
import json
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from itertools import batched
from uuid import uuid4

API = "http://127.0.0.1:8000"
FRONTEND = "http://127.0.0.1:5173"
MAX_POINTS_PER_REQUEST = 4096


class UnconfirmedTelemetryError(RuntimeError):
    """Telemetry may have committed without a usable acknowledgement."""


def post_json(
    path: str, body: dict[str, object], *, retry_safe: bool = False
) -> dict[str, object]:
    request = urllib.request.Request(
        f"{API}{path}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    attempts = 4 if retry_safe else 1
    for attempt in range(attempts):
        delay = min(0.25 * 2**attempt, 5.0)
        try:
            # Leave room for the server's five-second commit timeout.
            with urllib.request.urlopen(request, timeout=10) as response:
                result = json.loads(response.read())
                if not isinstance(result, dict):
                    raise UnconfirmedTelemetryError("Expected a JSON object")
                if retry_safe and (
                    result.get("status") != "committed"
                    or result.get("message_id") != body.get("message_id")
                ):
                    raise UnconfirmedTelemetryError(
                        "Unexpected telemetry acknowledgement"
                    )
                return result
        except urllib.error.HTTPError as error:
            with error:
                retryable = error.code in (429, 500, 502, 503, 504)
                if not retry_safe or not retryable:
                    detail = error.read().decode(errors="replace")
                    raise RuntimeError(
                        f"{path} returned HTTP {error.code}: {detail}"
                    ) from error
                retry_after = error.headers.get("Retry-After", "")
                if retry_after.isdecimal():
                    delay = min(max(delay, int(retry_after)), 5.0)
                if attempt == attempts - 1:
                    raise UnconfirmedTelemetryError(
                        f"{path} remained unavailable (HTTP {error.code})"
                    ) from error
        except (
            OSError,
            http.client.HTTPException,
            json.JSONDecodeError,
            UnconfirmedTelemetryError,
        ) as error:
            if not retry_safe:
                raise
            if attempt == attempts - 1:
                raise UnconfirmedTelemetryError(
                    f"{path} acknowledgement was lost"
                ) from error
        time.sleep(delay)

    raise RuntimeError("Retry attempts exhausted")


def send_event(
    run_id: str, sequence: int, event_type: str, payload: dict[str, object]
) -> None:
    message_id = str(uuid4())
    envelope: dict[str, object] = {
        "protocol_version": "0.3",
        "message_id": message_id,
        "timestamp": datetime.now(UTC).isoformat(),
        "run_id": run_id,
        "source": {
            "machine_id": "torch-board-demo",
            "hostname": "local",
            "software_version": "demo",
        },
        "sequence": sequence,
        "event_type": event_type,
        "payload": payload,
        "extensions": ({"board.flush": True} if event_type == "metrics.batch" else {}),
    }
    try:
        post_json("/api/v1/telemetry", envelope, retry_safe=True)
    except (UnconfirmedTelemetryError, KeyboardInterrupt) as error:
        # An interrupted or exhausted request must not be followed by completion.
        raise UnconfirmedTelemetryError(
            f"Could not confirm telemetry event {message_id}"
        ) from error


def send_step(
    run_id: str,
    sequence: int,
    step: int,
    metrics: list[dict[str, object]],
) -> int:
    """Return the next unused envelope sequence."""
    if not metrics:
        raise ValueError("A training step must contain at least one metric")

    for chunk in batched(metrics, MAX_POINTS_PER_REQUEST):
        send_event(
            run_id,
            sequence,
            "metrics.batch",
            {"step": step, "metrics": list(chunk)},
        )
        sequence += 1
    return sequence


def mark_run_failed(run_id: str, sequence: int) -> bool:
    """Best-effort terminal status; this must not hide the streaming failure."""
    try:
        send_event(run_id, sequence, "run.status", {"status": "failed"})
    except Exception as error:  # noqa: BLE001 - preserve the original stream failure
        print(f"Could not report failed run status: {error}")
        return False
    return True


def main() -> None:
    import numpy as np

    parser = argparse.ArgumentParser(description="Stream noisy demo training loss.")
    parser.add_argument("--steps", type=int, default=100)
    parser.add_argument("--interval", type=float, default=0.3)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if args.steps < 2 or args.interval < 0:
        parser.error("--steps must be at least 2 and --interval cannot be negative")

    experiment = post_json(
        "/api/v1/experiments",
        {"name": "Live loss demo", "description": "Synthetic noisy loss curve"},
    )
    experiment_id = experiment["id"]

    run = post_json(
        f"/api/v1/experiments/{experiment_id}/runs",
        {"name": f"Demo {datetime.now(UTC).isoformat()}", "model_name": "synthetic"},
    )
    run_id = str(run["id"])

    print(f"Open this run: {FRONTEND}/runs/{run_id}")
    print("Streaming loss values. Press Ctrl+C to stop.")

    rng = np.random.default_rng(args.seed)

    sequence = 1
    try:
        send_event(run_id, 0, "run.status", {"status": "running"})
        for step in range(args.steps):
            trend = 2.0 * np.exp(-step / 28) + 0.12
            noise = rng.normal(loc=0.0, scale=0.025)
            loss = max(0.0, float(trend + noise))

            sequence = send_step(
                run_id, sequence, step, [{"name": "loss", "value": loss}]
            )
            print(f"step={step:03d} loss={loss:.4f}")
            time.sleep(args.interval)

        send_event(run_id, sequence, "run.status", {"status": "completed"})
    except UnconfirmedTelemetryError as error:
        print(f"Demo stopped with unconfirmed telemetry: {error}")
        raise
    except KeyboardInterrupt:
        if mark_run_failed(run_id, sequence):
            print("\nDemo stopped; run marked failed.")
        else:
            print("\nDemo stopped; failed status could not be reported.")
    except Exception:
        mark_run_failed(run_id, sequence)
        raise


if __name__ == "__main__":
    main()

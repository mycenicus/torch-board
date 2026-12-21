# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "numpy>=2.5.5",
# ]
# ///
import argparse
import json
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from uuid import uuid4

import numpy as np

API = "http://127.0.0.1:8000"
FRONTEND = "http://127.0.0.1:5173"


def post_json(path: str, body: dict[str, object]) -> dict[str, object]:
    request = urllib.request.Request(
        f"{API}{path}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace")
        raise RuntimeError(f"{path} returned HTTP {error.code}: {detail}") from error


def send_event(
    run_id: str, sequence: int, event_type: str, payload: dict[str, object]
) -> None:
    response = post_json(
        "/api/v1/telemetry",
        {
            "protocol_version": "0.3",
            "message_id": str(uuid4()),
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
            "extensions": {},
        },
    )
    if response.get("status") != "committed":
        raise RuntimeError("Server did not confirm the telemetry commit")


def mark_run_failed(run_id: str, sequence: int) -> bool:
    """Best-effort terminal status; this must not hide the streaming failure."""
    try:
        send_event(run_id, sequence, "run.status", {"status": "failed"})
    except Exception as error:  # noqa: BLE001 - preserve the original stream failure
        print(f"Could not report failed run status: {error}")
        return False
    return True


def main() -> None:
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

    send_event(run_id, 0, "run.status", {"status": "running"})

    print(f"Open this run: {FRONTEND}/runs/{run_id}")
    print("Streaming loss values. Press Ctrl+C to stop.")

    rng = np.random.default_rng(args.seed)

    try:
        for step in range(args.steps):
            trend = 2.0 * np.exp(-step / 28) + 0.12
            noise = rng.normal(loc=0.0, scale=0.025)
            loss = max(0.0, float(trend + noise))

            send_event(
                run_id,
                step + 1,
                "metrics.batch",
                {
                    "step": step,
                    "metrics": [{"name": "loss", "value": loss}],
                },
            )
            print(f"step={step:03d} loss={loss:.4f}")
            time.sleep(args.interval)

        send_event(run_id, args.steps + 1, "run.status", {"status": "completed"})
    except KeyboardInterrupt:
        if mark_run_failed(run_id, args.steps + 1):
            print("\nDemo stopped; run marked failed.")
        else:
            print("\nDemo stopped; failed status could not be reported.")
    except Exception:
        mark_run_failed(run_id, args.steps + 1)
        raise


if __name__ == "__main__":
    main()

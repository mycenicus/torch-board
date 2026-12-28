"""Benchmark committed telemetry over real HTTP against a local Uvicorn process."""

import argparse
import asyncio
import json
import math
import os
import socket
import subprocess
import sys
from collections import Counter
from collections.abc import Generator
from contextlib import AsyncExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Literal
from uuid import uuid4

import httpx
from sqlalchemy import func, select
from storage import open_database  # pyright: ignore[reportImplicitRelativeImport]
from storage_benchmark import Workload, sqlite_version  # pyright: ignore[reportImplicitRelativeImport]

from board.db.models import IngestionReceipt, MetricFloat
from board.telemetry.protocol import FLUSH_EXTENSION
from board.telemetry.schemas import MAX_METRICS_PER_BATCH

PROJECT_ROOT = Path(__file__).resolve().parents[1]
Endpoint = Literal["telemetry", "metrics"]

# Override only the benchmark subprocess's worker configuration. A zero window
# means batch size one, so every request has its own transaction.
SERVER_CODE = """
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from sqlalchemy import event

from board import main
from board.db.database import engine

port, window_ms, commit_file = sys.argv[1:]
window_ms = int(window_ms)
original_worker = main.TelemetryWorker
original_lifespan = main.app.router.lifespan_context
commits = 0

def worker(**kwargs):
    kwargs["batch_size"] = 1 if window_ms == 0 else 200
    kwargs["flush_interval"] = window_ms / 1000 if window_ms else 0.01
    return original_worker(**kwargs)

@event.listens_for(engine.sync_engine, "commit")
def count_commit(connection):
    global commits
    commits += 1

@asynccontextmanager
async def lifespan(app):
    async with original_lifespan(app):
        yield
    Path(commit_file).write_text(str(commits))

main.TelemetryWorker = worker
main.app.router.lifespan_context = lifespan
uvicorn.run(main.app, host="127.0.0.1", port=int(port),
            access_log=False, log_level="warning")
"""


@contextmanager
def server(directory: Path, window_ms: int) -> Generator[tuple[str, Path]]:
    database = directory / "benchmark.db"
    env = {**os.environ, "DATABASE_URL": f"sqlite+aiosqlite:///{database}"}
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=PROJECT_ROOT,
        env=env,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    with (directory / "server.log").open("w+") as log:
        process = subprocess.Popen(
            [
                sys.executable,
                "-c",
                SERVER_CODE,
                str(port),
                str(window_ms),
                str(directory / "commits.txt"),
            ],
            cwd=PROJECT_ROOT,
            env=env,
            stdout=log,
            stderr=log,
        )
        try:
            yield f"http://127.0.0.1:{port}", database
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise RuntimeError("Benchmark server did not stop gracefully")
            log.seek(0)
            if log_text := log.read():
                print(log_text, file=sys.stderr)


async def wait_until_ready(client: httpx.AsyncClient) -> None:
    async with asyncio.timeout(10):
        while True:
            try:
                response = await client.get("/api/v1/health", timeout=1)
                if response.status_code == 200:
                    return
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.05)


@dataclass
class Measurement:
    elapsed: float
    latencies: list[float]
    errors: Counter[str]

    def percentile(self, fraction: float) -> float:
        if not self.latencies:
            return math.nan
        ordered = sorted(self.latencies)
        return ordered[math.ceil(fraction * len(ordered)) - 1] * 1000


async def measure(
    url: str,
    endpoint: Endpoint,
    concurrency: int,
    seconds: float,
    metric_names: list[str],
    *,
    flush_hint: bool = False,
) -> Measurement:
    samples = len(metric_names)
    async with AsyncExitStack() as stack:
        clients = [
            await stack.enter_async_context(
                httpx.AsyncClient(
                    base_url=url,
                    limits=httpx.Limits(max_connections=1, max_keepalive_connections=1),
                    timeout=10,
                    trust_env=False,
                )
            )
            for _ in range(concurrency)
        ]
        client = clients[0]
        await wait_until_ready(client)
        experiment = await client.post("/api/v1/experiments", json={"name": "bench"})
        experiment.raise_for_status()
        run = await client.post(
            f"/api/v1/experiments/{experiment.json()['id']}/runs",
            json={"name": "bench", "model_name": "bench"},
        )
        run.raise_for_status()
        run_id = run.json()["id"]
        # Establish connections before timing; these requests write nothing.
        warmup = await asyncio.gather(
            *(client.get("/api/v1/telemetry/status") for client in clients)
        )
        for response in warmup:
            response.raise_for_status()

        latencies: list[float] = []
        errors: Counter[str] = Counter()
        step = 0
        path = (
            "/api/v1/telemetry"
            if endpoint == "telemetry"
            else f"/api/v1/runs/{run_id}/metrics"
        )
        expected_status = 200 if endpoint == "telemetry" else 201
        start = perf_counter()
        deadline = start + seconds

        async def produce(client: httpx.AsyncClient) -> None:
            nonlocal step
            while perf_counter() < deadline:
                sequence = step
                step += 1
                request_id = str(uuid4())
                payload: dict[str, object] = {
                    "step": sequence,
                    "metrics": [{"name": name, "value": 1.0} for name in metric_names],
                }
                headers = {}
                body: dict[str, object] = payload
                if endpoint == "telemetry":
                    body = {
                        "protocol_version": "0.3",
                        "message_id": request_id,
                        "timestamp": datetime.now(UTC).isoformat(),
                        "run_id": run_id,
                        "source": {"machine_id": "bench"},
                        "sequence": sequence,
                        "event_type": "metrics.batch",
                        "payload": payload,
                    }
                    if flush_hint:
                        body["extensions"] = {FLUSH_EXTENSION: True}
                else:
                    headers = {"Idempotency-Key": request_id}

                sent = perf_counter()
                try:
                    response = await client.post(path, json=body, headers=headers)
                except httpx.TransportError as exc:
                    errors[type(exc).__name__] += 1
                    continue
                received = perf_counter()
                if response.status_code != expected_status:
                    errors[str(response.status_code)] += 1
                    continue
                result = response.json()
                if (
                    result.get("status") != "committed"
                    or result.get("duplicate") is not False
                ):
                    errors["unexpected acknowledgement"] += 1
                    continue
                if endpoint == "metrics" and result.get("inserted") != samples:
                    errors["wrong inserted count"] += 1
                    continue
                if endpoint == "telemetry" and result.get("message_id") != request_id:
                    errors["wrong message ID"] += 1
                    continue
                latencies.append(received - sent)

        await asyncio.gather(*(produce(client) for client in clients))
        return Measurement(perf_counter() - start, latencies, errors)


async def verify(
    database: Path, result: Measurement, samples: int
) -> tuple[int, int, str]:
    async with open_database(database) as (_, factory):
        async with factory() as session:
            metrics = await session.scalar(
                select(func.count()).select_from(MetricFloat)
            )
            receipts = await session.scalar(
                select(func.count()).select_from(IngestionReceipt)
            )
        version = await sqlite_version(factory)
    assert metrics is not None and receipts is not None
    successful = len(result.latencies)
    if metrics != receipts * samples or receipts < successful:
        raise RuntimeError("Database counts do not match committed acknowledgements")
    if not result.errors and receipts != successful:
        raise RuntimeError("Unexpected extra persisted requests")
    return metrics, receipts, version


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--concurrency", nargs="+", type=int, default=[1, 20, 100, 200, 400]
    )
    parser.add_argument(
        "--window-ms",
        nargs="+",
        type=int,
        default=[10],
        help="Collection windows in milliseconds; 0 disables request batching",
    )
    parser.add_argument("--seconds", type=float, default=3)
    shape = parser.add_mutually_exclusive_group()
    shape.add_argument("--samples", type=int, default=1)
    shape.add_argument(
        "--attention-layers",
        type=int,
        help="Six module-path metrics per attention layer",
    )
    parser.add_argument("--workdir", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path, help="Optional machine-readable summary")
    parser.add_argument(
        "--flush-hint",
        action="store_true",
        help="Send board.flush on telemetry envelopes, retaining the configured worker window. Skip the direct route.",
    )
    args = parser.parse_args()
    if args.flush_hint and 0 in args.window_ms:
        parser.error("Use a positive window to measure the hint with batching enabled")
    if args.attention_layers is not None:
        if not 1 <= args.attention_layers <= MAX_METRICS_PER_BATCH // 6:
            parser.error(f"Use 1–{MAX_METRICS_PER_BATCH // 6} attention layers")
        metric_names = Workload(
            steps=1, layers=args.attention_layers, batch_steps=1
        ).names
    else:
        if not 1 <= args.samples <= MAX_METRICS_PER_BATCH:
            parser.error(f"Use 1–{MAX_METRICS_PER_BATCH} samples per request")
        metric_names = [f"metric_{i}" for i in range(args.samples)]
    samples = len(metric_names)
    if (
        not math.isfinite(args.seconds)
        or args.seconds <= 0
        or any(value <= 0 for value in args.concurrency)
        or any(value < 0 for value in args.window_ms)
        or not 1 <= samples <= MAX_METRICS_PER_BATCH
    ):
        parser.error(
            f"Use positive duration/concurrency, nonnegative windows and 1–{MAX_METRICS_PER_BATCH} samples per request"
        )

    print(
        f"{args.seconds}s per case; {samples} samples/request",
        flush=True,
    )
    print(
        "window ms route       clients     OK  errors   req/s  metrics/s    p50 ms    p95 ms    p99 ms  elapsed s  commits  stored metrics/receipts",
        flush=True,
    )
    args.workdir.mkdir(parents=True, exist_ok=True)
    measurements = []
    version = ""
    endpoints: tuple[Endpoint, ...] = (
        ("telemetry",) if args.flush_hint else ("telemetry", "metrics")
    )
    if args.flush_hint:
        print("Telemetry flush hint enabled", flush=True)
    for window_ms in args.window_ms:
        for concurrency in args.concurrency:
            for endpoint in endpoints:
                with TemporaryDirectory(
                    prefix="torch-board-http-benchmark-", dir=args.workdir.resolve()
                ) as temp:
                    with server(Path(temp), window_ms) as (url, database):
                        result = await measure(
                            url,
                            endpoint,
                            concurrency,
                            args.seconds,
                            metric_names,
                            flush_hint=args.flush_hint,
                        )
                    metrics, receipts, version = await verify(database, result, samples)
                    # The experiment and run creation each commit once; measurements
                    # contain only metric requests, with one transaction per flush.
                    commits = int((Path(temp) / "commits.txt").read_text()) - 2
                    if (
                        (window_ms == 0 or args.flush_hint)
                        and not result.errors
                        and commits != receipts
                    ):
                        raise RuntimeError(
                            "Unbatched requests did not each commit once"
                        )
                    count = len(result.latencies)
                    rate = count / result.elapsed
                    print(
                        f"{window_ms:9} {endpoint:11} {concurrency:7} {count:6} {sum(result.errors.values()):7} "
                        f"{rate:7.1f} {rate * samples:10.1f} "
                        f"{result.percentile(0.50):9.1f} {result.percentile(0.95):9.1f} "
                        f"{result.percentile(0.99):9.1f} {result.elapsed:10.2f} {commits:8}  {metrics}/{receipts}",
                        flush=True,
                    )
                    if result.errors:
                        print(f"  Errors: {dict(result.errors)}", flush=True)
                    measurements.append(
                        {
                            "window_ms": window_ms,
                            "flush_hint": args.flush_hint,
                            "endpoint": endpoint,
                            "concurrency": concurrency,
                            "successful_requests": count,
                            "errors": dict(result.errors),
                            "elapsed_seconds": result.elapsed,
                            "requests_per_second": rate,
                            "metrics_per_second": rate * samples,
                            "p50_ms": result.percentile(0.50),
                            "p95_ms": result.percentile(0.95),
                            "p99_ms": result.percentile(0.99),
                            "commits": commits,
                            "persisted_metrics": metrics,
                            "persisted_receipts": receipts,
                        }
                    )
    if args.output:
        args.output.write_text(
            json.dumps(
                {
                    "sqlite": version,
                    "seconds": args.seconds,
                    "metric_names": metric_names,
                    "results": measurements,
                },
                indent=2,
            )
            + "\n"
        )


if __name__ == "__main__":
    asyncio.run(main())

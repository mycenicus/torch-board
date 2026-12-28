"""Compare transaction grouping through the production telemetry processor."""

from __future__ import annotations

import argparse
import asyncio
import json
from math import ceil
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

from sqlalchemy import event, func, select
from sqlalchemy.engine import Connection
from storage import open_database  # pyright: ignore[reportImplicitRelativeImport]
from storage_benchmark import Report, Workload, sqlite_version  # pyright: ignore[reportImplicitRelativeImport]

from board.db.database import TelemetryBase
from board.db.models import Experiment, IngestionReceipt, MetricFloat, Run
from board.telemetry.processor import MAX_METRICS_PER_FLUSH, process_telemetry_messages
from board.telemetry.protocol import PROTOCOL_VERSION, TelemetryMessage, TelemetrySource
from board.telemetry.schemas import MAX_METRICS_PER_BATCH


async def measure(
    path: Path, batch_size: int, message_count: int, names: list[str]
) -> Report:
    async with open_database(path) as (engine, factory):
        async with engine.begin() as conn:
            await conn.run_sync(TelemetryBase.metadata.create_all)
        async with factory.begin() as session:
            run = Run(
                experiment=Experiment(name="bench"),
                name="bench",
                model_name="attention",
            )
            session.add(run)
        version = await sqlite_version(factory)
        messages = [
            TelemetryMessage(
                protocol_version=PROTOCOL_VERSION,
                message_id=uuid4(),
                run_id=run.id,
                sequence=i,
                source=TelemetrySource(machine_id="bench"),
                event_type="metrics.batch",
                payload={
                    "step": i,
                    "metrics": [{"name": name, "value": 1.0} for name in names],
                },
            )
            for i in range(message_count)
        ]
        commits = 0

        @event.listens_for(engine.sync_engine, "commit")
        def count_commit(_conn: Connection) -> None:
            nonlocal commits
            commits += 1

        start = perf_counter()
        for i in range(0, message_count, batch_size):
            await process_telemetry_messages(messages[i : i + batch_size], factory)
        elapsed = perf_counter() - start
        async with factory() as session:
            observations = await session.scalar(
                select(func.count()).select_from(MetricFloat)
            )
            receipts = await session.scalar(
                select(func.count()).select_from(IngestionReceipt)
            )
        assert observations == message_count * len(names)
        assert receipts == message_count
        assert observations is not None
        max_per_commit = MAX_METRICS_PER_FLUSH // len(names)
        expected_commits = sum(
            ceil(len(messages[i : i + batch_size]) / max_per_commit)
            for i in range(0, message_count, batch_size)
        )
        assert commits == expected_commits
        return {
            "sqlite": version,
            "elapsed_seconds": elapsed,
            "commits": commits,
            "observations": observations,
            "receipts": receipts,
            "points_per_second": observations / elapsed,
        }


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--messages", type=int, default=400)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 200])
    parser.add_argument(
        "--attention-layers", type=int, help="Six metric names per attention layer"
    )
    parser.add_argument("--workdir", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if (
        args.messages < 1
        or args.repeat < 1
        or any(not 1 <= size <= 200 for size in args.batch_sizes)
    ):
        parser.error("Use positive message/repetition counts and batch sizes of 1–200")
    if (
        args.attention_layers is not None
        and not 1 <= args.attention_layers <= MAX_METRICS_PER_BATCH // 6
    ):
        parser.error(f"Use 1–{MAX_METRICS_PER_BATCH // 6} attention layers")
    names = (
        Workload(steps=1, layers=args.attention_layers, batch_steps=1).names
        if args.attention_layers is not None
        else ["loss"]
    )
    args.workdir.mkdir(parents=True, exist_ok=True)
    results = []
    print(
        f"{args.messages} messages, {len(names)} samples/message, {args.repeat} repetitions"
    )
    with TemporaryDirectory(
        prefix="processor-benchmark-", dir=args.workdir
    ) as directory:
        for size in args.batch_sizes:
            runs = []
            for i in range(args.repeat):
                path = Path(directory) / f"{size}-{i}.db"
                result = await measure(path, size, args.messages, names)
                runs.append(result)
                path.unlink()
            results.append({"batch_size": size, "runs": runs})
            timings = ", ".join(f"{run['elapsed_seconds'] * 1000:.1f}" for run in runs)
            print(
                f"SQLite {runs[0]['sqlite']}, batch {size}: {runs[0]['commits']} commits, times {timings} ms, median {median(run['elapsed_seconds'] for run in runs) * 1000:.1f} ms",
                flush=True,
            )
    if args.output:
        args.output.write_text(
            json.dumps(
                {
                    "messages": args.messages,
                    "metric_names": names,
                    "repetitions": args.repeat,
                    "results": results,
                },
                indent=2,
            )
            + "\n"
        )


if __name__ == "__main__":
    asyncio.run(main())

"""Compare transaction grouping using the current telemetry processor."""

import asyncio
import sqlite3
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

from sqlalchemy import event, func, select
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from board.db.database import TelemetryBase, configure_sqlite_engine_runtime
from board.db.models import Experiment, IngestionReceipt, MetricFloat, Run
from board.telemetry.processor import process_telemetry_messages
from board.telemetry.protocol import PROTOCOL_VERSION, TelemetryMessage, TelemetrySource

MESSAGE_COUNT = 400
REPETITIONS = 3


async def measure(path: Path, batch_size: int) -> tuple[float, int]:
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    configure_sqlite_engine_runtime(engine, file_backed=True)
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(TelemetryBase.metadata.create_all)
        async with factory.begin() as session:
            run = Run(
                experiment=Experiment(name="bench"), name="bench", model_name="bench"
            )
            session.add(run)

        messages = [
            TelemetryMessage(
                protocol_version=PROTOCOL_VERSION,
                message_id=uuid4(),
                run_id=run.id,
                sequence=i,
                source=TelemetrySource(machine_id="bench"),
                event_type="metrics.batch",
                payload={"step": i, "metrics": [{"name": "loss", "value": 1.0}]},
            )
            for i in range(MESSAGE_COUNT)
        ]
        commits = 0

        @event.listens_for(engine.sync_engine, "commit")
        def count_commit(_conn: Connection) -> None:
            nonlocal commits
            commits += 1

        start = perf_counter()
        for i in range(0, MESSAGE_COUNT, batch_size):
            await process_telemetry_messages(messages[i : i + batch_size], factory)
        elapsed = perf_counter() - start

        async with factory() as session:
            assert (
                await session.scalar(select(func.count()).select_from(MetricFloat))
                == MESSAGE_COUNT
            )
            assert (
                await session.scalar(select(func.count()).select_from(IngestionReceipt))
                == MESSAGE_COUNT
            )
        assert commits == (MESSAGE_COUNT + batch_size - 1) // batch_size
        return elapsed, commits
    finally:
        await engine.dispose()


async def main() -> None:
    print(
        f"SQLite {sqlite3.sqlite_version}, {MESSAGE_COUNT} messages, {REPETITIONS} repetitions"
    )
    with TemporaryDirectory(prefix="torch-board-benchmark-") as directory:
        medians: list[float] = []
        for size in (1, 200):
            runs = [
                await measure(Path(directory) / f"{size}-{i}.db", size)
                for i in range(REPETITIONS)
            ]
            duration = median(elapsed for elapsed, _ in runs)
            medians.append(duration)
            timings = ", ".join(f"{elapsed * 1000:.1f}" for elapsed, _ in runs)
            print(
                f"Batch {size}: {runs[0][1]} commits, "
                f"times {timings} ms, median {duration * 1000:.1f} ms"
            )
        print(f"Median speedup: {medians[0] / medians[1]:.2f}x")


if __name__ == "__main__":
    asyncio.run(main())

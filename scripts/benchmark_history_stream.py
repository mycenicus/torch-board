"""Measure history access layers on a populated SQLite database.

See --help. Run with Python's -m from the repository root. No ingestion,
database schema setup, HTTP, or chart rendering is included in these timings.
The cached reducer replay intentionally retains the input tuples in memory.
"""

import argparse
import asyncio
import json
from contextlib import aclosing
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import UUID

from sqlalchemy import URL, select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from board.api.history import HistoryRequest
from board.db.database import configure_sqlite_engine_runtime
from board.db.history import (
    history_chunks,
    history_query,
    resolve_history_snapshot,
    stream_reduce_history,
)
from board.db.models import MetricSeries


async def measure(args: argparse.Namespace, session: AsyncSession):
    run_id = UUID(args.run_id)
    keys = list(
        (
            await session.scalars(
                select(MetricSeries.id)
                .where(MetricSeries.run_id == run_id)
                .order_by(MetricSeries.id)
            )
        ).all()
    )
    if len(keys) != args.layers * args.families:
        raise ValueError("Expected layers × families series in this benchmark run")
    groups = [keys[i :: args.families] for i in range(args.families)]
    first = HistoryRequest(series_ids=groups[0], start_step=0, end_step=args.steps - 1)
    cutoff = await resolve_history_snapshot(session, run_id, first)
    if cutoff is None:
        raise ValueError("Unknown benchmark run")
    requests = [
        HistoryRequest(
            series_ids=group, start_step=0, end_step=args.steps - 1, snapshot_id=cutoff
        )
        for group in groups
    ]
    stmts = [history_query(run_id, body, cutoff) for body in requests]
    conn = await session.connection()
    expected = args.steps * len(keys)
    print("snapshot", cutoff, "points", expected, "groups", len(stmts), flush=True)
    size = args.batch_size
    for mode in ["driver", "core", "session", "driver-thread", *args.reduce]:
        count = 0
        samples = []
        for iteration in range(args.repeat + 1):
            count = 0
            t = perf_counter()
            for body, stmt in zip(requests, stmts, strict=True):
                if mode in ("driver", "driver-thread"):
                    async with aclosing(history_chunks(session, stmt, size)) as chunks:
                        async for page in chunks:
                            count += len(page)
                            if mode == "driver-thread":
                                await asyncio.to_thread(len, page)
                elif mode in ("core", "session"):
                    target = conn if mode == "core" else session
                    cursor = await target.stream(stmt.execution_options(yield_per=size))
                    try:
                        async for page in cursor.partitions(size):
                            count += len(page)
                    finally:
                        await cursor.close()
                else:
                    request = HistoryRequest.model_validate(
                        {
                            **body.model_dump(),
                            "resolution": mode,
                            "points_per_series": args.budget,
                        }
                    )
                    columns = await stream_reduce_history(
                        stmt, request, session, batch_size=size
                    )
                    if set(columns) != set(body.series_ids):
                        raise ValueError("The dense fixture must return every series")
                    count += sum(len(col.ids) for col in columns.values())
            elapsed = (perf_counter() - t) * 1000
            if mode not in args.reduce and count != expected:
                raise ValueError(f"Expected {expected} rows; received {count}")
            if iteration:
                samples.append(elapsed)
        print(
            json.dumps(
                {
                    "mode": mode,
                    "batch": size,
                    "median_ms": median(samples),
                    "samples_ms": samples,
                    "output": count,
                }
            ),
            flush=True,
        )

    if not args.reduce:
        return
    from board.db.reducer import Reducer

    for mode in args.reduce:
        request = HistoryRequest.model_validate(
            {**first.model_dump(), "resolution": mode, "points_per_series": args.budget}
        )
        totals = [0.0] * args.repeat
        for stmt in stmts:
            pages = [page async for page in history_chunks(session, stmt, size)]
            for i in range(args.repeat + 1):
                t = perf_counter()
                reducer = Reducer(0, args.steps - 1, request.width, mode)
                for chunk in pages:
                    reducer.feed_chunk(chunk)
                columns = reducer.finish()
                delta = (perf_counter() - t) * 1000
                if i:
                    totals[i - 1] += delta
            del pages
        print(
            json.dumps(
                {
                    "mode": mode + "-cached",
                    "median_ms": median(totals),
                    "samples_ms": totals,
                }
            ),
            flush=True,
        )


async def main():
    parser = argparse.ArgumentParser(
        description="Use a seeded SQLite run with layer-major series IDs. No reduction by default."
    )
    parser.add_argument("database", type=Path)
    parser.add_argument("run_id")
    parser.add_argument("--layers", type=int, default=32)
    parser.add_argument("--families", type=int, default=6)
    parser.add_argument("--steps", type=int, default=10000)
    parser.add_argument("--batch-size", type=int, default=32768)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--budget", type=int, default=200)
    parser.add_argument("--reduce", nargs="+", choices=["m4", "minmax"], default=[])
    args = parser.parse_args()
    if min(args.layers, args.families, args.steps, args.repeat, args.batch_size) < 1:
        parser.error("Counts must be positive")
    path = args.database.resolve(strict=True)
    url = URL.create(
        "sqlite+aiosqlite",
        database=f"file:{path.as_posix()}",
        query={"mode": "ro", "uri": "true"},
    )
    target = create_async_engine(url)
    configure_sqlite_engine_runtime(target, file_backed=True)
    try:
        async with AsyncSession(target) as session:
            await measure(args, session)
    finally:
        await target.dispose()


if __name__ == "__main__":
    asyncio.run(main())

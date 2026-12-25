"""Time one run's 500-point recovery pages while all runs append in step order."""

import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from sqlalchemy import func, select
from storage import BY_CODE, database
from storage_benchmark import (
    Workload,
    analyze,
    check_counts,
    cursor_statement,
    metadata,
    populate,
    quantiles,
    sqlite_version,
)


async def measure(path, code, workload, tail):
    async with database(path, BY_CODE[code], workload.runs) as (factory, storage):
        initial = await populate(factory, storage, workload)
        await analyze(factory)
        stride = len(workload.names) * workload.runs
        async with factory() as session:
            version = await sqlite_version(factory)

            async def page(after):
                start = perf_counter()
                rows = (await session.execute(cursor_statement(storage, after))).all()
                elapsed = perf_counter() - start
                expected = [
                    after
                    + i // len(workload.names) * stride
                    + i % len(workload.names)
                    + 1
                    for i in range(500)
                ]
                assert [row.id for row in rows] == expected
                await session.rollback()
                return elapsed

            await page(0)
            ready = asyncio.Event()

            async def append():
                await ready.wait()
                return await populate(
                    factory, storage, workload, workload.steps, workload.steps + tail
                )

            task = asyncio.create_task(append())
            samples = {"backlog": [], "near_head": []}
            heads = set()
            ready.set()
            while not task.done():
                head = await session.scalar(select(func.max(storage.metric.c.id)))
                assert head
                head -= head % stride
                heads.add(head)
                await session.rollback()
                for key, after in (("backlog", 0), ("near_head", head - 3 * stride)):
                    latency = await page(after)
                    if not task.done():
                        samples[key].append(latency)
            writer = await task
        await check_counts(
            factory,
            storage,
            initial["observations"] + writer["observations"],
            initial["receipts"] + writer["receipts"],
        )
        assert len(heads) > 1 and all(samples.values())
        return {
            "schema": storage.candidate.describe(),
            "initial": initial,
            "writer": writer,
            "observed_heads": len(heads),
            "reads": {k: quantiles(v) for k, v in samples.items()},
            "metadata": metadata(workload, version),
        }


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", nargs="+", type=int, default=[1, 4, 16, 64])
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--tail", type=int, default=128)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.steps < 16 or args.tail < 32 or min(args.runs) < 1 or max(args.runs) > 128:
        parser.error("Need 16 initial steps, 32 tail steps and 1–128 runs")
    results = []
    with TemporaryDirectory() as tmp:
        for runs in args.runs:
            workload = Workload(steps=args.steps, runs=runs, batch_steps=16)
            for code in ("B4", "D2"):
                path = Path(tmp) / f"{runs}-{code}.db"
                result = await measure(path, code, workload, args.tail)
                results.append(result)
                print(runs, code, result["reads"], flush=True)
                args.output.write_text(
                    json.dumps({"tail": args.tail, "results": results}, indent=2) + "\n"
                )
                path.unlink()


if __name__ == "__main__":
    asyncio.run(main())

"""Combined production-writer, history and optional legacy API benchmark."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from benchmark_history_reads import history_reads  # pyright: ignore[reportImplicitRelativeImport]
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from storage import CANDIDATES, RUN_UUIDS, candidate_matrix, database  # pyright: ignore[reportImplicitRelativeImport]
from storage_benchmark import (  # pyright: ignore[reportImplicitRelativeImport]
    Report,
    Workload,
    analyze,
    catalog_and_cursor,
    check_counts,
    concurrent_reads,
    database_stats,
    metadata,
    populate,
    quantiles,
    sqlite_version,
)

from board.api.schemas import MetricFloatResponse


async def legacy_api(factory: async_sessionmaker[AsyncSession], repeats: int) -> Report:
    """Call the existing route handler with its normal injected session."""
    from pydantic import TypeAdapter

    from board.main import get_run_metrics

    adapter = TypeAdapter(list[MetricFloatResponse])
    reads, encodes = [], []
    result = {}
    for name, after_id in [("legacy_full", None), ("legacy_cursor", 0)]:
        reads.clear()
        encodes.clear()
        rows = []
        encoded = b""
        for iteration in range(repeats + 1):
            async with factory() as session:
                start = perf_counter()
                rows = await get_run_metrics(
                    RUN_UUIDS[0], session, after_id=after_id, limit=500
                )
                read = perf_counter() - start
                start = perf_counter()
                encoded = adapter.dump_json(
                    adapter.validate_python(rows, from_attributes=True)
                )
                encode = perf_counter() - start
            if iteration:
                reads.append(read)
                encodes.append(encode)
        result[name] = {
            "query": quantiles(reads),
            "validation_and_encoding": quantiles(encodes),
            "rows": len(rows),
            "response_bytes": len(encoded),
        }
    return result


async def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=candidate_matrix(),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--list-candidates",
        action="store_true",
        help="Display all schema and index configurations and exit",
    )
    parser.add_argument("--steps", type=int, default=100)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--mixed", action="store_true")
    parser.add_argument("--batch-steps", type=int, default=51)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--read-repeat", type=int, default=3)
    parser.add_argument("--series-counts", type=int, nargs="+", default=[1, 32])
    parser.add_argument("--target", type=int, default=500)
    parser.add_argument("--reduction", action="store_true")
    parser.add_argument("--legacy-api", action="store_true")
    parser.add_argument("--tail-steps", type=int, default=0)
    parser.add_argument(
        "--candidates",
        nargs="+",
        choices=[c.code for c in CANDIDATES],
        default=[
            "A0",
            "A2",
            "B3",
            "B4",
            "D1",
        ],
    )
    parser.add_argument("--workdir", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.list_candidates:
        print(candidate_matrix())
        return
    workload = Workload(
        steps=args.steps, runs=args.runs, mixed=args.mixed, batch_steps=args.batch_steps
    )
    if (
        args.repeat < 1
        or args.read_repeat < 1
        or args.target < 4
        or args.tail_steps < 0
        or any(not 1 <= n <= workload.series_count for n in args.series_counts)
    ):
        parser.error("Invalid repetitions, targets, series counts or tail steps")
    args.workdir.mkdir(parents=True, exist_ok=True)
    results = []
    version = ""
    with TemporaryDirectory(
        prefix="application-metrics-", dir=args.workdir
    ) as directory:
        for name in args.candidates:
            candidate = next(c for c in CANDIDATES if c.code == name)
            for repetition in range(args.repeat):
                path = Path(directory) / f"{name}-{repetition}.db"
                async with database(path, candidate, workload.runs) as (
                    factory,
                    storage,
                ):
                    version = await sqlite_version(factory)
                    insertion = await populate(factory, storage, workload)
                    await check_counts(
                        factory,
                        storage,
                        insertion["observations"],
                        insertion["receipts"],
                    )
                    await analyze(factory)
                    histories = await history_reads(
                        factory,
                        storage,
                        workload,
                        counts=args.series_counts,
                        targets=[args.target] if args.reduction else [],
                        repeats=args.read_repeat,
                        raw_rows=False,
                        methods=("m4",),
                    )
                    reads = {
                        f"{row['series']}-{row['method']}": row for row in histories
                    }
                    reads.update(
                        await catalog_and_cursor(factory, storage, args.read_repeat)
                    )
                    if args.legacy_api and storage.series is None:
                        reads.update(await legacy_api(factory, args.read_repeat))
                    size = await database_stats(factory, path)
                    result = {
                        "candidate": name,
                        "schema": candidate.describe(),
                        "repetition": repetition + 1,
                        "insert": insertion,
                        "reads": reads,
                        "size": size,
                    }
                    if args.tail_steps:
                        concurrent = await concurrent_reads(
                            factory, storage, workload, args.tail_steps
                        )
                        await check_counts(
                            factory,
                            storage,
                            insertion["observations"]
                            + concurrent["writer"]["observations"],
                            insertion["receipts"] + concurrent["writer"]["receipts"],
                        )
                        result["concurrent"] = concurrent
                    results.append(result)
                    print(
                        f"{candidate.label} #{repetition + 1}: {insertion['points_per_second']:.0f} points/s, {size['database_bytes'] / 2**20:.1f} MiB",
                        flush=True,
                    )
                    for row in histories:
                        print(
                            f"  {row['series']}-{row['method']}: {row['query_and_transform']['p50_ms']:.1f} ms, {row['response_bytes']} bytes",
                            flush=True,
                        )
                path.unlink()
    if args.output:
        args.output.write_text(
            json.dumps(
                {
                    "metadata": metadata(workload, version),
                    "target": args.target,
                    "read_repeat": args.read_repeat,
                    "results": results,
                },
                indent=2,
            )
            + "\n"
        )


if __name__ == "__main__":
    asyncio.run(main())

"""Compare columnar history and reduction methods through SQLAlchemy."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import cast

from algorithms import Aggregation, Method, Row, bucket_width  # pyright: ignore[reportImplicitRelativeImport]
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from storage import CANDIDATES, Storage, candidate_matrix, database  # pyright: ignore[reportImplicitRelativeImport]
from storage_benchmark import (  # pyright: ignore[reportImplicitRelativeImport]
    Report,
    Workload,
    analyze,
    check_counts,
    database_stats,
    encode_response,
    history_keys,
    history_statement,
    metadata,
    populate,
    quantiles,
    sqlite_version,
)


async def history_reads(
    factory: async_sessionmaker[AsyncSession],
    storage: Storage,
    workload: Workload,
    *,
    counts: list[int],
    targets: list[int],
    repeats: int,
    zoom: bool = False,
    grouped: bool = True,
    raw_rows: bool = True,
    methods: tuple[Method, ...] = ("minmax", "m4"),
) -> list[Report]:
    aggregation = Aggregation()
    results = []
    ranges = [("full", 0, workload.steps - 1)]
    if zoom:
        ranges.append(
            (
                "zoom",
                workload.steps // 2,
                min(workload.steps - 1, workload.steps // 2 + 999),
            )
        )
    for count in counts:
        names = (
            workload.names[:: workload.metrics_per_layer][:count]
            if count <= workload.layers
            else workload.names[:count]
        )
        async with factory() as session:
            keys = await history_keys(session, storage, names)
            watermark = await session.scalar(select(func.max(storage.metric.c.id)))
            assert watermark is not None
            for range_name, start, end in ranges:
                statement = history_statement(storage, keys, start, end, watermark)
                for shape in (
                    ("raw-rows", "raw-columns") if raw_rows else ("raw-columns",)
                ):
                    timings, encodes = [], []
                    points = []
                    response = b""
                    for iteration in range(repeats + 1):
                        tick = perf_counter()
                        points = [
                            cast(Row, tuple(row))
                            for row in await session.execute(statement)
                        ]
                        elapsed = perf_counter() - tick
                        tick = perf_counter()
                        if shape == "raw-rows":
                            response = json.dumps(
                                [
                                    dict(
                                        zip(
                                            (
                                                "series",
                                                "step",
                                                "id",
                                                "value",
                                                "nonfinite",
                                            ),
                                            point,
                                            strict=True,
                                        )
                                    )
                                    for point in points
                                ],
                                separators=(",", ":"),
                                allow_nan=False,
                            ).encode()
                        else:
                            response = encode_response(points, [])
                        encode = perf_counter() - tick
                        if iteration:
                            timings.append(elapsed)
                            encodes.append(encode)
                    results.append(
                        {
                            "series": count,
                            "range": range_name,
                            "target": None,
                            "method": shape,
                            "query_and_transform": quantiles(timings),
                            "encoding": quantiles(encodes),
                            "rows": len(points),
                            "annotation_buckets": 0,
                            "response_bytes": len(response),
                        }
                    )
                points, response = [], b""
                for target in targets:
                    for method in methods:
                        width = bucket_width(start, end, target, method)
                        reducers = [
                            ("python", aggregation.reduce_python),
                            ("sqlite", aggregation.reduce_sql_minmax_m4),
                        ]
                        if grouped:
                            reducers.append(("grouped", aggregation.reduce_sql_grouped))
                        expected = None
                        for name, reducer in reducers:
                            timings, encodes = [], []
                            points, annotations = [], []
                            response = b""
                            for iteration in range(repeats + 1):
                                tick = perf_counter()
                                points, annotations = await reducer(
                                    session, statement, start, width, method
                                )
                                elapsed = perf_counter() - tick
                                if expected is None or name == "python":
                                    expected = (points, annotations)
                                else:
                                    assert (points, annotations) == expected, (
                                        count,
                                        range_name,
                                        target,
                                        method,
                                        name,
                                    )
                                assert len(points) <= count * target
                                tick = perf_counter()
                                response = encode_response(points, annotations)
                                encode = perf_counter() - tick
                                if iteration:
                                    timings.append(elapsed)
                                    encodes.append(encode)
                            results.append(
                                {
                                    "series": count,
                                    "range": range_name,
                                    "target": target,
                                    "method": f"{name}-{method}",
                                    "query_and_transform": quantiles(timings),
                                    "encoding": quantiles(encodes),
                                    "rows": len(points),
                                    "annotation_buckets": len(annotations),
                                    "response_bytes": len(response),
                                }
                            )
    return results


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
    parser.add_argument("--layers", type=int, default=32)
    parser.add_argument("--metrics-per-layer", type=int, default=6)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--batch-steps", type=int, default=51)
    parser.add_argument("--mixed", action="store_true")
    parser.add_argument(
        "--candidate", default="B3", choices=[c.code for c in CANDIDATES]
    )
    parser.add_argument(
        "--targets", type=int, nargs="+", default=[500, 1000, 2000, 4000]
    )
    parser.add_argument("--series-counts", type=int, nargs="+", default=[1, 32])
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--zoom", action="store_true")
    parser.add_argument("--sqlite-grouped", action="store_true")
    parser.add_argument("--workdir", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.list_candidates:
        print(candidate_matrix())
        return
    workload = Workload(
        args.steps,
        args.layers,
        args.metrics_per_layer,
        args.seed,
        args.runs,
        args.mixed,
        args.batch_steps,
    )
    if (
        args.repeat < 1
        or any(target < 4 for target in args.targets)
        or any(not 1 <= count <= workload.series_count for count in args.series_counts)
    ):
        parser.error(
            "Positive repetitions, targets >=4 and valid series counts required"
        )
    candidate = next(c for c in CANDIDATES if c.code == args.candidate)
    print(candidate.label, flush=True)
    args.workdir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="metric-history-", dir=args.workdir) as directory:
        path = Path(directory) / "history.db"
        async with database(path, candidate, workload.runs) as (factory, storage):
            version = await sqlite_version(factory)
            insertion = await populate(factory, storage, workload)
            await check_counts(
                factory, storage, insertion["observations"], insertion["receipts"]
            )
            await analyze(factory)
            results = await history_reads(
                factory,
                storage,
                workload,
                counts=args.series_counts,
                targets=args.targets,
                repeats=args.repeat,
                zoom=args.zoom,
                grouped=args.sqlite_grouped,
            )
            for result in results:
                print(
                    f"{result['series']} series {result['range']} target={result['target']} {result['method']}: {result['query_and_transform']['p50_ms']:.1f} ms, {result['rows']} points, {result['response_bytes']} B",
                    flush=True,
                )
            report = {
                "metadata": metadata(workload, version),
                "candidate": candidate.code,
                "schema": candidate.describe(),
                "size": await database_stats(factory, path),
                "insert": insertion,
                "repetitions": args.repeat,
                "results": results,
            }
    if args.output:
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())

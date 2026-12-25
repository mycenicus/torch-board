"""Compare metric schemas and indexes through the application's SQLAlchemy writer."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from storage import CANDIDATES, candidate_matrix, database  # pyright: ignore[reportImplicitRelativeImport]
from storage_benchmark import (  # pyright: ignore[reportImplicitRelativeImport]
    Workload,
    analyze,
    check_counts,
    concurrent_reads,
    database_stats,
    metadata,
    populate,
    sqlite_version,
    storage_reads,
)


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
    parser.add_argument("--runs", type=int, default=2)
    parser.add_argument("--batch-steps", type=int, default=51)
    parser.add_argument("--mixed", action="store_true")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--read-repeat", type=int, default=5)
    parser.add_argument(
        "--candidates",
        nargs="+",
        choices=[c.code for c in CANDIDATES],
        default=[c.code for c in CANDIDATES],
    )
    parser.add_argument("--tail-steps", type=int, default=0)
    parser.add_argument("--fresh-read", action="store_true")
    parser.add_argument("--workdir", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.list_candidates:
        print(candidate_matrix())
        return
    if args.repeat < 1 or args.read_repeat < 1 or args.tail_steps < 0:
        parser.error("Positive repetitions and nonnegative tail required")
    workload = Workload(
        args.steps,
        args.layers,
        args.metrics_per_layer,
        args.seed,
        args.runs,
        args.mixed,
        args.batch_steps,
    )
    args.workdir.mkdir(parents=True, exist_ok=True)
    results = []
    version = ""
    with TemporaryDirectory(prefix="metric-storage-", dir=args.workdir) as directory:
        for name in args.candidates:
            candidate = next(c for c in CANDIDATES if c.code == name)
            for repetition in range(args.repeat):
                path = Path(directory) / f"{candidate.code}-{repetition}.db"
                async with database(path, candidate, workload.runs) as (
                    factory,
                    storage,
                ):
                    version = await sqlite_version(factory)
                    write = await populate(factory, storage, workload)
                    await check_counts(
                        factory, storage, write["observations"], write["receipts"]
                    )
                    await analyze(factory)
                    size = await database_stats(factory, path)
                    reads = await storage_reads(
                        factory,
                        storage,
                        workload,
                        args.read_repeat,
                        path if args.fresh_read else None,
                    )
                    result = {
                        "candidate": candidate.code,
                        "schema": candidate.describe(),
                        "repetition": repetition + 1,
                        "insert": write,
                        "size": size,
                        "reads": reads,
                    }
                    if args.tail_steps:
                        concurrent = await concurrent_reads(
                            factory, storage, workload, args.tail_steps
                        )
                        await check_counts(
                            factory,
                            storage,
                            write["observations"]
                            + concurrent["writer"]["observations"],
                            write["receipts"] + concurrent["writer"]["receipts"],
                        )
                        result["concurrent"] = concurrent
                    results.append(result)
                    print(
                        f"{candidate.label} #{repetition + 1}: {write['points_per_second']:.0f} points/s, {size['database_bytes'] / 2**20:.1f} MiB, family {reads['family_full']['latency']['p50_ms']:.1f} ms",
                        flush=True,
                    )
                path.unlink()
    report = {
        "metadata": metadata(workload, version),
        "read_repetitions": args.read_repeat,
        "tail_steps": args.tail_steps,
        "results": results,
    }
    if args.output:
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())

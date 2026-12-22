"""
Implement POST idempotency using idempotency receipts, which are tied to a run
with unique payload hash.

1. Filter valid `run_id`s (`missing_run`)
2. `INSERT ... ON CONFLICT DO NOTHING RETURNING` captures new keys and acquires SQLite's write lock.
3. Fetch stored `payload_hash` for conflicting keys to detect payload mismatches (`conflict`).
4. Map outcomes in input order: `missing_run` | `run_closed` | `conflict` | `committed` (first claim) | `duplicate`.
"""

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, cast
from uuid import UUID

from sqlalchemy import Table, delete, select, tuple_
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.ext.asyncio import AsyncSession

from board.db.models import IngestionReceipt, Run

RECEIPTS = cast(Table, IngestionReceipt.__table__)
RUNS = cast(Table, Run.__table__)


TelemetryReceiptOutcome = Literal[
    "committed", "duplicate", "conflict", "missing_run", "run_closed"
]
TelemetryReceiptKey = tuple[UUID, str, UUID]


@dataclass(frozen=True, slots=True)
class TelemetryReceipt:
    run_id: UUID
    scope: str
    request_id: UUID
    payload_hash: str

    @property
    def key(self) -> TelemetryReceiptKey:
        return self.run_id, self.scope, self.request_id


def make_receipt(
    run_id: UUID, scope: str, request_id: UUID, data: object
) -> TelemetryReceipt:
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=True)
    return TelemetryReceipt(
        run_id, scope, request_id, hashlib.sha256(encoded.encode()).hexdigest()
    )


async def claim_receipts(
    session: AsyncSession,
    receipts: Sequence[TelemetryReceipt],
    *,
    require_open_run: bool = False,
) -> list[TelemetryReceiptOutcome]:
    """
    Atomically claim unique batch receipts in SQLite without committing (caller commits payloads + receipts together).

    """
    existing_runs = set(
        await session.scalars(
            select(RUNS.c.id).where(RUNS.c.id.in_({item.run_id for item in receipts}))
        )
    )

    first: dict[TelemetryReceiptKey, TelemetryReceipt] = {}

    for item in receipts:
        if item.run_id in existing_runs:
            first.setdefault(item.key, item)

    if not first:
        return ["missing_run"] * len(receipts)

    columns = (
        RECEIPTS.c.run_id,
        RECEIPTS.c.scope,
        RECEIPTS.c.request_id,
    )

    stmt = insert(RECEIPTS).on_conflict_do_nothing(index_elements=list(columns))
    result = await session.execute(
        stmt.returning(*columns),
        [
            {
                "run_id": receipt.run_id,
                "scope": receipt.scope,
                "request_id": receipt.request_id,
                "payload_hash": receipt.payload_hash,
            }
            for receipt in first.values()
        ],
    )

    claimed: set[TelemetryReceiptKey] = {(row[0], row[1], row[2]) for row in result}

    rejected: set[TelemetryReceiptKey] = set()
    if require_open_run and claimed:
        # The insert holds SQLite's write lock. Inspect status after acquiring
        # that lock so a concurrent terminal transition cannot race this check.
        closed_runs = set(
            await session.scalars(
                select(RUNS.c.id).where(
                    RUNS.c.id.in_({key[0] for key in claimed}),
                    RUNS.c.status.in_(("completed", "failed")),
                )
            )
        )
        rejected = {key for key in claimed if key[0] in closed_runs}
        if rejected:
            await session.execute(
                delete(RECEIPTS).where(tuple_(*columns).in_(list(rejected)))
            )
            claimed.difference_update(rejected)

    hashes = {key: first[key].payload_hash for key in claimed}

    prior = first.keys() - claimed - rejected

    if prior:
        existing = await session.execute(
            select(*columns, RECEIPTS.c.payload_hash).where(
                tuple_(*columns).in_(list(prior))
            )
        )

        hashes.update({(row[0], row[1], row[2]): row[3] for row in existing})

    outcomes: list[TelemetryReceiptOutcome] = []

    for item in receipts:
        if item.run_id not in existing_runs:
            outcomes.append("missing_run")
        elif item.key in rejected:
            outcomes.append("run_closed")
        elif hashes[item.key] != item.payload_hash:
            outcomes.append("conflict")
        elif item.key in claimed:
            claimed.remove(item.key)
            outcomes.append("committed")
        else:
            outcomes.append("duplicate")

    return outcomes

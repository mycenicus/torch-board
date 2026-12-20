import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, cast
from uuid import UUID

from sqlalchemy import Table, select, tuple_
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.ext.asyncio import AsyncSession

from board.db.models import IngestionReceipt, Run

RECEIPTS = cast(Table, IngestionReceipt.__table__)
RUNS = cast(Table, Run.__table__)


TelemetryReceiptOutcome = Literal["committed", "duplicate", "conflict", "missing_run"]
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
    session: AsyncSession, receipts: Sequence[TelemetryReceipt]
) -> list[TelemetryReceiptOutcome]:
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

    hashes = {key: first[key].payload_hash for key in claimed}

    prior = first.keys() - claimed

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
        elif hashes[item.key] != item.payload_hash:
            outcomes.append("conflict")
        elif item.key in claimed:
            claimed.remove(item.key)
            outcomes.append("committed")
        else:
            outcomes.append("duplicate")

    return outcomes

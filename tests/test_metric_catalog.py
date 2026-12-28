from datetime import UTC, datetime
from uuid import uuid4

from board.api.schemas import MetricFloatResponse
from board.db.catalog import CatalogBatch


def test_catalog_tie_uses_id_even_if_results_arrive_reversed():
    batch = CatalogBatch()
    run_id = uuid4()

    for point_id, value in [(8, 0.8), (7, 0.7)]:
        batch.add(
            1,
            MetricFloatResponse(
                id=point_id,
                run_id=run_id,
                name="loss",
                step=100,
                value=value,
                nonfinite=0,
                recorded_at=datetime.now(UTC),
            ),
        )

    entry = batch.entries[1]
    assert entry["point_count"] == 2
    assert entry["latest_id"] == 8
    assert entry["latest_value"] == 0.8

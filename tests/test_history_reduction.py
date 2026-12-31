import importlib.util
from array import array
from pathlib import Path
from random import Random

import pytest
from pydantic import ValidationError

from board.api.history import MAX_SAFE, HistoryRequest, ReducedSeries
from board.db.history_types import HistoryRow
from board.db.reducer import Reducer

spec = importlib.util.spec_from_file_location(
    "history_oracle", Path(__file__).resolve().parents[1] / "scripts/algorithms.py"
)
assert spec is not None and spec.loader is not None
oracle = importlib.util.module_from_spec(spec)
spec.loader.exec_module(oracle)


@pytest.mark.parametrize(
    "changes",
    [
        {"resolution": "m4"},
        {"resolution": "minmax"},
        {"resolution": "mean", "points_per_series": 100},
        {"points_per_series": 32},
        {"resolution": "m4", "points_per_series": True},
        {"resolution": "m4", "points_per_series": 3},
        {"resolution": "minmax", "points_per_series": 1},
        {"resolution": "m4", "points_per_series": 2049},
        {
            "resolution": "m4",
            "series_ids": list(range(1, 33)),
            "points_per_series": 1025,
        },
        {"resolution": "m4", "end_step": MAX_SAFE, "points_per_series": 4},
    ],
)
def test_invalid_budget(changes):
    body = {"series_ids": [1], "start_step": 0, "end_step": 10}
    with pytest.raises(ValidationError):
        HistoryRequest.model_validate({**body, **changes})


def test_numeric_columns_validate_and_serialize():
    x, y = array("d", [0.0]), array("d", [0.5])
    col = ReducedSeries(
        series_id=2, steps=x, values=y, ids=[5], break_before=[False], anomalies=[]
    )
    assert col.steps is x and col.values is y
    assert col.model_dump(mode="json")["values"] == [0.5]
    for bad in ({"ids": []}, {"break_before": []}, {"steps": array("f", [0.0])}):
        with pytest.raises(ValidationError):
            ReducedSeries.model_validate({**col.model_dump(), **bad})


@pytest.mark.parametrize("method", ["minmax", "m4"])
@pytest.mark.parametrize("budget", [4, 7, 8, 20, 200, 1024])
def test_projection_matches_reference(method, budget):
    rng = Random(42)
    rows = []
    for sid in (2, 5):
        for step in range(11, 1201, 3):
            for _ in range(rng.randint(1, 3)):
                kind = rng.choice([0, 0, 0, 0, 1, 2, 3])
                rows.append(
                    (
                        sid,
                        step,
                        len(rows) + 1,
                        None if kind else float(rng.randint(-10, 10)),
                        kind,
                    )
                )

    width = oracle.bucket_width(11, 1200, budget, method)
    selected, markers = oracle.Aggregation().python_minmax_m4(rows, 11, width, method)
    for size in (1, 17, len(rows)):
        reducer = Reducer(11, 1200, width, method)
        for i in range(0, len(rows), size):
            reducer.feed_chunk(rows[i : i + size])
        result = reducer.finish()
        assert list(result) == [2, 5]
        for key, col in result.items():
            assert col.series_id == key
            assert list(zip(col.steps, col.ids, col.values, strict=True)) == [
                row[1:4] for row in selected if row[0] == key
            ]
            assert [
                (a.bucket, a.kind, a.count, a.first_step, a.last_step)
                for a in col.anomalies
            ] == [a[1:] for a in markers if a[0] == key]
            assert len(col.ids) <= budget
            assert len(col.anomalies) <= 3 * (budget // (4 if method == "m4" else 2))
            assert len(col.break_before) == len(col.ids)


def test_empty_and_final_observation():
    r = Reducer(0, 9, 10, "m4")
    r.feed_chunk([])
    assert r.finish() == {}
    r = Reducer(0, 9, 10, "m4")
    r.feed_chunk([(2, 0, 9, 8.0, 0)])
    r.feed_chunk([(2, 0, 10, -4.0, 0)])
    col = r.finish()[2]
    assert list(col.steps) == [0]
    assert list(col.values) == [-4.0]
    assert col.ids == [10]
    assert col.break_before == [False]


@pytest.mark.parametrize("method,expected", [("m4", [0, 1, 3, 5]), ("minmax", [1, 3])])
def test_max_precedes_min_and_earliest_tie_wins(method, expected):
    r = Reducer(0, 10, 10, method)
    r.feed_chunk(
        [
            (1, i, i + 1, value, 0)
            for i, value in enumerate([2.0, 8.0, 8.0, -1.0, -1.0, 3.0])
        ]
    )
    col = r.finish()[1]
    assert list(col.steps) == expected
    assert col.ids == [i + 1 for i in expected]


@pytest.mark.parametrize("method", ["m4", "minmax"])
def test_gaps_cross_empty_and_nonfinite_buckets(method):
    r = Reducer(10, 20, 2, method)
    rows: list[HistoryRow] = [
        (1, 10, 1, 1.0, 0),
        (1, 11, 2, None, 1),
        (1, 12, 3, None, 2),
        (1, 13, 4, None, 3),
        (1, 19, 5, 5.0, 0),
        (1, 20, 6, 3.0, 0),
        (2, 10, 7, None, 3),
        (3, 12, 8, 0.0, 0),
    ]
    for row in rows:
        r.feed_chunk([row])
    cols = r.finish()
    assert list(cols[1].steps) == [10, 19, 20]
    assert cols[1].break_before == [False, True, False]
    assert [(a.bucket, a.kind) for a in cols[1].anomalies] == [(0, 1), (1, 2), (1, 3)]
    assert not cols[2].ids and cols[2].anomalies[0].kind == 3
    assert cols[3].break_before == [False] and cols[3].ids == [8]


def test_summarized_gap_is_conservative():
    r = Reducer(0, 11, 12, "m4")
    for i, value in enumerate([2.0, None, -3.0, 4.0, None, 1.0]):
        r.feed_chunk([(3, i, i + 1, value, 1 if value is None else 0)])
    col = r.finish()[3]
    assert list(col.steps) == [0, 2, 3, 5]
    assert col.break_before == [False, True, True, True]
    assert [(a.kind, a.first_step, a.last_step, a.count) for a in col.anomalies] == [
        (1, 1, 4, 2)
    ]


@pytest.mark.parametrize("method,size", [("m4", 7), ("minmax", 5)])
def test_maximum_response_counts(method, size):
    buckets = 1024 // (4 if method == "m4" else 2)
    body = HistoryRequest(
        series_ids=list(range(1, 33)),
        start_step=5,
        end_step=5 + buckets * size - 1,
        resolution=method,
        points_per_series=1024,
    )
    assert body.width == size
    reducer = Reducer(5, body.end_step, body.width, method)
    points = [(2.0, 0), (None, 1), (-1.0, 0), (None, 2), (4.0, 0), (None, 3), (1.0, 0)]
    if method == "minmax":
        points = [(2.0, 0), (None, 1), (-1.0, 0), (None, 2), (None, 3)]
    for key in body.series_ids:
        rows = []
        for i in range(buckets):
            for offset, (value, kind) in enumerate(points[:size]):
                step = 5 + i * size + offset
                rows.append((key, step, key * 10000 + step, value, kind))
        reducer.feed_chunk(rows)
    series = reducer.finish()
    assert sum(len(c.steps) for c in series.values()) == 32768
    assert sum(len(c.anomalies) for c in series.values()) == 32 * 3 * buckets


@pytest.mark.parametrize("method", ["m4", "minmax"])
def test_every_split_preserves_pending_ids_gaps_and_series_ownership(method):
    # ID order is local to a step, and an empty fetch must not flush a correction.
    rows: list[HistoryRow] = [
        (2, 10, 4, 9.0, 0),
        (2, 10, 50, 2.0, 0),
        (2, 11, 3, None, 1),
        (2, 12, 8, 8.0, 0),
        (2, 12, 15, 4.0, 0),
        (2, 13, 2, None, 3),
        (3, 10, 1, 7.0, 0),
        (3, 11, 6, 1.0, 0),
        (3, 11, 60, 3.0, 0),
        (4, 10, 7, None, 2),
    ]
    for split in range(len(rows) + 1):
        reducer = Reducer(10, 13, 4, method)
        reducer.feed_chunk(rows[:split])
        reducer.feed_chunk([])
        reducer.feed_chunk(rows[split:])
        result = reducer.finish()
        assert list(result) == [2, 3, 4]
        assert result[2].ids == [50, 15]
        assert list(result[2].values) == [2.0, 4.0]
        assert result[2].break_before == [False, True]
        assert [(a.kind, a.first_step) for a in result[2].anomalies] == [
            (1, 11),
            (3, 13),
        ]
        assert result[3].ids == [1, 60]
        assert result[3].break_before == [False, False]
        assert not result[3].anomalies
        assert result[4].ids == [] and result[4].anomalies[0].kind == 2
        assert reducer.finish().keys() == result.keys()


@pytest.mark.parametrize("method", ["m4", "minmax"])
def test_first_step_zero_and_extrema_reset_after_series_change(method):
    r = Reducer(0, 5, 3, method)
    r.feed_chunk([(7, 0, 20, 1.0, 0), (7, 2, 40, 2.0, 0), (7, 3, 50, None, 1)])
    r.feed_chunk([(8, 0, 11, -2.0, 0), (8, 1, 12, -3.0, 0), (8, 5, 90, 9.0, 0)])
    result = r.finish()
    assert result[7].ids == [20, 40]
    assert result[8].ids == [11, 12, 90]
    assert result[8].break_before == [False, False, False]
    assert result[7].ids is not result[8].ids
    assert result[7].steps is not result[8].steps

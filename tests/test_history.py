import pytest
from pydantic import ValidationError

from board.api.history import HistoryRequest


@pytest.mark.parametrize(
    "changes",
    [
        {"series_ids": []},
        {"series_ids": [1, 1]},
        {"series_ids": list(range(1, 34))},
        {"series_ids": [True]},
        {"series_ids": [0]},
        {"series_ids": [2**53]},
        {"start_step": 11},
        {"start_step": -1},
        {"end_step": 2**53},
        {"snapshot_id": -1},
        {"snapshot_id": 2**53},
        {"end_step": "10"},
        {"extra": 0},
    ],
)
def test_bad_window(changes: dict[str, object]):
    body = {"series_ids": [1], "start_step": 0, "end_step": 10}
    with pytest.raises(ValidationError):
        HistoryRequest.model_validate({**body, **changes})


def test_inclusive_limits():
    request = HistoryRequest(
        series_ids=list(range(1, 33)),
        start_step=2**53 - 1,
        end_step=2**53 - 1,
        snapshot_id=0,
    )
    assert len(request.series_ids) == 32

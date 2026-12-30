from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import Field, model_validator

from board.telemetry.protocol import StrictModel

MAX_SAFE = 2**53 - 1
MAX_SERIES = 32
MAX_POINTS = 32_768

ChartId = Annotated[int, Field(strict=True, ge=1, le=MAX_SAFE)]
ChartInt = Annotated[int, Field(strict=True, ge=0, le=MAX_SAFE)]


class HistoryRequest(StrictModel):
    series_ids: list[ChartId] = Field(min_length=1, max_length=MAX_SERIES)
    start_step: ChartInt
    end_step: ChartInt
    snapshot_id: ChartInt | None = None

    @model_validator(mode="after")
    def validate_window(self) -> Self:
        if self.start_step > self.end_step:
            raise ValueError("Reversed step range")
        if len(set(self.series_ids)) != len(self.series_ids):
            raise ValueError("Duplicate series IDs")
        return self


class SeriesColumns(StrictModel):
    series_id: ChartId
    steps: list[ChartInt]
    ids: list[ChartId]
    values: list[float | None]
    nonfinite: list[Literal[0, 1, 2, 3]]


class RunHistory(StrictModel):
    run_id: UUID
    snapshot_id: ChartInt
    resolution: Literal["raw"] = "raw"
    series: list[SeriesColumns]

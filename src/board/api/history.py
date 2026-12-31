from array import array
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import ConfigDict, Field, PlainSerializer, WithJsonSchema, model_validator

from board.telemetry.protocol import StrictModel

MAX_SAFE = 2**53 - 1
MAX_SERIES = 32
MAX_POINTS = 32_768
MAX_BUDGET = 2048

ChartId = Annotated[int, Field(strict=True, ge=1, le=MAX_SAFE)]
ChartInt = Annotated[int, Field(strict=True, ge=0, le=MAX_SAFE)]


class HistoryRequest(StrictModel):
    series_ids: list[ChartId] = Field(min_length=1, max_length=MAX_SERIES)
    start_step: ChartInt
    end_step: ChartInt
    snapshot_id: ChartInt | None = None
    resolution: Literal["raw", "minmax", "m4"] = "raw"
    points_per_series: (
        Annotated[int, Field(strict=True, ge=2, le=MAX_BUDGET)] | None
    ) = None

    @model_validator(mode="after")
    def validate_window(self) -> Self:
        if self.start_step > self.end_step:
            raise ValueError("Reversed step range")
        if len(set(self.series_ids)) != len(self.series_ids):
            raise ValueError("Duplicate series IDs")

        budget = self.points_per_series
        if self.resolution != "raw":
            if (
                budget is None
                or budget < self.picks
                or budget * len(self.series_ids) > MAX_POINTS
            ):
                raise ValueError(
                    "Reduction requires a budget within the total point limit"
                )
        elif budget is not None:
            raise ValueError("Raw history takes no point budget")

        if self.width > MAX_SAFE:
            raise ValueError("Bucket width exceeds safe integer range")
        return self

    @property
    def picks(self) -> int:
        return 2 if self.resolution == "minmax" else 4

    @property
    def width(self) -> int:
        if self.points_per_series is None:
            return 1
        buckets = self.points_per_series // self.picks
        return (self.end_step - self.start_step + buckets) // buckets


class Anomaly(StrictModel):
    bucket: ChartInt
    kind: Literal[1, 2, 3]
    count: ChartId
    first_step: ChartInt
    last_step: ChartInt


DoubleColumn = Annotated[
    array[float],
    PlainSerializer(
        lambda column: column.tolist(), return_type=list[float], when_used="json"
    ),
    WithJsonSchema({"type": "array", "items": {"type": "number"}}),
]


class ReducedSeries(StrictModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    series_id: ChartId
    steps: DoubleColumn
    values: DoubleColumn
    ids: list[ChartId]
    break_before: list[bool]
    anomalies: list[Anomaly]

    @model_validator(mode="after")
    def validate_columns(self) -> Self:
        if self.steps.typecode != "d" or self.values.typecode != "d":
            raise ValueError("Expected double precision columns")
        if (
            not len(self.steps)
            == len(self.values)
            == len(self.ids)
            == len(self.break_before)
        ):
            raise ValueError("Misaligned reduced columns")
        return self


class ReducedHistory(StrictModel):
    run_id: UUID
    snapshot_id: ChartInt
    resolution: Literal["minmax", "m4"]
    start_step: ChartInt
    end_step: ChartInt
    bucket_width: ChartId
    series: list[ReducedSeries]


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

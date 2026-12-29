from datetime import datetime
from typing import ClassVar, Literal
from uuid import UUID

from pydantic import ConfigDict, Field

from board.telemetry.protocol import StrictModel
from board.telemetry.schemas import (
    MAX_METRIC_STEP,
    MAX_METRICS_PER_BATCH,
    MetricName,
    MetricValue,
)


class ExperimentRequest(StrictModel):
    """
    Schema for Experiment requests

    POST /api/v1/experiments
    """

    name: str = Field(min_length=1, max_length=30)
    description: str | None = None


class ExperimentResponse(StrictModel):
    """Schema for Experiment response returned by API"""

    # To be able to export variables from ORM
    model_config: ClassVar[ConfigDict] = ConfigDict(from_attributes=True)

    id: int  # Created by DB
    name: str
    description: str | None
    created_at: datetime


Status = Literal["pending", "running", "completed", "failed"]


class RunRequest(StrictModel):
    """
    Schema for Run requests

    POST /api/v1/experiments/{experiment_id}/runs
    """

    name: str = Field(min_length=1, max_length=128)
    model_name: str = Field(min_length=1, max_length=128)


class RunResponse(StrictModel):
    """Schema for Run response returned by API"""

    # To be able to export variables from ORM
    model_config: ClassVar[ConfigDict] = ConfigDict(from_attributes=True)

    id: UUID  # Created by DB
    experiment_id: int  # Mapped by DB
    name: str
    model_name: str
    status: Status  # Created by DB
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class MetricFloatRequest(StrictModel):
    """
    Schema for MetricFloat requests

    POST /api/v1/runs/{run_id}/metrics
    """

    name: MetricName
    value: MetricValue


class RunMetricsRequest(StrictModel):
    """
    Payload for POST /api/v1/runs/{run_id}/metrics
    """

    step: int = Field(ge=0, le=MAX_METRIC_STEP)
    metrics: list[MetricFloatRequest] = Field(
        min_length=1, max_length=MAX_METRICS_PER_BATCH
    )


class RunMetricsCommited(StrictModel):
    """
    Response for POST /api/v1/runs/{run_id}/metrics
    """

    status: Literal["committed"] = "committed"
    inserted: int
    duplicate: bool = False


class MetricFloatResponse(StrictModel):
    """
    Schema for MetricFloat payload, returned by API
    """

    # To be able to export variables from ORM
    model_config: ClassVar[ConfigDict] = ConfigDict(from_attributes=True)

    id: int  # Created by DB
    run_id: UUID  # Created by DB
    name: str
    value: float | None
    nonfinite: Literal[0, 1, 2, 3]
    step: int
    recorded_at: datetime


class MetricSeriesSummary(StrictModel):
    series_id: int
    name: str
    point_count: int
    nonfinite_count: int
    first_step: int
    latest_id: int
    latest_step: int
    latest_value: float | None
    latest_nonfinite: Literal[0, 1, 2, 3]


class RunSeriesCatalog(StrictModel):
    """
    Response for GET /api/v1/runs/{run_id}/series
    """

    run_id: UUID
    snapshot_id: int = Field(ge=0)
    series: list[MetricSeriesSummary]

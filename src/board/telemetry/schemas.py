from __future__ import annotations

import math
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BeforeValidator, Field

from board.telemetry.protocol import StrictModel

MAX_METRICS_PER_BATCH = 256  # Bounded by WebSockets
MAX_METRIC_STEP = 2**63 - 1

_NONFINITE_STRINGS = {
    "nan": math.nan,
    "inf": math.inf,
    "+inf": math.inf,
    "infinity": math.inf,
    "+infinity": math.inf,
    "-inf": -math.inf,
    "-infinity": -math.inf,
}


def parse_nonfinite_strings(value: object) -> object:
    if isinstance(value, bool):
        raise ValueError("metric value must be a number")  # noqa: TRY004 - Pydantic converts ValueError to validation errors.
    if isinstance(value, str):
        parsed = _NONFINITE_STRINGS.get(value.strip().casefold())
        if parsed is None:
            raise ValueError("value must be a number or one of 'nan', 'inf', '-inf'")
        return parsed
    return value


def validate_metric_name(name: str) -> str:
    if "\0" in name:
        raise ValueError("Metric names cannot contain NUL characters")
    try:
        name.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("Metric names must be valid UTF-8") from exc
    return name


MetricName = Annotated[
    str, Field(min_length=1, max_length=128), AfterValidator(validate_metric_name)
]
MetricValue = Annotated[
    float, Field(allow_inf_nan=True), BeforeValidator(parse_nonfinite_strings)
]


class MetricSample(StrictModel):
    """A single scalar measurement. Also allows NaN or +/-inf."""

    name: MetricName
    value: MetricValue
    unit: str | None = None

    # optional tags, e.g. {"device": "gpu0"}
    # TODO: Currently discarded from db
    tags: dict[str, str] = Field(default_factory=dict)


class MetricBatch(StrictModel):
    """A batch of scalar measurements"""

    step: int = Field(ge=0, le=MAX_METRIC_STEP)
    metrics: list[MetricSample] = Field(min_length=1, max_length=MAX_METRICS_PER_BATCH)


class RunStatus(StrictModel):
    """Event for changing status of Run objects"""

    status: Literal["running", "completed", "failed"]


# Assign event_type to Pydantic model
EVENT_SCHEMAS: dict[str, type[StrictModel]] = {
    "metrics.batch": MetricBatch,
    "run.status": RunStatus,
}


def register_event(event_type: str, schema: type[StrictModel]) -> None:
    """Register a schema for an event type"""
    if not event_type:
        raise ValueError("event_type was not given")

    if event_type in EVENT_SCHEMAS:
        raise ValueError(f"event already registered: {event_type}")

    EVENT_SCHEMAS[event_type] = schema


def parse_event_payload(
    event_type: str, payload: dict[str, Any]
) -> StrictModel | dict[str, Any]:
    """
    Validate a known event payload.

    Unknown event types are return unchanged, allowing forward compatibility
    with event types not implemented by this server.
    """
    schema = EVENT_SCHEMAS.get(event_type)

    if schema is None:
        return payload

    return schema.model_validate(payload)

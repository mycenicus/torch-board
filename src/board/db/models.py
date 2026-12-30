from datetime import UTC, datetime
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    Enum,
    ForeignKey,
    Index,
    SmallInteger,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from board.db.database import TelemetryBase, TZDateTime


def utc_now() -> datetime:
    return datetime.now(UTC)


class Experiment(TelemetryBase):
    __tablename__: str = "experiment"

    # fmt: off
    id:          Mapped[int]        = mapped_column(primary_key=True)
    name:        Mapped[str]        = mapped_column(String(length=30))
    description: Mapped[str | None] = mapped_column()
    created_at:  Mapped[datetime]   = mapped_column(TZDateTime, default=utc_now)
    runs:        Mapped[list[Run]]  = relationship(back_populates="experiment")
    # fmt: on


Status = Literal["pending", "running", "completed", "failed"]


class Run(TelemetryBase):
    __tablename__: str = "run"

    # fmt: off
    id:            Mapped[UUID]   = mapped_column(primary_key=True, default=uuid4)
    experiment_id: Mapped[int]    = mapped_column(ForeignKey("experiment.id"))
    name:          Mapped[str]    = mapped_column()
    model_name:    Mapped[str]    = mapped_column()
    status:        Mapped[Status] = mapped_column(
                                        Enum(
                                            "pending",
                                            "running",
                                            "completed",
                                            "failed",
                                            native_enum=False,
                                            create_constraint=True,
                                            name="run_status",
                                        ),
                                        default="pending"
                                    )
    created_at:    Mapped[datetime]          = mapped_column(TZDateTime, default=utc_now)
    started_at:    Mapped[datetime | None]   = mapped_column(TZDateTime)
    finished_at:   Mapped[datetime | None]   = mapped_column(TZDateTime)
    experiment:    Mapped[Experiment]        = relationship(back_populates = "runs")
    series:        Mapped[list[MetricSeries]] = relationship(back_populates="run")
    # fmt: on


# `nonfinite` codes. SQLite stores NaN as NULL and JSON cannot encode NaN or
# infinities, so the kind of non-finite value is stored explicitly and `value`
# is NULL for those rows.
type NonfiniteCode = Literal[0, 1, 2, 3]

NONFINITE_NONE = 0
NONFINITE_NAN = 1
NONFINITE_POS_INF = 2
NONFINITE_NEG_INF = 3


class MetricSeries(TelemetryBase):
    """Identify a metric by its run and original name."""

    __tablename__: str = "metric_series"
    __table_args__ = (
        UniqueConstraint("run_id", "name", name="uq_metric_series_run_name"),
    )

    # fmt: off
    id:     Mapped[int]               = mapped_column(primary_key=True)
    run_id: Mapped[UUID]              = mapped_column(ForeignKey("run.id"))
    name:   Mapped[str]               = mapped_column(CheckConstraint("length(name) > 0", name="name_not_empty")) # loss, lr, etc.

    run:    Mapped[Run]               = relationship(back_populates="series")
    points: Mapped[list[MetricFloat]] = relationship(back_populates="series")
    # fmt: on


class MetricFloat(TelemetryBase):
    """
    A row in a Run holding loss value, lr value or some other metric

    Allows infinities via nonfinite column
    """

    __tablename__: str = "metric"
    __table_args__ = (
        CheckConstraint(
            "(nonfinite = 0 AND value IS NOT NULL) "
            "OR (nonfinite IN (1, 2, 3) AND value IS NULL)",
            name="value_matches_nonfinite",
        ),
        Index("metric_history", "series_id", "step", "id", "value", "nonfinite"),
        Index("metric_cursor", "series_id", "id"),
        {"sqlite_autoincrement": True},
    )

    # fmt: off
    id:          Mapped[int]          = mapped_column(primary_key=True)
    series_id:   Mapped[int]          = mapped_column(ForeignKey("metric_series.id"))
    step:        Mapped[int]          = mapped_column(CheckConstraint("step >= 0", name="step_positive"))
    value:       Mapped[float | None] = mapped_column()
    nonfinite:   Mapped[NonfiniteCode] = mapped_column(SmallInteger, default=NONFINITE_NONE, server_default="0")
    recorded_at: Mapped[datetime]     = mapped_column(TZDateTime, default=utc_now)

    series:      Mapped[MetricSeries] = relationship(back_populates="points")
    # fmt: on


class MetricCatalog(TelemetryBase):
    """Transactional series counts and the observation with greatest (step, id)."""

    __tablename__: str = "metric_catalog"
    __table_args__ = (
        CheckConstraint(
            "(latest_nonfinite = 0 AND latest_value IS NOT NULL) "
            "OR (latest_nonfinite IN (1, 2, 3) AND latest_value IS NULL)",
            name="catalog_value_matches_nonfinite",
        ),
        CheckConstraint(
            "first_step >= 0 AND latest_step >= first_step", name="catalog_step"
        ),
        CheckConstraint(
            "point_count > 0 AND nonfinite_count BETWEEN 0 AND point_count",
            name="catalog_counts",
        ),
    )

    # fmt: off
    series_id:        Mapped[int]           = mapped_column(ForeignKey("metric_series.id"), primary_key=True)
    point_count:      Mapped[int]           = mapped_column()
    nonfinite_count:  Mapped[int]           = mapped_column()
    first_step:       Mapped[int]           = mapped_column()
    latest_id:        Mapped[int]           = mapped_column()
    latest_step:      Mapped[int]           = mapped_column()
    latest_value:     Mapped[float | None]  = mapped_column()
    latest_nonfinite: Mapped[NonfiniteCode] = mapped_column(SmallInteger)
    # fmt: on


class IngestionReceipt(TelemetryBase):
    __tablename__: str = "ingestion_receipt"
    __table_args__ = (
        Index("ix_ingestion_run_id_scope_request_id", "run_id", "scope", "request_id"),
    )

    # fmt: off
    request_id:   Mapped[UUID] = mapped_column(primary_key=True)
    run_id:       Mapped[UUID] = mapped_column(ForeignKey("run.id"), primary_key=True)
    scope:        Mapped[str]  = mapped_column(String(16), primary_key=True)
    payload_hash: Mapped[str]  = mapped_column(String(64))
    confirmed_status: Mapped[str | None] = mapped_column(String(9))
    # fmt: on

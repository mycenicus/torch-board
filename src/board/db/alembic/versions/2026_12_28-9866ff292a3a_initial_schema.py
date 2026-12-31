"""initial schema

Revision ID: 9866ff292a3a
Revises:
Create Date: 2026-12-28 15:15:01.216929+00:00

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "9866ff292a3a"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "experiment",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("name", sa.String(length=30), nullable=False),
        sa.Column("description", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "run",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("experiment_id", sa.Integer(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("model_name", sa.String(), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "pending",
                "running",
                "completed",
                "failed",
                name="run_status",
                native_enum=False,
                create_constraint=True,
            ),
            nullable=False,
        ),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("started_at", sa.DateTime(), nullable=True),
        sa.Column("finished_at", sa.DateTime(), nullable=True),
        sa.ForeignKeyConstraint(
            ["experiment_id"],
            ["experiment.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "ingestion_receipt",
        sa.Column("request_id", sa.Uuid(), nullable=False),
        sa.Column("run_id", sa.Uuid(), nullable=False),
        sa.Column("scope", sa.String(length=16), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("confirmed_status", sa.String(length=9), nullable=True),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["run.id"],
        ),
        sa.PrimaryKeyConstraint("request_id", "run_id", "scope"),
    )
    op.create_index(
        "ix_ingestion_run_id_scope_request_id",
        "ingestion_receipt",
        ["run_id", "scope", "request_id"],
        unique=False,
    )
    op.create_table(
        "metric_series",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("run_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["run.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "name", name="uq_metric_series_run_name"),
        sa.CheckConstraint("length(name) > 0", name="name_not_empty")
    )
    op.create_table(
        "metric",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("series_id", sa.Integer(), nullable=False),
        sa.Column("step", sa.Integer(), nullable=False),
        sa.Column("value", sa.Double(), nullable=True),
        sa.Column("nonfinite", sa.SmallInteger(), server_default="0", nullable=False),
        sa.Column("recorded_at", sa.DateTime(), nullable=False),
        sa.CheckConstraint(
            "(nonfinite = 0 AND value IS NOT NULL) OR (nonfinite IN (1, 2, 3) AND value IS NULL)",
            name="value_matches_nonfinite",
        ),
        sa.CheckConstraint("step >= 0", name="step_positive"),
        sa.ForeignKeyConstraint(
            ["series_id"],
            ["metric_series.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sqlite_autoincrement=True,
    )
    op.create_index("metric_cursor", "metric", ["series_id", "id"], unique=False)
    op.create_index(
        "metric_history",
        "metric",
        ["series_id", "step", "id", "value", "nonfinite"],
        unique=False,
    )
    op.create_table(
        "metric_catalog",
        sa.Column("series_id", sa.Integer(), nullable=False),
        sa.Column("point_count", sa.Integer(), nullable=False),
        sa.Column("nonfinite_count", sa.Integer(), nullable=False),
        sa.Column("first_step", sa.Integer(), nullable=False),
        sa.Column("latest_id", sa.Integer(), nullable=False),
        sa.Column("latest_step", sa.Integer(), nullable=False),
        sa.Column("latest_value", sa.Double(), nullable=True),
        sa.Column("latest_nonfinite", sa.SmallInteger(), nullable=False),
        sa.CheckConstraint(
            "(latest_nonfinite = 0 AND latest_value IS NOT NULL) OR (latest_nonfinite IN (1, 2, 3) AND latest_value IS NULL)",
            name="catalog_value_matches_nonfinite",
        ),
        sa.CheckConstraint(
            "first_step >= 0 AND latest_step >= first_step", name="catalog_step"
        ),
        sa.CheckConstraint(
            "point_count > 0 AND nonfinite_count BETWEEN 0 AND point_count",
            name="catalog_counts",
        ),
        sa.ForeignKeyConstraint(
            ["series_id"],
            ["metric_series.id"],
        ),
        sa.PrimaryKeyConstraint("series_id"),
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table("metric_catalog")
    op.drop_index("metric_history", table_name="metric")
    op.drop_index("metric_cursor", table_name="metric")
    op.drop_table("metric")
    op.drop_table("metric_series")
    op.drop_index(
        "ix_ingestion_run_id_scope_request_id", table_name="ingestion_receipt"
    )
    op.drop_table("ingestion_receipt")
    op.drop_table("run")
    op.drop_table("experiment")

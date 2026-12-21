"""Create the complete initial schema for telemetry protocol 0.3."""

import sqlalchemy as sa

from alembic import op

revision = "e73f6acb412d"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "experiment",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("name", sa.String(30), nullable=False),
        sa.Column("description", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
    )
    op.create_table(
        "run",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column(
            "experiment_id",
            sa.Integer(),
            sa.ForeignKey("experiment.id"),
            nullable=False,
        ),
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
    )
    op.create_table(
        "metric",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("run.id"), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("value", sa.Double(), nullable=True),
        sa.Column("nonfinite", sa.SmallInteger(), nullable=False, server_default="0"),
        sa.Column("step", sa.Integer(), nullable=False),
        sa.Column("recorded_at", sa.DateTime(), nullable=False),
        sa.CheckConstraint("length(name) > 0", name="name_not_empty"),
        sa.CheckConstraint("step >= 0", name="step_positive"),
        sa.CheckConstraint(
            "(nonfinite = 0 AND value IS NOT NULL) "
            "OR (nonfinite IN (1, 2, 3) AND value IS NULL)",
            name="value_matches_nonfinite",
        ),
        sqlite_autoincrement=True,
    )
    op.create_table(
        "ingestion_receipt",
        sa.Column("request_id", sa.Uuid(), primary_key=True),
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("run.id"), primary_key=True),
        sa.Column("scope", sa.String(16), primary_key=True),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("confirmed_status", sa.String(9), nullable=True),
    )
    op.create_index(
        "ix_ingestion_run_id_scope_request_id",
        "ingestion_receipt",
        ["run_id", "scope", "request_id"],
    )


def downgrade() -> None:
    op.drop_table("ingestion_receipt")
    op.drop_table("metric")
    op.drop_table("run")
    op.drop_table("experiment")

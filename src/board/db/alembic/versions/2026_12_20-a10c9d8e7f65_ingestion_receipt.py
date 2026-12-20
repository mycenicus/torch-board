import sqlalchemy as sa

from alembic import op

revision = "a10c9d8e7f65"
down_revision = "6166e9850d98"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ingestion_receipt",
        sa.Column("request_id", sa.Uuid(), primary_key=True),
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("run.id"), primary_key=True),
        sa.Column("scope", sa.String(16), primary_key=True),
        sa.Column("payload_hash", sa.String(64), nullable=False),
    )
    op.create_index(
        "ix_ingestion_run_id_scope_request_id",
        "ingestion_receipt",
        ["run_id", "scope", "request_id"],
    )


def downgrade() -> None:
    op.drop_table("ingestion_receipt")

"""Store non-finite metrics explicitly and keep metric IDs monotonic."""

import sqlalchemy as sa

from alembic import op

revision = "6166e9850d98"
down_revision = "97ac57b0b5da"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table(
        "metric", table_kwargs={"sqlite_autoincrement": True}
    ) as batch:
        batch.add_column(
            sa.Column("nonfinite", sa.SmallInteger(), nullable=False, server_default="0")
        )
        batch.alter_column("value", existing_type=sa.Double(), nullable=True)
        batch.create_check_constraint(
            "value_matches_nonfinite",
            "(nonfinite = 0 AND value IS NOT NULL) "
            "OR (nonfinite IN (1, 2, 3) AND value IS NULL)",
        )

    # Legacy SQLite rows could contain infinity directly in the numeric column.
    op.execute(
        sa.text(
            "UPDATE metric "
            "SET nonfinite = CASE WHEN value > 0 THEN 2 ELSE 3 END, value = NULL "
            "WHERE value > 1.7976931348623157e308 OR value < -1.7976931348623157e308"
        )
    )


def downgrade() -> None:
    # The previous schema cannot represent a missing number. Refuse to lose data.
    if op.get_bind().execute(
        sa.text("SELECT 1 FROM metric WHERE nonfinite <> 0 LIMIT 1")
    ).first():
        raise RuntimeError("Downgrade would lose non-finite metrics")

    with op.batch_alter_table("metric") as batch:
        batch.drop_constraint("value_matches_nonfinite", type_="check")
        batch.drop_column("nonfinite")
        batch.alter_column("value", existing_type=sa.Double(), nullable=False)

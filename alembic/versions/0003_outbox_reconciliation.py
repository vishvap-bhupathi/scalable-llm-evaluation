"""Outbox reconciliation metadata only; no event rearming.

Revision ID: 0003_outbox_reconciliation
Revises: 0002_outbox_execution

Existing rows retain their publication, lease, identity, and generation fields.
New optional fields stay NULL; the two new counters receive neutral defaults.
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0003_outbox_reconciliation"
down_revision = "0002_outbox_execution"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "evaluation_outbox", sa.Column("redis_message_id", sa.String(41), nullable=True)
    )
    op.add_column(
        "evaluation_outbox",
        sa.Column(
            "next_reconciliation_at", postgresql.TIMESTAMP(timezone=True), nullable=True
        ),
    )
    op.add_column(
        "evaluation_outbox",
        sa.Column(
            "reconciliation_failures",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
    )
    op.add_column(
        "evaluation_outbox",
        sa.Column(
            "redelivery_count",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
    )
    op.create_check_constraint(
        "ck_evaluation_outbox_reconciliation_failures",
        "evaluation_outbox",
        "reconciliation_failures >= 0",
    )
    op.create_check_constraint(
        "ck_evaluation_outbox_redelivery_count",
        "evaluation_outbox",
        "redelivery_count >= 0",
    )
    op.create_check_constraint(
        "ck_evaluation_outbox_next_reconciliation_finite",
        "evaluation_outbox",
        "next_reconciliation_at IS NULL OR isfinite(next_reconciliation_at)",
    )
    op.create_check_constraint(
        "ck_evaluation_outbox_redis_message_id",
        "evaluation_outbox",
        "redis_message_id IS NULL OR CASE WHEN redis_message_id ~ "
        "'^(0|[1-9][0-9]{0,19})-(0|[1-9][0-9]{0,19})$' THEN "
        "redis_message_id <> '0-0' AND "
        "split_part(redis_message_id, '-', 1)::numeric <= 18446744073709551615 "
        "AND split_part(redis_message_id, '-', 2)::numeric <= "
        "18446744073709551615 ELSE FALSE END",
    )
    op.create_index(
        "ix_evaluation_outbox_reconciliation_due",
        "evaluation_outbox",
        ["next_reconciliation_at", "id"],
        unique=False,
        postgresql_where=sa.text(
            "published_at IS NOT NULL AND next_reconciliation_at IS NOT NULL"
        ),
    )


def downgrade() -> None:
    op.drop_index(
        "ix_evaluation_outbox_reconciliation_due", table_name="evaluation_outbox"
    )
    op.drop_constraint(
        "ck_evaluation_outbox_redis_message_id", "evaluation_outbox", type_="check"
    )
    op.drop_constraint(
        "ck_evaluation_outbox_next_reconciliation_finite",
        "evaluation_outbox",
        type_="check",
    )
    op.drop_constraint(
        "ck_evaluation_outbox_redelivery_count", "evaluation_outbox", type_="check"
    )
    op.drop_constraint(
        "ck_evaluation_outbox_reconciliation_failures",
        "evaluation_outbox",
        type_="check",
    )
    op.drop_column("evaluation_outbox", "redelivery_count")
    op.drop_column("evaluation_outbox", "reconciliation_failures")
    op.drop_column("evaluation_outbox", "next_reconciliation_at")
    op.drop_column("evaluation_outbox", "redis_message_id")

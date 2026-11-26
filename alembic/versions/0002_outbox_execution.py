"""Outbox and execution tracking foundation; no historical delivery backfill.

Existing jobs receive only neutral column defaults, not events or attempt records.
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0002_outbox_execution"
down_revision = "0001_evaluation_schema"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "evaluation_jobs",
        sa.Column(
            "attempt_count", sa.Integer(), server_default=sa.text("0"), nullable=False
        ),
    )
    op.add_column(
        "evaluation_jobs",
        sa.Column(
            "delivery_generation",
            sa.Integer(),
            server_default=sa.text("1"),
            nullable=False,
        ),
    )
    op.add_column(
        "evaluation_jobs",
        sa.Column(
            "next_attempt_at", postgresql.TIMESTAMP(timezone=True), nullable=True
        ),
    )
    op.add_column("evaluation_jobs", sa.Column("claim_token", sa.UUID(), nullable=True))
    op.add_column(
        "evaluation_jobs", sa.Column("worker_id", sa.String(length=128), nullable=True)
    )
    op.add_column(
        "evaluation_jobs",
        sa.Column(
            "lease_expires_at", postgresql.TIMESTAMP(timezone=True), nullable=True
        ),
    )
    op.create_check_constraint(
        "ck_evaluation_jobs_attempt_count", "evaluation_jobs", "attempt_count >= 0"
    )
    op.create_check_constraint(
        "ck_evaluation_jobs_delivery_generation",
        "evaluation_jobs",
        "delivery_generation >= 1",
    )
    op.create_check_constraint(
        "ck_evaluation_jobs_lease",
        "evaluation_jobs",
        (
            "(claim_token IS NULL AND worker_id IS NULL AND lease_expires_at "
            "IS NULL) OR (status = 'processing' AND claim_token IS NOT NULL "
            "AND worker_id IS NOT NULL AND lease_expires_at IS NOT NULL AND "
            "char_length(btrim(worker_id)) BETWEEN 1 AND 128 AND "
            "isfinite(lease_expires_at) AND lease_expires_at >= started_at)"
        ),
    )
    op.create_check_constraint(
        "ck_evaluation_jobs_next_attempt",
        "evaluation_jobs",
        "next_attempt_at IS NULL OR (status = 'queued' AND isfinite(next_attempt_at))",
    )
    op.create_index(
        "ix_evaluation_jobs_expired_leases",
        "evaluation_jobs",
        ["lease_expires_at", "id"],
        unique=False,
        postgresql_where=sa.text(
            "status = 'processing' AND lease_expires_at IS NOT NULL"
        ),
    )
    op.create_table(
        "evaluation_outbox",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("job_id", sa.UUID(), nullable=False),
        sa.Column(
            "delivery_generation",
            sa.Integer(),
            server_default=sa.text("1"),
            nullable=False,
        ),
        sa.Column(
            "event_type",
            sa.Text(),
            server_default=sa.text("'evaluation_requested'"),
            nullable=False,
        ),
        sa.Column(
            "schema_version", sa.Integer(), server_default=sa.text("1"), nullable=False
        ),
        sa.Column(
            "created_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column(
            "available_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column("published_at", postgresql.TIMESTAMP(timezone=True), nullable=True),
        sa.Column(
            "publication_attempts",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("dispatch_token", sa.UUID(), nullable=True),
        sa.Column("dispatcher_id", sa.String(length=128), nullable=True),
        sa.Column(
            "dispatch_lease_expires_at",
            postgresql.TIMESTAMP(timezone=True),
            nullable=True,
        ),
        sa.Column("last_error_code", sa.String(length=64), nullable=True),
        sa.CheckConstraint(
            "event_type = 'evaluation_requested' AND schema_version = 1",
            name="ck_evaluation_outbox_event",
        ),
        sa.CheckConstraint(
            "last_error_code IS NULL OR last_error_code ~ '^[a-z][a-z0-9_]{0,63}$'",
            name="ck_evaluation_outbox_error_code",
        ),
        sa.CheckConstraint(
            (
                "(dispatch_token IS NULL AND dispatcher_id IS NULL AND "
                "dispatch_lease_expires_at IS NULL) OR (dispatch_token IS NOT "
                "NULL AND dispatcher_id IS NOT NULL AND dispatch_lease_expires_at"
                " IS NOT NULL AND isfinite(dispatch_lease_expires_at) AND "
                "dispatch_lease_expires_at >= created_at AND "
                "char_length(btrim(dispatcher_id)) BETWEEN 1 AND 128)"
            ),
            name="ck_evaluation_outbox_lease",
        ),
        sa.CheckConstraint(
            "delivery_generation >= 1", name="ck_evaluation_outbox_generation"
        ),
        sa.CheckConstraint(
            (
                "isfinite(created_at) AND isfinite(available_at) AND available_at"
                " >= created_at AND (published_at IS NULL OR "
                "(isfinite(published_at) AND published_at >= created_at))"
            ),
            name="ck_evaluation_outbox_timestamps",
        ),
        sa.CheckConstraint(
            "publication_attempts >= 0", name="ck_evaluation_outbox_attempts"
        ),
        sa.ForeignKeyConstraint(
            ["job_id"],
            ["evaluation_jobs.id"],
            name="fk_evaluation_outbox_job_id_evaluation_jobs",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_evaluation_outbox")),
        sa.UniqueConstraint(
            "job_id", "delivery_generation", name="uq_evaluation_outbox_job_generation"
        ),
    )
    op.create_index(
        "ix_evaluation_outbox_due",
        "evaluation_outbox",
        ["available_at", "id"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.create_index(
        "ix_evaluation_outbox_published",
        "evaluation_outbox",
        ["published_at", "job_id"],
        unique=False,
        postgresql_where=sa.text("published_at IS NOT NULL"),
    )
    op.create_table(
        "evaluation_attempts",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("job_id", sa.UUID(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("delivery_generation", sa.Integer(), nullable=False),
        sa.Column("claim_token", sa.UUID(), nullable=False),
        sa.Column("worker_id", sa.String(length=128), nullable=False),
        sa.Column(
            "status", sa.Text(), server_default=sa.text("'processing'"), nullable=False
        ),
        sa.Column(
            "started_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column(
            "heartbeat_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column("finished_at", postgresql.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.CheckConstraint(
            (
                "(status = 'processing' AND finished_at IS NULL AND error_code IS"
                " NULL) OR (status = 'completed' AND finished_at IS NOT NULL AND "
                "error_code IS NULL) OR (status IN ('failed', 'abandoned') AND "
                "finished_at IS NOT NULL)"
            ),
            name="ck_evaluation_attempts_status",
        ),
        sa.CheckConstraint(
            "error_code IS NULL OR error_code ~ '^[a-z][a-z0-9_]{0,63}$'",
            name="ck_evaluation_attempts_error_code",
        ),
        sa.CheckConstraint(
            "attempt_number >= 1 AND delivery_generation >= 1",
            name="ck_evaluation_attempts_numbers",
        ),
        sa.CheckConstraint(
            "char_length(btrim(worker_id)) BETWEEN 1 AND 128",
            name="ck_evaluation_attempts_worker",
        ),
        sa.CheckConstraint(
            (
                "isfinite(started_at) AND isfinite(heartbeat_at) AND heartbeat_at"
                " >= started_at AND (finished_at IS NULL OR "
                "(isfinite(finished_at) AND finished_at >= heartbeat_at))"
            ),
            name="ck_evaluation_attempts_timestamps",
        ),
        sa.ForeignKeyConstraint(
            ["job_id"],
            ["evaluation_jobs.id"],
            name="fk_evaluation_attempts_job_id_evaluation_jobs",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_evaluation_attempts")),
        sa.UniqueConstraint("claim_token", name="uq_evaluation_attempts_claim_token"),
        sa.UniqueConstraint(
            "job_id", "attempt_number", name="uq_evaluation_attempts_job_number"
        ),
    )


def downgrade() -> None:
    op.drop_table("evaluation_attempts")
    op.drop_index(
        "ix_evaluation_outbox_due",
        table_name="evaluation_outbox",
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.drop_index(
        "ix_evaluation_outbox_published",
        table_name="evaluation_outbox",
        postgresql_where=sa.text("published_at IS NOT NULL"),
    )
    op.drop_table("evaluation_outbox")
    op.drop_index("ix_evaluation_jobs_expired_leases", table_name="evaluation_jobs")
    op.drop_constraint(
        "ck_evaluation_jobs_attempt_count", "evaluation_jobs", type_="check"
    )
    op.drop_constraint(
        "ck_evaluation_jobs_delivery_generation", "evaluation_jobs", type_="check"
    )
    op.drop_constraint("ck_evaluation_jobs_lease", "evaluation_jobs", type_="check")
    op.drop_constraint(
        "ck_evaluation_jobs_next_attempt", "evaluation_jobs", type_="check"
    )
    op.drop_column("evaluation_jobs", "lease_expires_at")
    op.drop_column("evaluation_jobs", "worker_id")
    op.drop_column("evaluation_jobs", "claim_token")
    op.drop_column("evaluation_jobs", "next_attempt_at")
    op.drop_column("evaluation_jobs", "delivery_generation")
    op.drop_column("evaluation_jobs", "attempt_count")

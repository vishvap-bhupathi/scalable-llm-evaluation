"""Initial evaluation job/result schema.

Generated from reviewed ORM metadata without database introspection.
Cross-table terminal-state consistency belongs to future transactional services.
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0001_evaluation_schema"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "evaluation_jobs",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("prompt", sa.Text(), nullable=False),
        sa.Column("response", sa.Text(), nullable=False),
        sa.Column("reference_context", sa.Text(), nullable=True),
        sa.Column("requested_metrics", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column(
            "evaluator_config",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column(
            "status", sa.Text(), server_default=sa.text("'queued'"), nullable=False
        ),
        sa.Column(
            "submitted_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column("started_at", postgresql.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("finished_at", postgresql.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.String(length=1000), nullable=True),
        sa.Column(
            "state_version", sa.Integer(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("idempotency_key", sa.String(length=128), nullable=True),
        sa.Column("request_fingerprint", sa.String(length=64), nullable=True),
        sa.CheckConstraint(
            "(error_code IS NULL AND error_message IS NULL) OR "
            "(status = 'failed' AND error_code IS NOT NULL "
            "AND error_message IS NOT NULL)",
            name="ck_evaluation_jobs_error_state",
        ),
        sa.CheckConstraint(
            "(status = 'queued' AND started_at IS NULL AND finished_at IS NULL) OR "
            "(status = 'processing' AND started_at IS NOT NULL "
            "AND finished_at IS NULL) OR "
            "(status = 'completed' AND started_at IS NOT NULL "
            "AND finished_at IS NOT NULL) OR "
            "(status = 'failed' AND finished_at IS NOT NULL)",
            name="ck_evaluation_jobs_status_timestamps",
        ),
        sa.CheckConstraint(
            "NOT ('faithfulness' = ANY(requested_metrics)) "
            "OR reference_context IS NOT NULL",
            name="ck_evaluation_jobs_faithfulness_context",
        ),
        sa.CheckConstraint(
            "error_code IS NULL OR error_code ~ '^[a-z][a-z0-9_]{0,63}$'",
            name="ck_evaluation_jobs_error_code",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(evaluator_config) = 'object'",
            name="ck_evaluation_jobs_config_object",
        ),
        sa.CheckConstraint(
            "request_fingerprint IS NULL OR request_fingerprint ~ '^[0-9a-f]{64}$'",
            name="ck_evaluation_jobs_fingerprint",
        ),
        sa.CheckConstraint(
            "requested_metrics IN (ARRAY['relevance']::text[], "
            "ARRAY['faithfulness']::text[], ARRAY['relevance','faithfulness']::text[])",
            name="ck_evaluation_jobs_metrics",
        ),
        sa.CheckConstraint(
            "status IN ('queued', 'processing', 'completed', 'failed')",
            name="ck_evaluation_jobs_status",
        ),
        sa.CheckConstraint(
            "(idempotency_key IS NULL AND request_fingerprint IS NULL) OR "
            "(idempotency_key IS NOT NULL AND request_fingerprint IS NOT NULL)",
            name="ck_evaluation_jobs_idempotency_pair",
        ),
        sa.CheckConstraint(
            "(started_at IS NULL OR started_at >= submitted_at) AND "
            "(finished_at IS NULL OR finished_at >= submitted_at) AND "
            "(started_at IS NULL OR finished_at IS NULL OR finished_at >= started_at)",
            name="ck_evaluation_jobs_timestamp_order",
        ),
        sa.CheckConstraint(
            "char_length(prompt) BETWEEN 1 AND 32000",
            name="ck_evaluation_jobs_prompt_length",
        ),
        sa.CheckConstraint(
            "char_length(response) BETWEEN 1 AND 32000",
            name="ck_evaluation_jobs_response_length",
        ),
        sa.CheckConstraint(
            "error_message IS NULL OR char_length(error_message) BETWEEN 1 AND 1000",
            name="ck_evaluation_jobs_error_message_length",
        ),
        sa.CheckConstraint(
            "idempotency_key IS NULL OR char_length(idempotency_key) BETWEEN 1 AND 128",
            name="ck_evaluation_jobs_idempotency_key_length",
        ),
        sa.CheckConstraint(
            "isfinite(submitted_at) AND "
            "(started_at IS NULL OR isfinite(started_at)) AND "
            "(finished_at IS NULL OR isfinite(finished_at))",
            name="ck_evaluation_jobs_finite_timestamps",
        ),
        sa.CheckConstraint(
            "reference_context IS NULL OR "
            "char_length(reference_context) BETWEEN 1 AND 128000",
            name="ck_evaluation_jobs_context_length",
        ),
        sa.CheckConstraint(
            "state_version >= 0", name="ck_evaluation_jobs_state_version"
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_evaluation_jobs")),
        sa.UniqueConstraint(
            "idempotency_key", name="uq_evaluation_jobs_idempotency_key"
        ),
    )
    op.create_index(
        "ix_evaluation_jobs_queued_submitted_at_id",
        "evaluation_jobs",
        ["submitted_at", "id"],
        unique=False,
        postgresql_where=sa.text("status = 'queued'"),
    )
    op.create_index(
        "ix_evaluation_jobs_submitted_at_id",
        "evaluation_jobs",
        ["submitted_at", "id"],
        unique=False,
    )
    op.create_table(
        "evaluation_results",
        sa.Column("job_id", sa.UUID(), nullable=False),
        sa.Column("relevance_score", sa.DOUBLE_PRECISION(), nullable=True),
        sa.Column("faithfulness_score", sa.DOUBLE_PRECISION(), nullable=True),
        sa.Column("processing_latency_ms", sa.DOUBLE_PRECISION(), nullable=True),
        sa.Column("input_tokens", sa.BigInteger(), nullable=True),
        sa.Column("output_tokens", sa.BigInteger(), nullable=True),
        sa.Column(
            "estimated_cost_usd", sa.Numeric(precision=20, scale=10), nullable=True
        ),
        sa.Column("evaluator_name", sa.Text(), nullable=True),
        sa.Column("evaluator_version", sa.Text(), nullable=True),
        sa.Column("model", sa.Text(), nullable=True),
        sa.Column("pricing_version", sa.Text(), nullable=True),
        sa.Column(
            "additional_metadata",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "estimated_cost_usd IS NULL OR (estimated_cost_usd >= 0 "
            "AND estimated_cost_usd < 'Infinity'::numeric)",
            name="ck_evaluation_results_estimated_cost",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(additional_metadata) = 'object'",
            name="ck_evaluation_results_metadata_object",
        ),
        sa.CheckConstraint(
            "processing_latency_ms IS NULL OR (processing_latency_ms >= 0 "
            "AND processing_latency_ms < 'Infinity'::double precision)",
            name="ck_evaluation_results_processing_latency",
        ),
        sa.CheckConstraint(
            "faithfulness_score IS NULL OR faithfulness_score BETWEEN 0 AND 1",
            name="ck_evaluation_results_faithfulness_score",
        ),
        sa.CheckConstraint(
            "input_tokens IS NULL OR input_tokens >= 0",
            name="ck_evaluation_results_input_tokens",
        ),
        sa.CheckConstraint(
            "isfinite(created_at)", name="ck_evaluation_results_created_at_finite"
        ),
        sa.CheckConstraint(
            "output_tokens IS NULL OR output_tokens >= 0",
            name="ck_evaluation_results_output_tokens",
        ),
        sa.CheckConstraint(
            "relevance_score IS NULL OR relevance_score BETWEEN 0 AND 1",
            name="ck_evaluation_results_relevance_score",
        ),
        sa.ForeignKeyConstraint(
            ["job_id"],
            ["evaluation_jobs.id"],
            name="fk_evaluation_results_job_id_evaluation_jobs",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("job_id", name=op.f("pk_evaluation_results")),
    )


def downgrade() -> None:
    op.drop_table("evaluation_results")
    op.drop_index("ix_evaluation_jobs_submitted_at_id", table_name="evaluation_jobs")
    op.drop_index(
        "ix_evaluation_jobs_queued_submitted_at_id",
        table_name="evaluation_jobs",
        postgresql_where=sa.text("status = 'queued'"),
    )
    op.drop_table("evaluation_jobs")

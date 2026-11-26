"""PostgreSQL storage mappings, separate from public Pydantic contracts."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID as PythonUUID
from uuid import uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import (
    ARRAY,
    DOUBLE_PRECISION,
    JSONB,
    TIMESTAMP,
    UUID,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention={"pk": "pk_%(table_name)s"})


class EvaluationJob(Base):
    __tablename__ = "evaluation_jobs"
    __table_args__ = (
        CheckConstraint(
            "char_length(prompt) BETWEEN 1 AND 32000",
            name="ck_evaluation_jobs_prompt_length",
        ),
        CheckConstraint(
            "char_length(response) BETWEEN 1 AND 32000",
            name="ck_evaluation_jobs_response_length",
        ),
        CheckConstraint(
            "reference_context IS NULL OR "
            "char_length(reference_context) BETWEEN 1 AND 128000",
            name="ck_evaluation_jobs_context_length",
        ),
        CheckConstraint(
            "requested_metrics IN (ARRAY['relevance']::text[], "
            "ARRAY['faithfulness']::text[], "
            "ARRAY['relevance','faithfulness']::text[])",
            name="ck_evaluation_jobs_metrics",
        ),
        CheckConstraint(
            "NOT ('faithfulness' = ANY(requested_metrics)) "
            "OR reference_context IS NOT NULL",
            name="ck_evaluation_jobs_faithfulness_context",
        ),
        CheckConstraint(
            "jsonb_typeof(evaluator_config) = 'object'",
            name="ck_evaluation_jobs_config_object",
        ),
        CheckConstraint(
            "status IN ('queued', 'processing', 'completed', 'failed')",
            name="ck_evaluation_jobs_status",
        ),
        CheckConstraint(
            "(status = 'queued' AND started_at IS NULL AND "
            "finished_at IS NULL) OR "
            "(status = 'processing' AND started_at IS NOT NULL "
            "AND finished_at IS NULL) OR "
            "(status = 'completed' AND started_at IS NOT NULL "
            "AND finished_at IS NOT NULL) OR "
            "(status = 'failed' AND finished_at IS NOT NULL)",
            name="ck_evaluation_jobs_status_timestamps",
        ),
        CheckConstraint(
            "isfinite(submitted_at) AND "
            "(started_at IS NULL OR isfinite(started_at)) AND "
            "(finished_at IS NULL OR isfinite(finished_at))",
            name="ck_evaluation_jobs_finite_timestamps",
        ),
        CheckConstraint(
            "(started_at IS NULL OR started_at >= submitted_at) AND "
            "(finished_at IS NULL OR finished_at >= submitted_at) AND "
            "(started_at IS NULL OR finished_at IS NULL OR "
            "finished_at >= started_at)",
            name="ck_evaluation_jobs_timestamp_order",
        ),
        CheckConstraint(
            "(error_code IS NULL AND error_message IS NULL) OR "
            "(status = 'failed' AND error_code IS NOT NULL "
            "AND error_message IS NOT NULL)",
            name="ck_evaluation_jobs_error_state",
        ),
        CheckConstraint(
            "error_code IS NULL OR error_code ~ '^[a-z][a-z0-9_]{0,63}$'",
            name="ck_evaluation_jobs_error_code",
        ),
        CheckConstraint(
            "error_message IS NULL OR char_length(error_message) BETWEEN 1 AND 1000",
            name="ck_evaluation_jobs_error_message_length",
        ),
        CheckConstraint("state_version >= 0", name="ck_evaluation_jobs_state_version"),
        CheckConstraint(
            "(idempotency_key IS NULL AND request_fingerprint IS NULL) OR "
            "(idempotency_key IS NOT NULL AND request_fingerprint IS"
            " NOT NULL)",
            name="ck_evaluation_jobs_idempotency_pair",
        ),
        CheckConstraint(
            "idempotency_key IS NULL OR char_length(idempotency_key) BETWEEN 1 AND 128",
            name="ck_evaluation_jobs_idempotency_key_length",
        ),
        CheckConstraint(
            "request_fingerprint IS NULL OR request_fingerprint ~ '^[0-9a-f]{64}$'",
            name="ck_evaluation_jobs_fingerprint",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_evaluation_jobs_attempt_count"),
        CheckConstraint(
            "delivery_generation >= 1", name="ck_evaluation_jobs_delivery_generation"
        ),
        CheckConstraint(
            "next_attempt_at IS NULL OR (status = 'queued' AND "
            "isfinite(next_attempt_at))",
            name="ck_evaluation_jobs_next_attempt",
        ),
        CheckConstraint(
            "(claim_token IS NULL AND worker_id IS NULL AND "
            "lease_expires_at IS NULL) OR "
            "(status = 'processing' AND claim_token IS NOT NULL AND "
            "worker_id IS NOT NULL "
            "AND lease_expires_at IS NOT NULL AND "
            "char_length(btrim(worker_id)) BETWEEN 1 AND 128 "
            "AND isfinite(lease_expires_at) AND lease_expires_at >= "
            "started_at)",
            name="ck_evaluation_jobs_lease",
        ),
        Index(
            "ix_evaluation_jobs_expired_leases",
            "lease_expires_at",
            "id",
            postgresql_where=text(
                "status = 'processing' AND lease_expires_at IS NOT NULL"
            ),
        ),
        UniqueConstraint("idempotency_key", name="uq_evaluation_jobs_idempotency_key"),
        Index("ix_evaluation_jobs_submitted_at_id", "submitted_at", "id"),
        Index(
            "ix_evaluation_jobs_queued_submitted_at_id",
            "submitted_at",
            "id",
            postgresql_where=text("status = 'queued'"),
        ),
    )

    id: Mapped[PythonUUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    prompt: Mapped[str] = mapped_column(Text)
    response: Mapped[str] = mapped_column(Text)
    reference_context: Mapped[str | None] = mapped_column(Text)
    requested_metrics: Mapped[list[str]] = mapped_column(ARRAY(Text))
    evaluator_config: Mapped[dict[str, object]] = mapped_column(
        JSONB(none_as_null=True)
    )
    status: Mapped[str] = mapped_column(Text, server_default=text("'queued'"))
    submitted_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("clock_timestamp()")
    )
    started_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_message: Mapped[str | None] = mapped_column(String(1000))
    state_version: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    idempotency_key: Mapped[str | None] = mapped_column(String(128))
    request_fingerprint: Mapped[str | None] = mapped_column(String(64))
    attempt_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    delivery_generation: Mapped[int] = mapped_column(Integer, server_default=text("1"))
    next_attempt_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    claim_token: Mapped[PythonUUID | None] = mapped_column(UUID(as_uuid=True))
    worker_id: Mapped[str | None] = mapped_column(String(128))
    lease_expires_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    result: Mapped["EvaluationResult | None"] = relationship(
        back_populates="job",
        cascade="all, delete-orphan",
        passive_deletes=True,
        lazy="raise",
    )


class EvaluationResult(Base):
    __tablename__ = "evaluation_results"
    __table_args__ = (
        CheckConstraint(
            "relevance_score IS NULL OR relevance_score BETWEEN 0 AND 1",
            name="ck_evaluation_results_relevance_score",
        ),
        CheckConstraint(
            "faithfulness_score IS NULL OR faithfulness_score BETWEEN 0 AND 1",
            name="ck_evaluation_results_faithfulness_score",
        ),
        CheckConstraint(
            "processing_latency_ms IS NULL OR (processing_latency_ms >= 0 "
            "AND processing_latency_ms < 'Infinity'::double precision)",
            name="ck_evaluation_results_processing_latency",
        ),
        CheckConstraint(
            "input_tokens IS NULL OR input_tokens >= 0",
            name="ck_evaluation_results_input_tokens",
        ),
        CheckConstraint(
            "output_tokens IS NULL OR output_tokens >= 0",
            name="ck_evaluation_results_output_tokens",
        ),
        CheckConstraint(
            "estimated_cost_usd IS NULL OR (estimated_cost_usd >= 0 "
            "AND estimated_cost_usd < 'Infinity'::numeric)",
            name="ck_evaluation_results_estimated_cost",
        ),
        CheckConstraint(
            "jsonb_typeof(additional_metadata) = 'object'",
            name="ck_evaluation_results_metadata_object",
        ),
        CheckConstraint(
            "isfinite(created_at)", name="ck_evaluation_results_created_at_finite"
        ),
    )

    job_id: Mapped[PythonUUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "evaluation_jobs.id",
            ondelete="CASCADE",
            name="fk_evaluation_results_job_id_evaluation_jobs",
        ),
        primary_key=True,
    )
    relevance_score: Mapped[float | None] = mapped_column(DOUBLE_PRECISION)
    faithfulness_score: Mapped[float | None] = mapped_column(DOUBLE_PRECISION)
    processing_latency_ms: Mapped[float | None] = mapped_column(DOUBLE_PRECISION)
    input_tokens: Mapped[int | None] = mapped_column(BigInteger)
    output_tokens: Mapped[int | None] = mapped_column(BigInteger)
    estimated_cost_usd: Mapped[Decimal | None] = mapped_column(Numeric(20, 10))
    evaluator_name: Mapped[str | None] = mapped_column(Text)
    evaluator_version: Mapped[str | None] = mapped_column(Text)
    model: Mapped[str | None] = mapped_column(Text)
    pricing_version: Mapped[str | None] = mapped_column(Text)
    additional_metadata: Mapped[dict[str, object]] = mapped_column(
        JSONB(none_as_null=True), default=dict, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("clock_timestamp()")
    )
    job: Mapped[EvaluationJob] = relationship(back_populates="result", lazy="raise")


class EvaluationOutbox(Base):
    """Identifier-only delivery intent and neutral reconciliation metadata."""

    __tablename__ = "evaluation_outbox"
    __table_args__ = (
        UniqueConstraint(
            "job_id", "delivery_generation", name="uq_evaluation_outbox_job_generation"
        ),
        CheckConstraint(
            "delivery_generation >= 1", name="ck_evaluation_outbox_generation"
        ),
        CheckConstraint(
            "event_type = 'evaluation_requested' AND schema_version = 1",
            name="ck_evaluation_outbox_event",
        ),
        CheckConstraint(
            "publication_attempts >= 0", name="ck_evaluation_outbox_attempts"
        ),
        CheckConstraint(
            "reconciliation_failures >= 0",
            name="ck_evaluation_outbox_reconciliation_failures",
        ),
        CheckConstraint(
            "redelivery_count >= 0", name="ck_evaluation_outbox_redelivery_count"
        ),
        CheckConstraint(
            "next_reconciliation_at IS NULL OR isfinite(next_reconciliation_at)",
            name="ck_evaluation_outbox_next_reconciliation_finite",
        ),
        CheckConstraint(
            "redis_message_id IS NULL OR CASE WHEN redis_message_id ~ "
            "'^(0|[1-9][0-9]{0,19})-(0|[1-9][0-9]{0,19})$' THEN "
            "redis_message_id <> '0-0' AND "
            "split_part(redis_message_id, '-', 1)::numeric <= 18446744073709551615 "
            "AND split_part(redis_message_id, '-', 2)::numeric <= "
            "18446744073709551615 ELSE FALSE END",
            name="ck_evaluation_outbox_redis_message_id",
        ),
        CheckConstraint(
            "isfinite(created_at) AND isfinite(available_at) AND "
            "available_at >= created_at "
            "AND (published_at IS NULL OR (isfinite(published_at) "
            "AND published_at >= created_at))",
            name="ck_evaluation_outbox_timestamps",
        ),
        CheckConstraint(
            "(dispatch_token IS NULL AND dispatcher_id IS NULL AND "
            "dispatch_lease_expires_at IS NULL) OR "
            "(dispatch_token IS NOT NULL AND dispatcher_id IS NOT NULL "
            "AND dispatch_lease_expires_at IS NOT NULL AND "
            "isfinite(dispatch_lease_expires_at) "
            "AND dispatch_lease_expires_at >= created_at "
            "AND char_length(btrim(dispatcher_id)) BETWEEN 1 AND 128)",
            name="ck_evaluation_outbox_lease",
        ),
        CheckConstraint(
            "last_error_code IS NULL OR last_error_code ~ '^[a-z][a-z0-9_]{0,63}$'",
            name="ck_evaluation_outbox_error_code",
        ),
        Index(
            "ix_evaluation_outbox_due",
            "available_at",
            "id",
            postgresql_where=text("published_at IS NULL"),
        ),
        Index(
            "ix_evaluation_outbox_published",
            "published_at",
            "job_id",
            postgresql_where=text("published_at IS NOT NULL"),
        ),
        Index(
            "ix_evaluation_outbox_reconciliation_due",
            "next_reconciliation_at",
            "id",
            postgresql_where=text(
                "published_at IS NOT NULL AND next_reconciliation_at IS NOT NULL"
            ),
        ),
    )

    id: Mapped[PythonUUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    job_id: Mapped[PythonUUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "evaluation_jobs.id",
            ondelete="CASCADE",
            name="fk_evaluation_outbox_job_id_evaluation_jobs",
        ),
    )
    delivery_generation: Mapped[int] = mapped_column(Integer, server_default=text("1"))
    event_type: Mapped[str] = mapped_column(
        Text, server_default=text("'evaluation_requested'")
    )
    schema_version: Mapped[int] = mapped_column(Integer, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("clock_timestamp()")
    )
    available_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("clock_timestamp()")
    )
    published_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    publication_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    dispatch_token: Mapped[PythonUUID | None] = mapped_column(UUID(as_uuid=True))
    dispatcher_id: Mapped[str | None] = mapped_column(String(128))
    dispatch_lease_expires_at: Mapped[datetime | None] = mapped_column(
        TIMESTAMP(timezone=True)
    )
    last_error_code: Mapped[str | None] = mapped_column(String(64))
    redis_message_id: Mapped[str | None] = mapped_column(String(41))
    next_reconciliation_at: Mapped[datetime | None] = mapped_column(
        TIMESTAMP(timezone=True)
    )
    reconciliation_failures: Mapped[int] = mapped_column(
        Integer, server_default=text("0")
    )
    redelivery_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))


class EvaluationAttempt(Base):
    """Future worker attempt history, separate from final measurements."""

    __tablename__ = "evaluation_attempts"
    __table_args__ = (
        UniqueConstraint(
            "job_id", "attempt_number", name="uq_evaluation_attempts_job_number"
        ),
        UniqueConstraint("claim_token", name="uq_evaluation_attempts_claim_token"),
        CheckConstraint(
            "attempt_number >= 1 AND delivery_generation >= 1",
            name="ck_evaluation_attempts_numbers",
        ),
        CheckConstraint(
            "char_length(btrim(worker_id)) BETWEEN 1 AND 128",
            name="ck_evaluation_attempts_worker",
        ),
        CheckConstraint(
            "(status = 'processing' AND finished_at IS NULL AND "
            "error_code IS NULL) OR "
            "(status = 'completed' AND finished_at IS NOT NULL AND "
            "error_code IS NULL) OR "
            "(status IN ('failed', 'abandoned') AND finished_at IS NOT NULL)",
            name="ck_evaluation_attempts_status",
        ),
        CheckConstraint(
            "isfinite(started_at) AND isfinite(heartbeat_at) AND "
            "heartbeat_at >= started_at "
            "AND (finished_at IS NULL OR (isfinite(finished_at) AND "
            "finished_at >= heartbeat_at))",
            name="ck_evaluation_attempts_timestamps",
        ),
        CheckConstraint(
            "error_code IS NULL OR error_code ~ '^[a-z][a-z0-9_]{0,63}$'",
            name="ck_evaluation_attempts_error_code",
        ),
    )

    id: Mapped[PythonUUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    job_id: Mapped[PythonUUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "evaluation_jobs.id",
            ondelete="CASCADE",
            name="fk_evaluation_attempts_job_id_evaluation_jobs",
        ),
    )
    attempt_number: Mapped[int] = mapped_column(Integer)
    delivery_generation: Mapped[int] = mapped_column(Integer)
    claim_token: Mapped[PythonUUID] = mapped_column(UUID(as_uuid=True))
    worker_id: Mapped[str] = mapped_column(String(128))
    status: Mapped[str] = mapped_column(Text, server_default=text("'processing'"))
    started_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("clock_timestamp()")
    )
    heartbeat_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("clock_timestamp()")
    )
    finished_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(64))

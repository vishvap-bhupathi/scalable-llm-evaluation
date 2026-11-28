"""Bounded PostgreSQL recovery SQL; callers own the transaction."""

from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import exists, func, select, text, update
from sqlalchemy.orm import Session

from llm_eval.db.models import (
    EvaluationAttempt,
    EvaluationJob,
    EvaluationOutbox,
    EvaluationResult,
)


def expired_jobs(session: Session, limit: int) -> list[EvaluationJob]:
    session.execute(text("SET LOCAL lock_timeout = '1000ms'"))
    session.execute(text("SET LOCAL statement_timeout = '2000ms'"))
    return list(
        session.scalars(
            select(EvaluationJob)
            .where(
                EvaluationJob.status == "processing",
                EvaluationJob.claim_token.is_not(None),
                EvaluationJob.lease_expires_at <= func.clock_timestamp(),
            )
            .order_by(EvaluationJob.lease_expires_at, EvaluationJob.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        ).all()
    )


def recover_job(
    session: Session, job: EvaluationJob, *, retry: bool, delay: float
) -> datetime | None:
    """Recheck ownership under the job lock; return DB time only on success."""
    now = session.scalar(select(func.clock_timestamp()))
    values = dict(
        status="queued" if retry else "failed",
        state_version=EvaluationJob.state_version + 1,
        claim_token=None,
        worker_id=None,
        lease_expires_at=None,
        next_attempt_at=now + timedelta(seconds=delay) if retry else None,
        started_at=None if retry else job.started_at,
        finished_at=None if retry else now,
        error_code=None if retry else "execution_attempts_exhausted",
        error_message=None
        if retry
        else "Evaluation could not finish within the allowed attempts.",
    )
    if retry:
        values["delivery_generation"] = EvaluationJob.delivery_generation + 1
    changed = session.execute(
        update(EvaluationJob)
        .where(
            EvaluationJob.id == job.id,
            EvaluationJob.status == "processing",
            EvaluationJob.claim_token == job.claim_token,
            EvaluationJob.state_version == job.state_version,
            EvaluationJob.attempt_count == job.attempt_count,
            EvaluationJob.delivery_generation == job.delivery_generation,
            EvaluationJob.lease_expires_at <= func.clock_timestamp(),
            ~exists(
                select(EvaluationResult.job_id).where(EvaluationResult.job_id == job.id)
            ),
        )
        .values(**values)
        .returning(EvaluationJob.id)
        .execution_options(synchronize_session=False)
    ).scalar_one_or_none()
    return now if changed is not None else None


def abandon_attempt(session: Session, job: EvaluationJob, now: datetime) -> bool:
    return (
        session.execute(
            update(EvaluationAttempt)
            .where(
                EvaluationAttempt.job_id == job.id,
                EvaluationAttempt.claim_token == job.claim_token,
                EvaluationAttempt.attempt_number == job.attempt_count,
                EvaluationAttempt.delivery_generation == job.delivery_generation,
                EvaluationAttempt.worker_id == job.worker_id,
                EvaluationAttempt.status == "processing",
            )
            .values(
                status="abandoned", finished_at=now, error_code="worker_lease_expired"
            )
            .returning(EvaluationAttempt.id)
        ).scalar_one_or_none()
        is not None
    )


def insert_retry_event(
    session: Session, job_id: UUID, generation: int, now: datetime, delay: float
) -> None:
    session.add(
        EvaluationOutbox(
            job_id=job_id,
            delivery_generation=generation,
            created_at=now,
            available_at=now + timedelta(seconds=delay),
        )
    )
    session.flush()

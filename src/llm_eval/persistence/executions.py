"""Short worker SQL operations; callers own transactions and lifecycle policy."""

from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, select, text, update
from sqlalchemy.orm import Session

from llm_eval.db.models import EvaluationAttempt, EvaluationJob, EvaluationOutbox
from llm_eval.dispatch.contracts import EventEnvelope


def lock_job(session: Session, job_id: UUID) -> EvaluationJob | None:
    return session.scalars(
        select(EvaluationJob).where(EvaluationJob.id == job_id).with_for_update()
    ).one_or_none()


def event_matches(session: Session, event: EventEnvelope) -> bool:
    # Publication recording can legitimately lag the worker receiving XADD.
    return (
        session.scalar(
            select(EvaluationOutbox.id).where(
                EvaluationOutbox.id == event.event_id,
                EvaluationOutbox.job_id == event.job_id,
                EvaluationOutbox.delivery_generation == event.delivery_generation,
                EvaluationOutbox.schema_version == event.schema_version,
                EvaluationOutbox.event_type == "evaluation_requested",
            )
        )
        is not None
    )


def eligible_now(session: Session, job: EvaluationJob) -> bool:
    return job.next_attempt_at is None or bool(
        session.scalar(select(func.clock_timestamp() >= job.next_attempt_at))
    )


def start_attempt(
    session: Session,
    job: EvaluationJob,
    worker_id: str,
    lease_seconds: float,
    execution_timeout_seconds: float = 120,
) -> UUID:
    token = uuid4()
    job.attempt_count += 1
    job.claim_token = token
    job.worker_id = worker_id
    job.lease_expires_at = func.least(
        func.clock_timestamp() + timedelta(seconds=lease_seconds),
        job.started_at + timedelta(seconds=execution_timeout_seconds),
    )
    session.add(
        EvaluationAttempt(
            job_id=job.id,
            attempt_number=job.attempt_count,
            delivery_generation=job.delivery_generation,
            claim_token=token,
            worker_id=worker_id,
            started_at=job.started_at,
            heartbeat_at=job.started_at,
        )
    )
    session.flush()
    return token


def finish_attempt(
    session: Session,
    job_id: UUID,
    token: UUID,
    status: str,
    finished_at: datetime,
    error_code: str | None = None,
) -> bool:
    return (
        session.execute(
            update(EvaluationAttempt)
            .where(
                EvaluationAttempt.job_id == job_id,
                EvaluationAttempt.claim_token == token,
                EvaluationAttempt.status == "processing",
            )
            .values(status=status, finished_at=finished_at, error_code=error_code)
            .returning(EvaluationAttempt.id)
        ).scalar_one_or_none()
        is not None
    )


def heartbeat(
    session: Session,
    job_id: UUID,
    token: UUID,
    version: int,
    deadline: datetime,
    lease_seconds: float,
    execution_timeout_seconds: float = 120,
) -> datetime | None:
    """Serialize with finalization, then atomically renew job and attempt timestamps."""
    # Bound lock waiting and SQL work; these settings last only this transaction.
    session.execute(text("SET LOCAL lock_timeout = '1000ms'"))
    session.execute(text("SET LOCAL statement_timeout = '2000ms'"))
    if lock_job(session, job_id) is None:
        return None
    started_at = session.execute(
        select(EvaluationAttempt.started_at)
        .where(
            EvaluationAttempt.job_id == job_id,
            EvaluationAttempt.claim_token == token,
            EvaluationAttempt.status == "processing",
        )
        .with_for_update()
    ).scalar_one_or_none()
    if started_at is None:
        return None
    deadline = min(deadline, started_at + timedelta(seconds=execution_timeout_seconds))
    now = session.scalar(select(func.clock_timestamp()))
    expires = session.execute(
        update(EvaluationJob)
        .where(
            EvaluationJob.id == job_id,
            EvaluationJob.status == "processing",
            EvaluationJob.claim_token == token,
            EvaluationJob.state_version == version,
            EvaluationJob.lease_expires_at > func.clock_timestamp(),
            func.clock_timestamp() < deadline,
        )
        .values(
            lease_expires_at=func.least(
                deadline,
                func.greatest(
                    EvaluationJob.lease_expires_at,
                    func.clock_timestamp() + timedelta(seconds=lease_seconds),
                ),
            )
        )
        .returning(EvaluationJob.lease_expires_at)
    ).scalar_one_or_none()
    if expires is None:
        return None
    attempt = session.execute(
        update(EvaluationAttempt)
        .where(
            EvaluationAttempt.job_id == job_id,
            EvaluationAttempt.claim_token == token,
            EvaluationAttempt.status == "processing",
            EvaluationAttempt.started_at < deadline,
        )
        .values(heartbeat_at=now)
        .returning(EvaluationAttempt.id)
    ).scalar_one_or_none()
    if attempt is None:
        # The service must reject this so the lease update rolls back as well.
        return None
    return expires

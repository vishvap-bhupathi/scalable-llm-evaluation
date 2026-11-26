"""SQL operations without independent commits or lifecycle policy decisions."""

from uuid import UUID

from sqlalchemy import exists, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from llm_eval.db.models import EvaluationJob, EvaluationOutbox, EvaluationResult


def insert_initial_outbox(session: Session, job_id: UUID) -> None:
    """Flush delivery intent in the caller's job-creation transaction."""
    session.add(EvaluationOutbox(job_id=job_id, delivery_generation=1))
    session.flush()


def insert_job(session: Session, values: dict[str, object]) -> UUID | None:
    statement = insert(EvaluationJob).values(**values)
    if values.get("idempotency_key") is not None:
        statement = statement.on_conflict_do_nothing(
            constraint="uq_evaluation_jobs_idempotency_key"
        )
    return session.execute(statement.returning(EvaluationJob.id)).scalar_one_or_none()


def get_job(session: Session, job_id: UUID) -> EvaluationJob | None:
    return session.get(EvaluationJob, job_id)


def get_by_key(session: Session, key: str) -> EvaluationJob | None:
    return session.scalars(
        select(EvaluationJob).where(EvaluationJob.idempotency_key == key)
    ).one_or_none()


def get_result(session: Session, job_id: UUID) -> EvaluationResult | None:
    return session.scalars(
        select(EvaluationResult)
        .join(EvaluationJob)
        .where(EvaluationResult.job_id == job_id, EvaluationJob.status == "completed")
    ).one_or_none()


def transition(
    session: Session,
    job_id: UUID,
    expected_version: int,
    allowed_states: tuple[str, ...],
    target: str,
    error: tuple[str, str] | None = None,
    *,
    claim_token: UUID | None = None,
) -> EvaluationJob | None:
    """Compare-and-swap locks the matching job row until the caller commits."""
    values: dict[str, object] = {
        "status": target,
        "state_version": EvaluationJob.state_version + 1,
    }
    if target == "processing":
        values["started_at"] = func.clock_timestamp()
        values["next_attempt_at"] = None
    else:
        values["finished_at"] = func.clock_timestamp()
    if error is not None:
        values.update(error_code=error[0], error_message=error[1])
    if claim_token is not None:
        values.update(claim_token=None, worker_id=None, lease_expires_at=None)
    no_result = ~exists(
        select(EvaluationResult.job_id).where(
            EvaluationResult.job_id == EvaluationJob.id
        )
    )
    statement = (
        update(EvaluationJob)
        .where(
            EvaluationJob.id == job_id,
            EvaluationJob.status.in_(allowed_states),
            EvaluationJob.state_version == expected_version,
            no_result,
            EvaluationJob.claim_token.is_(None)
            if claim_token is None
            else (
                (EvaluationJob.claim_token == claim_token)
                & (EvaluationJob.lease_expires_at > func.clock_timestamp())
            ),
        )
        .values(**values)
        .returning(EvaluationJob)
    )
    return session.scalars(statement).one_or_none()


def insert_result(session: Session, values: dict[str, object]) -> EvaluationResult:
    result = EvaluationResult(**values)
    session.add(result)
    session.flush()
    return result

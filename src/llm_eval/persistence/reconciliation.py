"""PostgreSQL-only reconciliation SQL; the service owns short transactions."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import exists, func, or_, select, text, update
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from llm_eval.db.models import EvaluationJob, EvaluationOutbox, EvaluationResult
from llm_eval.dispatch.contracts import EventEnvelope


@dataclass(frozen=True)
class ReconciliationReservation:
    envelope: EventEnvelope
    token: UUID
    owner: str
    job_version: int
    published_at: datetime
    lease_expires_at: datetime
    redis_message_id: str | None


def timeouts(session: Session) -> None:
    session.execute(text("SET LOCAL lock_timeout = '1000ms'"))
    session.execute(text("SET LOCAL statement_timeout = '2000ms'"))


def job_eligible(attempt_limit: int) -> tuple[ColumnElement[bool], ...]:
    return (
        EvaluationJob.status == "queued",
        EvaluationJob.claim_token.is_(None),
        EvaluationJob.worker_id.is_(None),
        EvaluationJob.lease_expires_at.is_(None),
        EvaluationJob.attempt_count < attempt_limit,
        or_(
            EvaluationJob.next_attempt_at.is_(None),
            EvaluationJob.next_attempt_at <= func.clock_timestamp(),
        ),
        ~exists(
            select(EvaluationResult.job_id).where(
                EvaluationResult.job_id == EvaluationJob.id
            )
        ),
    )


def event_due(age_seconds: float) -> tuple[ColumnElement[bool], ...]:
    return (
        EvaluationOutbox.published_at.is_not(None),
        EvaluationOutbox.published_at
        <= func.clock_timestamp() - timedelta(seconds=age_seconds),
        EvaluationOutbox.available_at <= func.clock_timestamp(),
        or_(
            EvaluationOutbox.next_reconciliation_at.is_(None),
            EvaluationOutbox.next_reconciliation_at <= func.clock_timestamp(),
        ),
    )


def reservable(age_seconds: float) -> tuple[ColumnElement[bool], ...]:
    return (
        *event_due(age_seconds),
        or_(
            EvaluationOutbox.dispatch_token.is_(None),
            EvaluationOutbox.dispatch_lease_expires_at <= func.clock_timestamp(),
        ),
    )


def reserve_batch(
    session: Session,
    owner: str,
    batch_size: int,
    lease_seconds: float,
    age_seconds: float,
    attempt_limit: int,
) -> list[ReconciliationReservation]:
    timeouts(session)
    candidate_event = exists(
        select(EvaluationOutbox.id).where(
            EvaluationOutbox.job_id == EvaluationJob.id,
            EvaluationOutbox.delivery_generation == EvaluationJob.delivery_generation,
            *reservable(age_seconds),
        )
    )
    jobs = session.execute(
        select(
            EvaluationJob.id,
            EvaluationJob.state_version,
            EvaluationJob.delivery_generation,
        )
        .where(*job_eligible(attempt_limit), candidate_event)
        .order_by(EvaluationJob.submitted_at, EvaluationJob.id)
        .limit(batch_size)
        .with_for_update(of=EvaluationJob, skip_locked=True)
    ).all()
    reservations = []
    for job in jobs:
        # Same job-before-outbox order as conditional operations and job recovery.
        event = session.scalars(
            select(EvaluationOutbox)
            .where(
                EvaluationOutbox.job_id == job.id,
                EvaluationOutbox.delivery_generation == job.delivery_generation,
                *reservable(age_seconds),
            )
            .with_for_update(skip_locked=True)
        ).one_or_none()
        if event is None:
            continue
        event.dispatch_token = uuid4()
        event.dispatcher_id = owner
        event.dispatch_lease_expires_at = func.clock_timestamp() + timedelta(
            seconds=lease_seconds
        )
        session.flush()
        session.refresh(event, attribute_names=["dispatch_lease_expires_at"])
        reservations.append(
            ReconciliationReservation(
                EventEnvelope(
                    event_id=event.id,
                    job_id=event.job_id,
                    delivery_generation=event.delivery_generation,
                    schema_version=event.schema_version,
                ),
                event.dispatch_token,
                owner,
                job.state_version,
                event.published_at,
                event.dispatch_lease_expires_at,
                event.redis_message_id,
            )
        )
    return reservations


def owned_predicates(
    reservation: ReconciliationReservation, age_seconds: float
) -> tuple[ColumnElement[bool], ...]:
    return (
        EvaluationOutbox.id == reservation.envelope.event_id,
        EvaluationOutbox.job_id == reservation.envelope.job_id,
        EvaluationOutbox.delivery_generation
        == reservation.envelope.delivery_generation,
        EvaluationOutbox.schema_version == reservation.envelope.schema_version,
        EvaluationOutbox.dispatch_token == reservation.token,
        EvaluationOutbox.dispatcher_id == reservation.owner,
        EvaluationOutbox.dispatch_lease_expires_at > func.clock_timestamp(),
        EvaluationOutbox.published_at == reservation.published_at,
        *event_due(age_seconds),
    )


def lock_owned(
    session: Session,
    reservation: ReconciliationReservation,
    age_seconds: float,
    attempt_limit: int,
) -> EvaluationOutbox | None:
    timeouts(session)
    job_id = session.scalar(
        select(EvaluationJob.id)
        .where(
            EvaluationJob.id == reservation.envelope.job_id,
            EvaluationJob.state_version == reservation.job_version,
            EvaluationJob.delivery_generation
            == reservation.envelope.delivery_generation,
            *job_eligible(attempt_limit),
        )
        .with_for_update(skip_locked=True)
    )
    if job_id is None:
        return None
    return session.scalars(
        select(EvaluationOutbox)
        .where(*owned_predicates(reservation, age_seconds))
        .with_for_update(skip_locked=True)
    ).one_or_none()


def update_owned(
    session: Session,
    reservation: ReconciliationReservation,
    age_seconds: float,
    values: dict[str, object],
) -> bool:
    """Caller holds job then event locks; expiry is rechecked at the final write."""
    return (
        session.execute(
            update(EvaluationOutbox)
            .where(*owned_predicates(reservation, age_seconds))
            .values(**values)
            .returning(EvaluationOutbox.id)
            .execution_options(synchronize_session=False)
        ).scalar_one_or_none()
        is not None
    )

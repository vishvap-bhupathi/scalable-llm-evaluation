"""Outbox SQL only; transaction ownership belongs to the dispatcher."""

from datetime import timedelta
from uuid import uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.orm import Session

from llm_eval.db.models import EvaluationOutbox
from llm_eval.dispatch.contracts import (
    ClaimedEvent,
    EventEnvelope,
    normalize_message_id,
)


def claim_due(
    session: Session, dispatcher_id: str, batch_size: int, lease_seconds: float
) -> list[ClaimedEvent]:
    statement = (
        select(EvaluationOutbox)
        .where(
            EvaluationOutbox.published_at.is_(None),
            EvaluationOutbox.available_at <= func.clock_timestamp(),
            or_(
                EvaluationOutbox.dispatch_token.is_(None),
                EvaluationOutbox.dispatch_lease_expires_at <= func.clock_timestamp(),
            ),
        )
        .order_by(EvaluationOutbox.available_at, EvaluationOutbox.id)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    claimed = []
    for event in session.scalars(statement).all():
        event.dispatch_token = uuid4()
        event.dispatcher_id = dispatcher_id
        event.dispatch_lease_expires_at = func.clock_timestamp() + timedelta(
            seconds=lease_seconds
        )
        event.publication_attempts += 1
        claimed.append(
            ClaimedEvent(
                envelope=EventEnvelope(
                    event_id=event.id,
                    job_id=event.job_id,
                    delivery_generation=event.delivery_generation,
                    schema_version=event.schema_version,
                ),
                token=event.dispatch_token,
                dispatcher_id=dispatcher_id,
                publication_attempt=event.publication_attempts,
            )
        )
    session.flush()
    return claimed


def owned_update(claim: ClaimedEvent):
    return update(EvaluationOutbox).where(
        EvaluationOutbox.id == claim.envelope.event_id,
        EvaluationOutbox.job_id == claim.envelope.job_id,
        EvaluationOutbox.delivery_generation == claim.envelope.delivery_generation,
        EvaluationOutbox.schema_version == claim.envelope.schema_version,
        EvaluationOutbox.dispatch_token == claim.token,
        EvaluationOutbox.dispatcher_id == claim.dispatcher_id,
        EvaluationOutbox.published_at.is_(None),
        EvaluationOutbox.dispatch_lease_expires_at > func.clock_timestamp(),
    )


def refresh_lease(session: Session, claim: ClaimedEvent, seconds: float) -> bool:
    """Fence expired batch claims before their turn to publish; never resurrect one."""
    return (
        session.execute(
            owned_update(claim)
            .values(
                dispatch_lease_expires_at=func.clock_timestamp()
                + timedelta(seconds=seconds)
            )
            .returning(EvaluationOutbox.id)
        ).scalar_one_or_none()
        is not None
    )


def mark_published(session: Session, claim: ClaimedEvent, message_id: str) -> bool:
    message_id = normalize_message_id(message_id)
    return (
        session.execute(
            owned_update(claim)
            .values(
                published_at=func.clock_timestamp(),
                redis_message_id=message_id,
                dispatch_token=None,
                dispatcher_id=None,
                dispatch_lease_expires_at=None,
                last_error_code=None,
            )
            .returning(EvaluationOutbox.id)
        ).scalar_one_or_none()
        is not None
    )


def defer_publication(session: Session, claim: ClaimedEvent, delay: float) -> bool:
    return (
        session.execute(
            owned_update(claim)
            .values(
                available_at=func.clock_timestamp() + timedelta(seconds=delay),
                dispatch_token=None,
                dispatcher_id=None,
                dispatch_lease_expires_at=None,
                last_error_code="redis_publication_failed",
            )
            .returning(EvaluationOutbox.id)
        ).scalar_one_or_none()
        is not None
    )

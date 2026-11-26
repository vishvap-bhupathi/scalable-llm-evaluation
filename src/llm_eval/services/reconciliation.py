"""Short database reservations/fencing only; no Redis client or reconciliation loop."""

import math
from datetime import timedelta
from random import uniform
from typing import Annotated, Callable, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator
from sqlalchemy import func
from sqlalchemy.orm import Session, sessionmaker

from llm_eval.db.models import EvaluationOutbox
from llm_eval.persistence import reconciliation as repository
from llm_eval.persistence.reconciliation import ReconciliationReservation
from llm_eval.services.jobs import LifecycleConflict
from llm_eval.services.recovery import MAX_EXECUTION_ATTEMPTS

INTEGER_MAX = 2**31 - 1


class ReconciliationSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    reconciler_id: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)
    ]
    batch_size: Annotated[int, Field(strict=True, ge=1, le=100)] = 10
    publication_age_seconds: Annotated[
        float, Field(ge=1, le=86400, allow_inf_nan=False)
    ] = 300
    lease_seconds: Annotated[float, Field(ge=5, le=300, allow_inf_nan=False)] = 30
    cooldown_seconds: Annotated[float, Field(ge=1, le=3600, allow_inf_nan=False)] = 60
    backoff_base_seconds: Annotated[
        float, Field(ge=1, le=3600, allow_inf_nan=False)
    ] = 5
    backoff_cap_seconds: Annotated[float, Field(ge=1, le=3600, allow_inf_nan=False)] = (
        300
    )

    @model_validator(mode="after")
    def ordered_backoff(self) -> Self:
        if self.backoff_base_seconds > self.backoff_cap_seconds:
            raise ValueError("backoff base must not exceed cap")
        return self


class ReconciliationService:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        settings: ReconciliationSettings,
        *,
        jitter: Callable[[float, float], float] = uniform,
    ) -> None:
        self.sessions = sessions
        self.settings = settings
        self.jitter = jitter

    def reserve_batch(self) -> list[ReconciliationReservation]:
        s = self.settings
        with self.sessions.begin() as session:
            return repository.reserve_batch(
                session,
                s.reconciler_id,
                s.batch_size,
                s.lease_seconds,
                s.publication_age_seconds,
                MAX_EXECUTION_ATTEMPTS,
            )

    def _locked(
        self, session: Session, reservation: ReconciliationReservation
    ) -> EvaluationOutbox | None:
        return repository.lock_owned(
            session,
            reservation,
            self.settings.publication_age_seconds,
            MAX_EXECUTION_ATTEMPTS,
        )

    def revalidate(self, reservation: ReconciliationReservation) -> bool:
        """Check at database query time; do not renew or resurrect the lease."""
        if reservation.owner != self.settings.reconciler_id:
            return False
        with self.sessions.begin() as session:
            return self._locked(session, reservation) is not None

    def failure_delay(self, failures: int) -> float:
        if type(failures) is not int or failures < 0:
            raise ValueError("failure count must be a nonnegative integer")
        cap = min(
            self.settings.backoff_cap_seconds,
            self.settings.backoff_base_seconds * 2 ** min(failures, 30),
        )
        delay = self.jitter(1.0, cap)
        if not math.isfinite(delay) or not 1 <= delay <= cap:
            raise ValueError("backoff jitter must remain within its bounds")
        return delay

    def defer(self, reservation: ReconciliationReservation) -> bool:
        """Record an inspection outage; caller provides no raw error text."""
        if reservation.owner != self.settings.reconciler_id:
            return False
        with self.sessions.begin() as session:
            event = self._locked(session, reservation)
            if event is None:
                return False
            if event.reconciliation_failures >= INTEGER_MAX:
                raise LifecycleConflict("reconciliation failure counter exhausted")
            delay = self.failure_delay(event.reconciliation_failures)
            return self._update(
                session,
                reservation,
                {
                    **self._released(),
                    "reconciliation_failures": EvaluationOutbox.reconciliation_failures
                    + 1,
                    "next_reconciliation_at": func.clock_timestamp()
                    + timedelta(seconds=delay),
                    "last_error_code": "redis_inspection_failed",
                },
            )

    def release(self, reservation: ReconciliationReservation) -> bool:
        """Release a successfully inspected reservation with a nonzero cooldown."""
        if reservation.owner != self.settings.reconciler_id:
            return False
        with self.sessions.begin() as session:
            if self._locked(session, reservation) is None:
                return False
            return self._update(
                session,
                reservation,
                {
                    **self._released(),
                    "reconciliation_failures": 0,
                    "next_reconciliation_at": func.clock_timestamp()
                    + timedelta(seconds=self.settings.cooldown_seconds),
                    "last_error_code": None,
                },
            )

    def rearm(self, reservation: ReconciliationReservation) -> bool:
        """Schedule notification redelivery on the SAME event and generation."""
        if reservation.owner != self.settings.reconciler_id:
            return False
        with self.sessions.begin() as session:
            event = self._locked(session, reservation)
            if event is None:
                return False
            if event.redelivery_count >= INTEGER_MAX:
                raise LifecycleConflict("redelivery counter exhausted")
            return self._update(
                session,
                reservation,
                {
                    **self._released(),
                    "published_at": None,
                    "available_at": func.clock_timestamp(),
                    "redelivery_count": EvaluationOutbox.redelivery_count + 1,
                    "reconciliation_failures": 0,
                    "next_reconciliation_at": func.clock_timestamp()
                    + timedelta(seconds=self.settings.cooldown_seconds),
                    "last_error_code": None,
                },
            )

    @staticmethod
    def _released() -> dict[str, object]:
        return {
            "dispatch_token": None,
            "dispatcher_id": None,
            "dispatch_lease_expires_at": None,
        }

    def _update(
        self,
        session: Session,
        reservation: ReconciliationReservation,
        values: dict[str, object],
    ) -> bool:
        return repository.update_owned(
            session, reservation, self.settings.publication_age_seconds, values
        )

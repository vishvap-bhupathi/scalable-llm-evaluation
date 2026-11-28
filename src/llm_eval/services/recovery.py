"""One bounded recovery transaction; no Redis access, scheduler, or inference."""

import math
from dataclasses import dataclass
from random import uniform
from typing import Annotated, Callable, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy.orm import Session, sessionmaker

from llm_eval.persistence import recovery
from llm_eval.services.jobs import LifecycleConflict

MAX_EXECUTION_ATTEMPTS = 3


class RecoverySettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    batch_size: Annotated[int, Field(strict=True, ge=1, le=100)] = 20
    base_delay_seconds: Annotated[float, Field(ge=1, le=3600, allow_inf_nan=False)] = 5
    max_delay_seconds: Annotated[float, Field(ge=1, le=3600, allow_inf_nan=False)] = 300

    @model_validator(mode="after")
    def ordered_delays(self) -> Self:
        if self.base_delay_seconds > self.max_delay_seconds:
            raise ValueError("base retry delay must not exceed the cap")
        return self


@dataclass(frozen=True)
class RecoveryOutcome:
    job_id: UUID
    outcome: Literal["retry_scheduled", "attempts_exhausted"]
    delivery_generation: int


class RecoveryService:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        settings: RecoverySettings | None = None,
        *,
        jitter: Callable[[float, float], float] = uniform,
    ) -> None:
        self.sessions = sessions
        self.settings = settings or RecoverySettings()
        self.jitter = jitter

    def retry_delay(self, attempt_count: int) -> float:
        if attempt_count not in (1, 2):
            raise ValueError("only the first two abandoned attempts may retry")
        cap = min(
            self.settings.max_delay_seconds,
            self.settings.base_delay_seconds * 2 ** (attempt_count - 1),
        )
        delay = self.jitter(0, cap)
        if not math.isfinite(delay) or not 0 <= delay <= cap:
            raise ValueError("retry jitter must remain within its bounds")
        return delay

    def recover_once(self) -> list[RecoveryOutcome]:
        """Commit the entire bounded batch or roll it back on any inconsistency."""
        outcomes = []
        with self.sessions.begin() as session:
            for job in recovery.expired_jobs(session, self.settings.batch_size):
                if job.attempt_count < 1:
                    raise LifecycleConflict("expired job has no execution attempt")
                retry = job.attempt_count < MAX_EXECUTION_ATTEMPTS
                delay = self.retry_delay(job.attempt_count) if retry else 0
                now = recovery.recover_job(session, job, retry=retry, delay=delay)
                if now is None:
                    raise LifecycleConflict(
                        "expired job state changed or is inconsistent"
                    )
                if not recovery.abandon_attempt(session, job, now):
                    raise LifecycleConflict(
                        "expired execution attempt is missing or stale"
                    )
                generation = job.delivery_generation + int(retry)
                if retry:
                    recovery.insert_retry_event(session, job.id, generation, now, delay)
                outcomes.append(
                    RecoveryOutcome(
                        job.id,
                        "retry_scheduled" if retry else "attempts_exhausted",
                        generation,
                    )
                )
        return outcomes

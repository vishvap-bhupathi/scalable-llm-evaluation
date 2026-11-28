"""Explicit, bounded supervisor ticks; no scheduler, thread, or daemon is spawned."""

import math
from threading import Lock
from time import monotonic
from typing import Annotated, Callable
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.exc import SQLAlchemyError

from llm_eval.services.jobs import LifecycleConflict
from llm_eval.services.worker_jobs import WorkerClaim, WorkerJobService


class HeartbeatSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    interval_seconds: Annotated[float, Field(ge=1, le=300, allow_inf_nan=False)] = 10
    lease_seconds: Annotated[float, Field(ge=5, le=3600, allow_inf_nan=False)] = 60


class HeartbeatController:
    """An external bounded supervisor may call tick while run_once evaluates."""

    def __init__(
        self,
        jobs: WorkerJobService,
        settings: HeartbeatSettings | None = None,
        *,
        clock: Callable[[], float] = monotonic,
    ):
        self.jobs = jobs
        self.settings = settings or HeartbeatSettings()
        if self.settings.interval_seconds >= self.settings.lease_seconds:
            raise ValueError("heartbeat interval must be shorter than the lease")
        self.clock = clock
        self.last_database_error: SQLAlchemyError | None = None
        self._lock = Lock()
        self._claim: WorkerClaim | None = None
        self._next_due = 0.0
        self._remaining = 0

    def activate(self, claim: WorkerClaim) -> None:
        if claim.execution_deadline is None or claim.job.started_at is None:
            raise ValueError("heartbeat requires a deadline-bearing processing claim")
        duration = (claim.execution_deadline - claim.job.started_at).total_seconds()
        if not 0 < duration <= 3600:
            raise ValueError("invalid execution deadline")
        with self._lock:
            if self._claim is not None:
                raise ValueError("heartbeat controller already has an active claim")
            self.last_database_error = None
            self._claim = claim
            self._next_due = self.clock() + self.settings.interval_seconds
            self._remaining = math.ceil(duration / self.settings.interval_seconds) + 1

    def deactivate(self, token: UUID) -> None:
        with self._lock:
            if self._claim is not None and self._claim.token == token:
                self._claim = None

    def tick(self) -> str:
        if not self._lock.acquire(blocking=False):
            return "busy"
        try:
            if self._claim is None:
                return "inactive"
            if self.clock() < self._next_due:
                return "not_due"
            if self._remaining <= 0:
                self._claim = None
                return "budget_exhausted"
            self._remaining -= 1
            try:
                self.jobs.heartbeat(self._claim, self.settings.lease_seconds)
            except LifecycleConflict:
                self._claim = None
                return "lost_claim"
            except SQLAlchemyError as error:
                self.last_database_error = error
                self._claim = None
                return "database_error"
            self._next_due = self.clock() + self.settings.interval_seconds
            return "renewed"
        finally:
            self._lock.release()

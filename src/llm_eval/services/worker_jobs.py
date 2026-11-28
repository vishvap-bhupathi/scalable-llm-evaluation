"""Worker claims and attempt creation reuse the existing transactional job service."""

import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from llm_eval.db.models import EvaluationJob, EvaluationResult
from llm_eval.dispatch.contracts import EventEnvelope
from llm_eval.persistence import executions, jobs
from llm_eval.services.jobs import (
    FailureReason,
    JobRecord,
    JobService,
    LifecycleConflict,
    ResultData,
    job_record,
)


@dataclass(frozen=True)
class WorkerClaim:
    job: JobRecord
    token: UUID
    execution_deadline: datetime | None = None


@dataclass(frozen=True)
class ClaimDecision:
    outcome: Literal["terminal", "obsolete", "busy", "not_due", "invalid_event"]


class WorkerJobService:
    def __init__(
        self, sessions: sessionmaker[Session], *, execution_timeout_seconds: float = 120
    ):
        if (
            isinstance(execution_timeout_seconds, bool)
            or not math.isfinite(execution_timeout_seconds)
            or not 5 <= execution_timeout_seconds <= 3600
        ):
            raise ValueError(
                "execution timeout must be finite and between 5 and 3600 seconds"
            )
        self.sessions = sessions
        self.jobs = JobService(sessions)
        self.execution_timeout_seconds = execution_timeout_seconds

    def pending_disposition(
        self, event: EventEnvelope
    ) -> Literal[
        "invalid_event", "obsolete", "terminal", "active", "blocked", "ready", "not_due"
    ]:
        """Read-only transport precheck, never execution authorization or a claim."""
        with self.sessions.begin() as session:
            job = jobs.get_job(session, event.job_id)
            if job is None or not executions.event_matches(session, event):
                return "invalid_event"
            if event.delivery_generation < job.delivery_generation:
                return "obsolete"
            if event.delivery_generation != job.delivery_generation:
                return "invalid_event"
            if job.status in {"completed", "failed"}:
                count = session.scalar(
                    select(func.count())
                    .select_from(EvaluationResult)
                    .where(EvaluationResult.job_id == job.id)
                )
                if count != (1 if job.status == "completed" else 0):
                    raise LifecycleConflict("terminal outcome is inconsistent")
                return "terminal"
            if job.status == "processing":
                if job.claim_token is not None and job.lease_expires_at is not None:
                    live = session.scalar(
                        select(job.lease_expires_at > func.clock_timestamp())
                    )
                    if live:
                        return "active"
                # Database recovery must abandon/requeue expired attempts first.
                return "blocked"
            if job.status == "queued":
                return "ready" if executions.eligible_now(session, job) else "not_due"
            raise LifecycleConflict("job state is inconsistent")

    def claim_event(
        self, event: EventEnvelope, worker_id: str, lease_seconds: float
    ) -> WorkerClaim | ClaimDecision:
        with self.sessions.begin() as session:
            job = executions.lock_job(session, event.job_id)
            if job is None or not executions.event_matches(session, event):
                return ClaimDecision("invalid_event")
            if event.delivery_generation < job.delivery_generation:
                return ClaimDecision("obsolete")
            if event.delivery_generation != job.delivery_generation:
                return ClaimDecision("invalid_event")
            if job.status in {"completed", "failed"}:
                count = session.scalar(
                    select(func.count())
                    .select_from(EvaluationResult)
                    .where(EvaluationResult.job_id == job.id)
                )
                if count != (1 if job.status == "completed" else 0):
                    raise LifecycleConflict("terminal outcome is inconsistent")
                return ClaimDecision("terminal")
            if job.status != "queued":
                return ClaimDecision("busy")
            if not executions.eligible_now(session, job):
                return ClaimDecision("not_due")
            claimed = jobs.transition(
                session, job.id, job.state_version, ("queued",), "processing"
            )
            if claimed is None:
                raise LifecycleConflict("job claim changed concurrently")
            token = executions.start_attempt(
                session,
                claimed,
                worker_id,
                lease_seconds,
                execution_timeout_seconds=self.execution_timeout_seconds,
            )
            return WorkerClaim(
                job_record(claimed),
                token,
                claimed.started_at + timedelta(seconds=self.execution_timeout_seconds),
            )

    def remaining_budget(self, claim: WorkerClaim) -> tuple[float, float]:
        """Read DB-clock deadlines and ownership in a short, lock-free transaction."""
        if claim.execution_deadline is None:
            raise LifecycleConflict("claim has no execution deadline")
        with self.sessions.begin() as session:
            row = session.execute(
                select(
                    EvaluationJob.started_at,
                    EvaluationJob.lease_expires_at,
                    func.clock_timestamp(),
                ).where(
                    EvaluationJob.id == claim.job.job_id,
                    EvaluationJob.status == "processing",
                    EvaluationJob.claim_token == claim.token,
                    EvaluationJob.state_version == claim.job.state_version,
                )
            ).one_or_none()
            if row is None or row[0] is None or row[1] is None:
                raise LifecycleConflict("scoring ownership is stale")
            deadline = min(
                claim.execution_deadline,
                row[0] + timedelta(seconds=self.execution_timeout_seconds),
            )
            remaining, lease = (
                (deadline - row[2]).total_seconds(),
                (row[1] - row[2]).total_seconds(),
            )
            if remaining <= 0 or lease <= 0:
                raise LifecycleConflict("scoring ownership expired")
            return remaining, lease

    def heartbeat(self, claim: WorkerClaim, lease_seconds: float = 60) -> datetime:
        if (
            isinstance(lease_seconds, bool)
            or not math.isfinite(lease_seconds)
            or not 5 <= lease_seconds <= 3600
        ):
            raise ValueError(
                "lease duration must be finite and between 5 and 3600 seconds"
            )
        if claim.execution_deadline is None:
            raise LifecycleConflict("claim has no execution deadline")
        with self.sessions.begin() as session:
            expires = executions.heartbeat(
                session,
                claim.job.job_id,
                claim.token,
                claim.job.state_version,
                claim.execution_deadline,
                lease_seconds,
                self.execution_timeout_seconds,
            )
            if expires is None:
                raise LifecycleConflict(
                    "heartbeat claim is stale, expired, or terminal"
                )
            return expires

    def complete(self, claim: WorkerClaim, data: ResultData) -> None:
        self.jobs.complete(
            claim.job.job_id, claim.job.state_version, data, claim_token=claim.token
        )

    def fail(self, claim: WorkerClaim, reason: FailureReason) -> None:
        self.jobs.fail(
            claim.job.job_id, claim.job.state_version, reason, claim_token=claim.token
        )

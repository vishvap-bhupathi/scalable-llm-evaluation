"""Bounded worker with opt-in external heartbeat control; no retry/recovery loop."""

from dataclasses import dataclass
from typing import Callable

from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from llm_eval.evaluation.engine import EvaluationEngine, EvaluationOutcome
from llm_eval.evaluation.relevance import TokenOverlapEvaluator
from llm_eval.runtime.control import StopToken
from llm_eval.services.jobs import (
    EvaluatorSpec,
    FailureReason,
    LifecycleConflict,
    ResultData,
)
from llm_eval.services.worker_jobs import ClaimDecision, WorkerClaim, WorkerJobService
from llm_eval.worker.consumer import ConsumerError, RedisStreamConsumer, StreamMessage
from llm_eval.worker.errors import (
    ScoringCancelled,
    ScoringSupervisorError,
    WorkerDatabaseError,
)
from llm_eval.worker.heartbeat import HeartbeatController


@dataclass(frozen=True)
class WorkerReport:
    outcome: str
    acknowledged: bool = False


class JaccardWorker:
    def __init__(
        self,
        consumer: RedisStreamConsumer,
        jobs: WorkerJobService,
        *,
        heartbeats: HeartbeatController | None = None,
        scoring: Callable[[WorkerClaim], EvaluationOutcome] | None = None,
        stop: StopToken | None = None,
    ):
        self.scoring, self.stop = scoring, stop
        self.consumer = consumer
        self.jobs = jobs
        self.engine = EvaluationEngine(TokenOverlapEvaluator())
        if heartbeats is not None:
            if heartbeats.jobs is not jobs:
                raise ValueError("heartbeat controller must use the same job service")
            if heartbeats.settings.interval_seconds >= consumer.settings.lease_seconds:
                raise ValueError(
                    "heartbeat interval must be shorter than the initial lease"
                )
            if heartbeats.settings.interval_seconds >= jobs.execution_timeout_seconds:
                raise ValueError(
                    "heartbeat interval must be shorter than execution timeout"
                )
        self.heartbeats = heartbeats

    def run_once(self) -> WorkerReport:
        if self.stop is not None and self.stop.requested:
            return WorkerReport("shutdown")
        message = self.consumer.read_one()
        if message is None:
            return WorkerReport("idle")
        return self.process_message(message)

    def process_message(self, message: StreamMessage) -> WorkerReport:
        """Handle a new or reclaimed delivery through the same database fencing."""
        try:
            envelope = message.envelope()
        except (ValueError, ValidationError, TypeError):
            return WorkerReport("invalid_message")
        if self.stop is not None and self.stop.requested:
            return WorkerReport("shutdown")
        active_token = None
        try:
            decision = self.jobs.claim_event(
                envelope,
                self.consumer.settings.worker_id,
                self.consumer.settings.lease_seconds,
            )
            if isinstance(decision, ClaimDecision):
                if decision.outcome not in {"terminal", "obsolete"}:
                    return WorkerReport(decision.outcome)
                outcome = decision.outcome
            else:
                active_token = decision.token
                if self.heartbeats is not None:
                    self.heartbeats.activate(decision)
                expected = EvaluatorSpec(
                    evaluator_name=TokenOverlapEvaluator.name,
                    evaluator_version=TokenOverlapEvaluator.version,
                )
                if decision.job.evaluator_config != expected:
                    self.jobs.fail(decision, FailureReason.UNSUPPORTED_EVALUATOR)
                    outcome = "failed"
                elif decision.job.request.metrics != ["relevance"]:
                    self.jobs.fail(decision, FailureReason.UNSUPPORTED_METRIC)
                    outcome = "failed"
                else:
                    try:
                        measured = (
                            self.scoring(decision)
                            if self.scoring is not None
                            else self.engine.evaluate(decision.job.request)
                        )
                    except ScoringCancelled:
                        return WorkerReport("abandoned")
                    except (WorkerDatabaseError, ScoringSupervisorError):
                        raise
                    except Exception:
                        # Persist only a fixed public failure reason, never raw text.
                        self.jobs.fail(decision, FailureReason.EVALUATION_FAILED)
                        outcome = "failed"
                    else:
                        self.jobs.complete(
                            decision, ResultData.model_validate(measured.model_dump())
                        )
                        outcome = "completed"
        except LifecycleConflict:
            return WorkerReport("state_conflict")
        except SQLAlchemyError as error:
            raise WorkerDatabaseError(
                "Worker database operation failed.", source=error
            ) from None
        finally:
            if self.heartbeats is not None and active_token is not None:
                self.heartbeats.deactivate(active_token)
        # Completion/failure/read decision committed before this acknowledgement.
        try:
            acknowledged = self.consumer.acknowledge(message)
        except ConsumerError:
            return WorkerReport("acknowledgement_failed")
        return WorkerReport(outcome, acknowledged)

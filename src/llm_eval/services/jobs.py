"""Transaction-owning job lifecycle service for trusted internal callers."""

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated
from uuid import UUID

from pydantic import Field, StringConstraints, field_validator
from sqlalchemy.orm import Session, sessionmaker

from llm_eval.db.models import EvaluationJob, EvaluationResult
from llm_eval.persistence import executions
from llm_eval.persistence import jobs as repository
from llm_eval.schemas.evaluation import (
    ContractModel,
    EvaluationError,
    EvaluationMetadata,
    EvaluationRequest,
    EvaluationResultResponse,
    JobStatus,
    Measurement,
    Score,
    TokenUsage,
)


class LifecycleConflict(RuntimeError):
    """Missing job, wrong state/version, or inconsistent existing outcome."""


class IdempotencyConflict(RuntimeError):
    """The key was previously used with different request/configuration data."""


class EvaluatorSpec(EvaluationMetadata):
    evaluator_name: Annotated[str, StringConstraints(min_length=1, max_length=200)]
    evaluator_version: Annotated[str, StringConstraints(min_length=1, max_length=200)]

    @field_validator("evaluator_name", "evaluator_version")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("evaluator name/version must not be blank")
        return value


class ResultData(ContractModel):
    relevance_score: Score | None = None
    faithfulness_score: Score | None = None
    processing_latency_ms: Measurement | None = None
    token_usage: TokenUsage | None = None
    estimated_cost_usd: (
        Annotated[
            Decimal, Field(ge=0, max_digits=20, decimal_places=10, allow_inf_nan=False)
        ]
        | None
    ) = None
    metadata: EvaluatorSpec

    @field_validator("token_usage")
    @classmethod
    def storage_token_bounds(cls, usage: TokenUsage | None) -> TokenUsage | None:
        if usage is not None and any(
            value is not None and value > 2**63 - 1
            for value in (usage.input_tokens, usage.output_tokens)
        ):
            raise ValueError("token count exceeds PostgreSQL BIGINT range")
        return usage


class JobRecord(ContractModel):
    job_id: UUID
    request: EvaluationRequest
    evaluator_config: EvaluatorSpec
    status: JobStatus
    state_version: int
    submitted_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error: EvaluationError | None


class FailureReason(StrEnum):
    EVALUATION_FAILED = "evaluation_failed"
    UNSUPPORTED_METRIC = "unsupported_metric"
    INVALID_INPUT = "invalid_input"
    UNSUPPORTED_EVALUATOR = "unsupported_evaluator"


PUBLIC_ERRORS = {
    FailureReason.EVALUATION_FAILED: "Evaluation could not be completed.",
    FailureReason.UNSUPPORTED_METRIC: "A requested evaluation metric is unsupported.",
    FailureReason.INVALID_INPUT: "Evaluation input could not be processed.",
    FailureReason.UNSUPPORTED_EVALUATOR: (
        "The submitted evaluator is unsupported by this worker."
    ),
}


def canonical_metrics(request: EvaluationRequest) -> list[str]:
    return [name for name in ("relevance", "faithfulness") if name in request.metrics]


def fingerprint(request: EvaluationRequest, spec: EvaluatorSpec) -> str:
    payload = {
        "version": 1,
        "request": request.model_dump(mode="json")
        | {"metrics": canonical_metrics(request)},
        "evaluator": spec.model_dump(mode="json"),
    }
    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def validate_version(version: int) -> None:
    if type(version) is not int or not 0 <= version < 2**31 - 1:
        raise ValueError("expected version must be a nonnegative incrementable INTEGER")


def job_record(job: EvaluationJob) -> JobRecord:
    return JobRecord(
        job_id=job.id,
        request=EvaluationRequest(
            prompt=job.prompt,
            response=job.response,
            reference_context=job.reference_context,
            metrics=job.requested_metrics,
        ),
        evaluator_config=EvaluatorSpec.model_validate(job.evaluator_config),
        status=job.status,
        state_version=job.state_version,
        submitted_at=job.submitted_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
        error=None
        if job.error_code is None
        else EvaluationError(code=job.error_code, message=job.error_message),
    )


def result_record(result: EvaluationResult, job: JobRecord) -> EvaluationResultResponse:
    usage = (
        None
        if result.input_tokens is None and result.output_tokens is None
        else (
            TokenUsage(
                input_tokens=result.input_tokens, output_tokens=result.output_tokens
            )
        )
    )
    return EvaluationResultResponse(
        job_id=job.job_id,
        status=job.status,
        submitted_at=job.submitted_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
        relevance_score=result.relevance_score,
        faithfulness_score=result.faithfulness_score,
        processing_latency_ms=result.processing_latency_ms,
        token_usage=usage,
        estimated_cost_usd=result.estimated_cost_usd,
        metadata=EvaluationMetadata(
            evaluator_name=result.evaluator_name,
            evaluator_version=result.evaluator_version,
            model=result.model,
            pricing_version=result.pricing_version,
        ),
    )


class JobService:
    def __init__(self, sessions: sessionmaker[Session]) -> None:
        self._sessions = sessions

    def create(
        self,
        request: EvaluationRequest,
        spec: EvaluatorSpec,
        idempotency_key: str | None = None,
    ) -> JobRecord:
        request = EvaluationRequest.model_validate(request.model_dump())
        spec = EvaluatorSpec.model_validate(spec.model_dump())
        if idempotency_key is not None and (
            not isinstance(idempotency_key, str)
            or not idempotency_key.strip()
            or len(idempotency_key) > 128
        ):
            raise ValueError("idempotency key must contain 1–128 nonblank characters")
        digest = fingerprint(request, spec) if idempotency_key is not None else None
        with self._sessions.begin() as session:
            job_id = repository.insert_job(
                session,
                {
                    "prompt": request.prompt,
                    "response": request.response,
                    "reference_context": request.reference_context,
                    "requested_metrics": canonical_metrics(request),
                    "evaluator_config": spec.model_dump(mode="json"),
                    "idempotency_key": idempotency_key,
                    "request_fingerprint": digest,
                },
            )
            if job_id is None:
                job = repository.get_by_key(session, idempotency_key)
                if job is None or job.request_fingerprint != digest:
                    raise IdempotencyConflict("submission key has different content")
            else:
                repository.insert_initial_outbox(session, job_id)
                job = repository.get_job(session, job_id)
            return job_record(job)

    def get(self, job_id: UUID) -> JobRecord | None:
        with self._sessions.begin() as session:
            job = repository.get_job(session, job_id)
            return None if job is None else job_record(job)

    def get_result(self, job_id: UUID) -> EvaluationResultResponse | None:
        with self._sessions.begin() as session:
            job = repository.get_job(session, job_id)
            if job is None or job.status != "completed":
                return None
            result = repository.get_result(session, job_id)
            if result is None:
                raise LifecycleConflict("completed job has no stored result")
            return result_record(result, job_record(job))

    def claim(self, job_id: UUID, expected_version: int) -> JobRecord:
        validate_version(expected_version)
        with self._sessions.begin() as session:
            job = repository.transition(
                session, job_id, expected_version, ("queued",), "processing"
            )
            if job is None:
                raise LifecycleConflict("job cannot be claimed at this version/state")
            return job_record(job)

    def complete(
        self,
        job_id: UUID,
        expected_version: int,
        data: ResultData,
        *,
        claim_token: UUID | None = None,
    ) -> JobRecord:
        validate_version(expected_version)
        data = ResultData.model_validate(data.model_dump())
        with self._sessions.begin() as session:
            job = repository.transition(
                session,
                job_id,
                expected_version,
                ("processing",),
                "completed",
                **({"claim_token": claim_token} if claim_token is not None else {}),
            )
            if job is None:
                raise LifecycleConflict("job cannot be completed at this version/state")
            if data.metadata.model_dump(mode="json") != job.evaluator_config:
                raise ValueError("result evaluator does not match submission snapshot")
            for metric in ("relevance", "faithfulness"):
                if getattr(data, f"{metric}_score") is not None and (
                    metric not in job.requested_metrics
                ):
                    raise ValueError("result includes an unrequested metric")
            usage = data.token_usage
            repository.insert_result(
                session,
                {
                    "job_id": job_id,
                    "relevance_score": data.relevance_score,
                    "faithfulness_score": data.faithfulness_score,
                    "processing_latency_ms": data.processing_latency_ms,
                    "input_tokens": None if usage is None else usage.input_tokens,
                    "output_tokens": None if usage is None else usage.output_tokens,
                    "estimated_cost_usd": data.estimated_cost_usd,
                    **data.metadata.model_dump(),
                },
            )
            if claim_token is not None and not executions.finish_attempt(
                session, job_id, claim_token, "completed", job.finished_at
            ):
                raise LifecycleConflict("processing attempt is missing or stale")
            return job_record(job)

    def fail(
        self,
        job_id: UUID,
        expected_version: int,
        reason: FailureReason = FailureReason.EVALUATION_FAILED,
        *,
        claim_token: UUID | None = None,
    ) -> JobRecord:
        validate_version(expected_version)
        reason = FailureReason(reason)
        with self._sessions.begin() as session:
            job = repository.transition(
                session,
                job_id,
                expected_version,
                ("queued", "processing"),
                "failed",
                (reason.value, PUBLIC_ERRORS[reason]),
                **({"claim_token": claim_token} if claim_token is not None else {}),
            )
            if job is None:
                raise LifecycleConflict("job cannot be failed at this version/state")
            if claim_token is not None and not executions.finish_attempt(
                session, job_id, claim_token, "failed", job.finished_at, reason.value
            ):
                raise LifecycleConflict("processing attempt is missing or stale")
            return job_record(job)

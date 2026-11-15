"""Durable job submission and retrieval; no inference or queue delivery."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Request, Response
from fastapi.responses import JSONResponse
from pydantic import StringConstraints

from llm_eval.api.dependencies import ServiceUnavailable, get_job_service
from llm_eval.api.errors import error_response
from llm_eval.evaluation.configuration import resolve_evaluator
from llm_eval.schemas.errors import ErrorResponse
from llm_eval.schemas.evaluation import (
    EvaluationError,
    EvaluationJobResponse,
    EvaluationResultResponse,
    EvaluationStatusResponse,
    EvaluationSubmissionRequest,
    EvaluatorSelection,
)
from llm_eval.services.jobs import PUBLIC_ERRORS, JobRecord, JobService

router = APIRouter(prefix="/evaluations", tags=["evaluations"])
type IdempotencyKey = Annotated[
    str, StringConstraints(min_length=1, max_length=128, pattern=r"\S")
]


@router.post(
    "",
    status_code=202,
    response_model=EvaluationJobResponse,
    responses={status: {"model": ErrorResponse} for status in (409, 422, 500, 503)},
)
def submit_evaluation(
    submission: EvaluationSubmissionRequest,
    request: Request,
    response: Response,
    service: Annotated[JobService, Depends(get_job_service)],
    idempotency_keys: Annotated[
        list[IdempotencyKey] | None,
        Header(alias="Idempotency-Key", min_length=1, max_length=1),
    ] = None,
) -> EvaluationJobResponse:
    """Persist a submission; new jobs remain queued until workers exist."""
    if submission.evaluator == EvaluatorSelection.SENTENCE_EMBEDDING and not getattr(
        request.app.state, "semantic_enabled", False
    ):
        raise ServiceUnavailable()
    job = service.create(
        submission.to_evaluation_request(),
        resolve_evaluator(submission.evaluator),
        None if idempotency_keys is None else idempotency_keys[0],
    )
    # JobService.create exits its transaction (committing) before returning.
    acknowledgement = EvaluationJobResponse(
        job_id=job.job_id, status=job.status, submitted_at=job.submitted_at
    )
    response.headers["Location"] = f"/evaluations/{job.job_id}/status"
    response.headers["Cache-Control"] = "no-store"
    return acknowledgement


def status_snapshot(job: JobRecord) -> EvaluationStatusResponse:
    """Expose only lifecycle fields and allowlisted public errors."""
    error = None
    if job.status == "failed":
        code = job.error.code if job.error is not None else "evaluation_failed"
        if code not in PUBLIC_ERRORS:
            code = "evaluation_failed"
        error = EvaluationError(code=code, message=PUBLIC_ERRORS[code])
    return EvaluationStatusResponse(
        job_id=job.job_id,
        status=job.status,
        submitted_at=job.submitted_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
        error=error,
    )


@router.get(
    "/{job_id}/status",
    response_model=EvaluationStatusResponse,
    responses={status: {"model": ErrorResponse} for status in (404, 422, 500, 503)},
)
def get_evaluation_status(
    job_id: UUID,
    response: Response,
    service: Annotated[JobService, Depends(get_job_service)],
) -> EvaluationStatusResponse | Response:
    job = service.get(job_id)
    if job is None:
        return error_response(404, "job_not_found", "Evaluation job not found.")
    response.headers["Cache-Control"] = "no-store"
    return status_snapshot(job)


@router.get(
    "/{job_id}",
    response_model=EvaluationResultResponse,
    responses={
        202: {"model": EvaluationStatusResponse, "description": "Result pending"},
        **{status: {"model": ErrorResponse} for status in (404, 422, 500, 503)},
    },
)
def get_evaluation_result(
    job_id: UUID,
    response: Response,
    service: Annotated[JobService, Depends(get_job_service)],
) -> EvaluationResultResponse | Response:
    job = service.get(job_id)
    if job is None:
        return error_response(404, "job_not_found", "Evaluation job not found.")
    snapshot = status_snapshot(job)
    response.headers["Cache-Control"] = "no-store"
    if snapshot.status in {"queued", "processing"}:
        # A concrete response bypasses the terminal-only 200 response model.
        return JSONResponse(
            status_code=202,
            content=snapshot.model_dump(mode="json"),
            headers={"Cache-Control": "no-store"},
        )
    if snapshot.status == "failed":
        return EvaluationResultResponse(**snapshot.model_dump())
    result = service.get_result(job_id)
    if result is None or result.status != "completed" or result.job_id != job_id:
        raise RuntimeError("Inconsistent completed evaluation outcome.")
    return result

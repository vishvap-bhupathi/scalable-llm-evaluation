"""Static UI and a read-only adapter for persisted input explanations; no scoring."""

from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel

from llm_eval.api.dependencies import get_job_service
from llm_eval.api.errors import error_response
from llm_eval.evaluation.relevance import TokenOverlapEvaluator
from llm_eval.services.jobs import JobService
from llm_eval.web.report import VocabularyReport, explain_vocabulary

STATIC = Path(__file__).parent / "static"
# Private photos are not package data. Docker mounts this exact directory read-only.
TEAM_ASSETS = Path(__file__).resolve().parents[3] / "data" / "studio-team"
if Path("/app/data/studio-team").is_dir():
    TEAM_ASSETS = Path("/app/data/studio-team")
router = APIRouter(include_in_schema=False)


class InputReport(BaseModel):
    job_id: UUID
    prompt: str
    response: str
    vocabulary: VocabularyReport | None


@router.get("/")
def studio() -> FileResponse:
    return FileResponse(
        STATIC / "index.html",
        headers={
            "Cache-Control": "no-cache",
            "X-Content-Type-Options": "nosniff",
            "Content-Security-Policy": (
                "default-src 'self'; script-src 'self'; style-src 'self'; "
                "img-src 'self' data:; connect-src 'self'; font-src 'self'; "
                "base-uri 'none'; frame-ancestors 'none'"
            ),
        },
    )


@router.get("/studio/evaluations/{job_id}/report", response_model=InputReport)
def input_report(
    job_id: UUID,
    response: Response,
    service: Annotated[JobService, Depends(get_job_service)],
) -> InputReport | Response:
    job = service.get(job_id)
    if job is None:
        return error_response(404, "job_not_found", "Evaluation job not found.")
    response.headers["Cache-Control"] = "no-store"
    known_baseline = (
        job.evaluator_config.evaluator_name == TokenOverlapEvaluator.name
        and job.evaluator_config.evaluator_version == TokenOverlapEvaluator.version
    )
    return InputReport(
        job_id=job_id,
        prompt=job.request.prompt,
        response=job.request.response,
        vocabulary=explain_vocabulary(job.request.prompt, job.request.response)
        if known_baseline
        else None,
    )


@router.get("/studio-team/{filename}")
def team_photo(filename: str) -> Response:
    if filename not in {"vishva.webp", "abhinaya.webp"}:
        return error_response(404, "asset_unavailable", "Image unavailable.")
    path = TEAM_ASSETS / filename
    if not path.is_file() or path.is_symlink():
        return error_response(404, "asset_unavailable", "Image unavailable.")
    return FileResponse(
        path,
        media_type="image/webp",
        headers={
            "Cache-Control": "private, max-age=300",
            "X-Content-Type-Options": "nosniff",
        },
    )

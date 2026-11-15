"""Application liveness endpoint."""

from fastapi import APIRouter

from llm_eval.schemas.health import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    """Confirm the application can answer requests."""
    return HealthResponse(status="ok")

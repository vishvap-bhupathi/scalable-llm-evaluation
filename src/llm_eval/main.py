"""Application construction and router registration."""

from fastapi import FastAPI

from llm_eval.api.health import router as health_router


def create_app() -> FastAPI:
    """Build an independent application instance."""
    app = FastAPI(title="Scalable LLM Evaluation and Observability Service")
    app.include_router(health_router)
    return app

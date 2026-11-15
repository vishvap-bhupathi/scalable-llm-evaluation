"""Application construction, explicit resource lifetime, and router registration."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool

from llm_eval.api.errors import register_error_handlers
from llm_eval.api.evaluations import router as evaluations_router
from llm_eval.api.health import router as health_router
from llm_eval.config import ApplicationSettings, DatabaseSettings
from llm_eval.db.session import build_engine, build_session_factory
from llm_eval.services.jobs import JobService


def create_app() -> FastAPI:
    """Build independent resources at lifespan entry, never at module import."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        try:
            settings = ApplicationSettings()
        except ValidationError:
            raise RuntimeError("Invalid application configuration.") from None
        app.state.semantic_enabled = settings.semantic_enabled
        app.state.job_service = None
        engine = None
        try:
            if settings.database_url is not None:
                engine = build_engine(
                    DatabaseSettings(database_url=settings.database_url)
                )
                app.state.job_service = JobService(build_session_factory(engine))
            yield
        finally:
            app.state.job_service = None
            if engine is not None:
                await run_in_threadpool(engine.dispose)

    app = FastAPI(
        title="Scalable LLM Evaluation and Observability Service", lifespan=lifespan
    )
    register_error_handlers(app)
    app.include_router(health_router)
    app.include_router(evaluations_router)
    return app

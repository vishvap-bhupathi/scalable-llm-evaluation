"""Central public errors with deliberately limited, non-sensitive diagnostics."""

import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from psycopg import OperationalError as DriverOperationalError
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError, TimeoutError

from llm_eval.api.dependencies import ServiceUnavailable
from llm_eval.schemas.errors import ErrorResponse
from llm_eval.schemas.evaluation import EvaluationError
from llm_eval.services.jobs import IdempotencyConflict

logger = logging.getLogger(__name__)


def error_response(status: int, code: str, message: str) -> JSONResponse:
    body = ErrorResponse(error=EvaluationError(code=code, message=message))
    return JSONResponse(
        status_code=status,
        content=body.model_dump(mode="json"),
        headers={"Cache-Control": "no-store"},
    )


def database_unavailable(exc: DBAPIError) -> bool:
    if not isinstance(exc, (OperationalError, InterfaceError)):
        return False
    state = getattr(exc.orig, "sqlstate", None)
    return exc.connection_invalidated or (
        isinstance(exc, OperationalError)
        and isinstance(exc.orig, DriverOperationalError)
        and (
            state is None
            or state.startswith("08")
            or state in {"53300", "57P01", "57P02", "57P03"}
        )
    )


def register_error_handlers(app: FastAPI) -> None:
    async def validation(request: Request, exc: RequestValidationError) -> JSONResponse:
        # Validation details may retain submitted input or validator context.
        return error_response(422, "validation_error", "Request validation failed.")

    async def conflict(request: Request, exc: IdempotencyConflict) -> JSONResponse:
        return error_response(
            409, "idempotency_conflict", "Key used with different content."
        )

    async def unavailable(request: Request, exc: Exception) -> JSONResponse:
        return error_response(
            503, "service_unavailable", "Service temporarily unavailable."
        )

    async def internal(request: Request, exc: Exception) -> JSONResponse:
        # Never log the exception string, request body, URL, SQL, or traceback.
        logger.error("Request failed: exception_type=%s", type(exc).__name__)
        return error_response(500, "internal_error", "An internal error occurred.")

    async def database(request: Request, exc: DBAPIError) -> JSONResponse:
        if database_unavailable(exc):
            return await unavailable(request, exc)
        return await internal(request, exc)

    app.add_exception_handler(RequestValidationError, validation)
    app.add_exception_handler(IdempotencyConflict, conflict)
    app.add_exception_handler(ServiceUnavailable, unavailable)
    app.add_exception_handler(TimeoutError, unavailable)
    app.add_exception_handler(DBAPIError, database)
    app.add_exception_handler(Exception, internal)

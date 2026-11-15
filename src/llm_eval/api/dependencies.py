"""Resolve application resources without creating request-scoped global sessions."""

from fastapi import Request

from llm_eval.services.jobs import JobService


class ServiceUnavailable(RuntimeError):
    """A required application resource is not configured."""


def get_job_service(request: Request) -> JobService:
    service = getattr(request.app.state, "job_service", None)
    if service is None:
        raise ServiceUnavailable()
    return service

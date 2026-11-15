"""Application wiring with injected resources, never a real database."""

from unittest.mock import Mock

import psycopg
import pytest
from fastapi import Depends
from fastapi.testclient import TestClient
from sqlalchemy.exc import (
    IntegrityError,
    OperationalError,
    ProgrammingError,
    TimeoutError,
)

from llm_eval.api.dependencies import get_job_service
from llm_eval.main import create_app
from llm_eval.services.jobs import IdempotencyConflict

SECRET = "private-prompt-password-postgresql://user:secret@host/db"


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch):
    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)
    monkeypatch.delenv("LLM_EVAL_SEMANTIC_ENABLED", raising=False)
    monkeypatch.setattr(
        psycopg, "connect", Mock(side_effect=AssertionError("database I/O"))
    )


def add_probe(app):
    @app.get("/_test/service")
    def probe(service=Depends(get_job_service)):
        return {"available": service is not None}


def test_missing_configuration_keeps_health_independent():
    app = create_app()
    add_probe(app)
    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "ok"}
        response = client.get("/_test/service")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "service_unavailable"
        assert app.state.semantic_enabled is False
    assert app.state.job_service is None


def test_dependency_override():
    app = create_app()
    add_probe(app)
    replacement = Mock()
    app.dependency_overrides[get_job_service] = lambda: replacement
    with TestClient(app) as client:
        assert client.get("/_test/service").json() == {"available": True}


def test_resource_lifetime_and_resolution(monkeypatch):
    import llm_eval.main as main

    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "postgresql+psycopg://u:p@localhost/db")
    engine = Mock()
    factory = Mock()
    builder = Mock(return_value=engine)
    monkeypatch.setattr(main, "build_engine", builder)
    monkeypatch.setattr(main, "build_session_factory", Mock(return_value=factory))
    app = create_app()
    add_probe(app)
    builder.assert_not_called()
    with TestClient(app) as client:
        builder.assert_called_once()
        assert app.state.job_service._sessions is factory
        assert client.get("/_test/service").status_code == 200
        assert client.get("/health").status_code == 200
        engine.dispose.assert_not_called()
    engine.dispose.assert_called_once()
    assert app.state.job_service is None


def test_cleanup_if_service_setup_fails(monkeypatch):
    import llm_eval.main as main

    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "postgresql+psycopg://u:p@localhost/db")
    engine = Mock()
    monkeypatch.setattr(main, "build_engine", Mock(return_value=engine))
    monkeypatch.setattr(
        main, "build_session_factory", Mock(side_effect=RuntimeError("setup"))
    )
    with pytest.raises(RuntimeError, match="setup"), TestClient(create_app()):
        pass
    engine.dispose.assert_called_once()


@pytest.mark.parametrize(
    "variable,value",
    [
        ("LLM_EVAL_DATABASE_URL", SECRET),
        ("LLM_EVAL_DATABASE_URL", ""),
        ("LLM_EVAL_SEMANTIC_ENABLED", SECRET),
    ],
)
def test_invalid_configuration_is_sanitized(monkeypatch, variable, value):
    monkeypatch.setenv(variable, value)
    with pytest.raises(RuntimeError) as caught, TestClient(create_app()):
        pass
    assert str(caught.value) == "Invalid application configuration."
    assert caught.value.__suppress_context__


@pytest.mark.parametrize("value,expected", [("true", True), ("false", False)])
def test_semantic_enablement_is_configuration_only(monkeypatch, value, expected):
    from llm_eval.evaluation import semantic

    monkeypatch.setenv("LLM_EVAL_SEMANTIC_ENABLED", value)
    monkeypatch.setattr(
        semantic, "get_model", Mock(side_effect=AssertionError("model load"))
    )
    with TestClient(create_app()) as client:
        assert client.app.state.semantic_enabled is expected
        assert client.get("/health").status_code == 200


def test_validation_does_not_echo_input():
    app = create_app()

    @app.post("/_test/validate")
    def validate(value: int):
        return value

    with TestClient(app) as client:
        response = client.post("/_test/validate", params={"value": SECRET})
    assert response.status_code == 422
    assert SECRET not in response.text
    assert response.json() == {
        "error": {"code": "validation_error", "message": "Request validation failed."}
    }


@pytest.mark.parametrize(
    "exception,status,code",
    [
        (IdempotencyConflict(SECRET), 409, "idempotency_conflict"),
        (TimeoutError(SECRET), 503, "service_unavailable"),
        (
            OperationalError(SECRET, {}, psycopg.OperationalError(SECRET)),
            503,
            "service_unavailable",
        ),
        (IntegrityError(SECRET, {}, Exception(SECRET)), 500, "internal_error"),
        (ProgrammingError(SECRET, {}, Exception(SECRET)), 500, "internal_error"),
        (OperationalError(SECRET, {}, Exception(SECRET)), 500, "internal_error"),
        (RuntimeError(SECRET), 500, "internal_error"),
    ],
)
def test_sanitized_errors(exception, status, code, caplog):
    app = create_app()

    @app.get("/_test/error")
    def broken():
        raise exception

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/_test/error")
        assert client.get("/health").status_code == 200
    assert response.status_code == status
    assert response.json()["error"]["code"] == code
    assert response.headers["cache-control"] == "no-store"
    assert SECRET not in response.text
    assert SECRET not in caplog.text


def test_evaluation_routes():
    with TestClient(create_app()) as client:
        paths = client.get("/openapi.json").json()["paths"]
        assert set(paths) == {
            "/health",
            "/evaluations",
            "/evaluations/{job_id}",
            "/evaluations/{job_id}/status",
        }
        assert set(paths["/evaluations"]) == {"post"}


def test_database_error_classification_is_narrow():
    from llm_eval.api.errors import database_unavailable

    assert not database_unavailable(
        IntegrityError("private SQL", {}, Exception(), connection_invalidated=True)
    )
    assert not database_unavailable(
        OperationalError("private SQL", {}, psycopg.errors.SerializationFailure())
    )
    assert database_unavailable(
        OperationalError("private SQL", {}, psycopg.errors.TooManyConnections())
    )

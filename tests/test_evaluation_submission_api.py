"""Submission API tests with injected services and forbidden database/model I/O."""

import threading
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from llm_eval.api.dependencies import get_job_service
from llm_eval.main import create_app
from llm_eval.services.jobs import IdempotencyConflict

BODY = {
    "prompt": "private question",
    "response": "private answer",
    "metrics": ["relevance"],
}


@pytest.fixture
def setup(monkeypatch):
    from llm_eval.evaluation import relevance, semantic

    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)
    monkeypatch.delenv("LLM_EVAL_SEMANTIC_ENABLED", raising=False)
    forbidden = Mock(side_effect=AssertionError("unexpected database/model operation"))
    monkeypatch.setattr(psycopg, "connect", forbidden)
    monkeypatch.setattr(semantic, "get_model", forbidden)
    monkeypatch.setattr(semantic, "_load_model", forbidden)
    monkeypatch.setattr(semantic.SentenceEmbeddingEvaluator, "score", forbidden)
    monkeypatch.setattr(relevance.TokenOverlapEvaluator, "score", forbidden)
    record = SimpleNamespace(
        job_id=uuid4(), status="queued", submitted_at=datetime.now(UTC)
    )
    service = Mock()
    service.create.return_value = record
    app = create_app()
    app.dependency_overrides[get_job_service] = lambda: service
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client, service, record
    forbidden.assert_not_called()


@pytest.mark.parametrize("selection", [None, "jaccard"])
def test_submission(setup, selection):
    client, service, record = setup
    body = BODY if selection is None else BODY | {"evaluator": selection}
    result = client.post("/evaluations", json=body)
    assert result.status_code == 202
    assert result.json() == {
        "job_id": str(record.job_id),
        "status": "queued",
        "submitted_at": record.submitted_at.isoformat().replace("+00:00", "Z"),
    }
    assert result.headers["location"] == f"/evaluations/{record.job_id}/status"
    assert result.headers["cache-control"] == "no-store"
    request, spec, key = service.create.call_args.args
    assert request.prompt == BODY["prompt"]
    assert "evaluator" not in request.model_dump()
    assert (
        spec.evaluator_name == "token_overlap_jaccard"
        and spec.evaluator_version == "1.0.0"
    )
    assert key is None


def test_disabled_semantic(setup):
    client, service, _ = setup
    result = client.post(
        "/evaluations", json=BODY | {"evaluator": "sentence_embedding"}
    )
    assert result.status_code == 503
    service.create.assert_not_called()


def test_explicitly_enabled_semantic_does_not_infer(setup):
    client, service, _ = setup
    client.app.state.semantic_enabled = True
    result = client.post(
        "/evaluations", json=BODY | {"evaluator": "sentence_embedding"}
    )
    assert result.status_code == 202
    spec = service.create.call_args.args[1]
    assert (
        spec.model == "sentence-transformers/all-MiniLM-L6-v2@"
        "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
    )


@pytest.mark.parametrize(
    "patch",
    [
        {"prompt": ""},
        {"response": " "},
        {"prompt": "x" * 32001},
        {"metrics": []},
        {"metrics": ["faithfulness"], "reference_context": "context"},
        {"metrics": ["unknown"]},
        {"evaluator": "unknown"},
        {"model": "arbitrary"},
    ],
)
def test_invalid_body(setup, patch):
    client, service, _ = setup
    result = client.post("/evaluations", json=BODY | patch)
    assert result.status_code == 422
    assert BODY["prompt"] not in result.text
    assert "traceback" not in result.text
    service.create.assert_not_called()


@pytest.mark.parametrize("field", ["prompt", "response", "metrics"])
def test_missing_fields(setup, field):
    client, service, _ = setup
    result = client.post(
        "/evaluations", json={k: v for k, v in BODY.items() if k != field}
    )
    assert result.status_code == 422
    service.create.assert_not_called()


@pytest.mark.parametrize("status", ["queued", "processing", "completed", "failed"])
def test_idempotent_replay_preserves_state(setup, status):
    client, service, record = setup
    record.status = status
    first = client.post(
        "/evaluations", json=BODY, headers={"Idempotency-Key": "Key-123"}
    )
    replay = client.post(
        "/evaluations", json=BODY, headers={"Idempotency-Key": "Key-123"}
    )
    assert first.status_code == replay.status_code == 202
    assert first.json() == replay.json()
    assert replay.json()["status"] == status
    assert service.create.call_args.args[2] == "Key-123"


@pytest.mark.parametrize("key", ["", "   ", "x" * 129])
def test_invalid_idempotency_key(setup, key):
    client, service, _ = setup
    assert (
        client.post(
            "/evaluations", json=BODY, headers={"Idempotency-Key": key}
        ).status_code
        == 422
    )
    service.create.assert_not_called()


def test_duplicate_key_headers_rejected(setup):
    client, service, _ = setup
    result = client.post(
        "/evaluations",
        json=BODY,
        headers=[("Idempotency-Key", "a"), ("Idempotency-Key", "b")],
    )
    assert result.status_code == 422
    service.create.assert_not_called()


@pytest.mark.parametrize(
    "exc,status",
    [
        (IdempotencyConflict("private SQL password prompt"), 409),
        (
            OperationalError("private SQL", {}, psycopg.OperationalError("password")),
            503,
        ),
        (RuntimeError("private SQL password prompt"), 500),
    ],
)
def test_failed_creation_never_acknowledged(setup, exc, status):
    client, service, _ = setup
    service.create.side_effect = exc
    result = client.post("/evaluations", json=BODY)
    assert result.status_code == status
    assert "location" not in result.headers
    assert "private" not in result.text and "password" not in result.text


def test_missing_database_configuration(setup):
    client, _, _ = setup
    client.app.dependency_overrides.clear()
    assert client.post("/evaluations", json=BODY).status_code == 503
    assert client.get("/health").status_code == 200


def test_service_call_is_off_event_loop(setup):
    client, service, record = setup
    observed = []

    def create(*args):
        import asyncio

        with pytest.raises(RuntimeError, match="no running event loop"):
            asyncio.get_running_loop()
        observed.append(threading.get_ident())
        return record

    service.create.side_effect = create
    assert client.post("/evaluations", json=BODY).status_code == 202
    assert observed and observed[0] != threading.get_ident()

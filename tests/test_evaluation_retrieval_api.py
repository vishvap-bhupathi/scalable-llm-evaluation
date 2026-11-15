"""Read-only retrieval HTTP contracts using injected services, no PostgreSQL."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from llm_eval.api.dependencies import get_job_service
from llm_eval.main import create_app
from llm_eval.schemas.evaluation import EvaluationResultResponse, TokenUsage
from llm_eval.services.jobs import EvaluatorSpec, JobRecord, LifecycleConflict

JOB_ID = uuid4()
START = datetime(2026, 11, 15, 12, tzinfo=UTC)
SPEC = EvaluatorSpec(evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0")


def job(status):
    return JobRecord(
        job_id=JOB_ID,
        request={
            "prompt": "private prompt",
            "response": "private answer",
            "metrics": ["relevance"],
        },
        evaluator_config=SPEC,
        status=status,
        state_version=2,
        submitted_at=START,
        started_at=START + timedelta(seconds=1) if status != "queued" else None,
        finished_at=START + timedelta(seconds=2)
        if status in {"completed", "failed"}
        else None,
        error={"code": "evaluation_failed", "message": "private SQL password"}
        if status == "failed"
        else None,
    )


@pytest.fixture
def setup(monkeypatch):
    from llm_eval.evaluation import relevance, semantic

    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)
    monkeypatch.delenv("LLM_EVAL_SEMANTIC_ENABLED", raising=False)
    forbidden = Mock(side_effect=AssertionError("unexpected inference/database"))
    monkeypatch.setattr(psycopg, "connect", forbidden)
    monkeypatch.setattr(semantic, "get_model", forbidden)
    monkeypatch.setattr(semantic.SentenceEmbeddingEvaluator, "score", forbidden)
    monkeypatch.setattr(relevance.TokenOverlapEvaluator, "score", forbidden)
    service = Mock()
    app = create_app()
    app.dependency_overrides[get_job_service] = lambda: service
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client, service
    forbidden.assert_not_called()
    for operation in (service.create, service.claim, service.complete, service.fail):
        operation.assert_not_called()


@pytest.mark.parametrize("status", ["queued", "processing", "completed", "failed"])
def test_status_snapshot(setup, status):
    client, service = setup
    service.get.return_value = job(status)
    response = client.get(f"/evaluations/{JOB_ID}/status")
    assert response.status_code == 200
    data = response.json()
    assert set(data) == {
        "job_id",
        "status",
        "submitted_at",
        "started_at",
        "finished_at",
        "error",
    }
    assert data["job_id"] == str(JOB_ID) and data["status"] == status
    assert response.headers["cache-control"] == "no-store"
    assert "private" not in response.text
    if status == "failed":
        assert data["error"] == {
            "code": "evaluation_failed",
            "message": "Evaluation could not be completed.",
        }
    service.get.assert_called_once_with(JOB_ID)
    service.get_result.assert_not_called()


@pytest.mark.parametrize("status", ["queued", "processing"])
def test_pending_result_has_no_measurements(setup, status):
    client, service = setup
    service.get.return_value = job(status)
    response = client.get(f"/evaluations/{JOB_ID}")
    assert response.status_code == 202
    assert response.json()["status"] == status
    assert "relevance_score" not in response.json()
    assert "processing_latency_ms" not in response.json()
    assert response.headers["cache-control"] == "no-store"
    service.get_result.assert_not_called()


@pytest.mark.parametrize("measured", [False, True])
def test_completed_result(setup, measured):
    client, service = setup
    record = job("completed")
    service.get.return_value = record
    result = EvaluationResultResponse(
        job_id=JOB_ID,
        status="completed",
        submitted_at=record.submitted_at,
        started_at=record.started_at,
        finished_at=record.finished_at,
        relevance_score=0.75 if measured else None,
        processing_latency_ms=0.0 if measured else None,
        token_usage=TokenUsage(input_tokens=0) if measured else None,
        estimated_cost_usd=0.0 if measured else None,
        metadata=SPEC,
    )
    service.get_result.return_value = result
    response = client.get(f"/evaluations/{JOB_ID}")
    assert response.status_code == 200
    assert response.json() == result.model_dump(mode="json")
    assert response.json()["faithfulness_score"] is None
    assert response.headers["cache-control"] == "no-store"
    service.get_result.assert_called_once_with(JOB_ID)


def test_failed_result_is_terminal_without_fabricated_measurements(setup):
    client, service = setup
    service.get.return_value = job("failed")
    response = client.get(f"/evaluations/{JOB_ID}")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "failed" and data["error"]["code"] == "evaluation_failed"
    assert "private" not in response.text
    for field in (
        "relevance_score",
        "faithfulness_score",
        "processing_latency_ms",
        "token_usage",
        "estimated_cost_usd",
    ):
        assert data[field] is None
    assert response.headers["cache-control"] == "no-store"
    service.get_result.assert_not_called()


@pytest.mark.parametrize("suffix", ["", "/status"])
def test_missing_job(setup, suffix):
    client, service = setup
    service.get.return_value = None
    response = client.get(f"/evaluations/{JOB_ID}{suffix}")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "job_not_found"
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize("suffix", ["", "/status"])
def test_invalid_uuid(setup, suffix):
    client, service = setup
    response = client.get(f"/evaluations/private-invalid-id{suffix}")
    assert response.status_code == 422 and "private-invalid-id" not in response.text
    service.get.assert_not_called()


@pytest.mark.parametrize("suffix", ["", "/status"])
@pytest.mark.parametrize("outage", [False, True])
def test_sanitized_service_errors(setup, suffix, outage):
    client, service = setup
    service.get.side_effect = (
        OperationalError("private SQL", {}, psycopg.OperationalError("password"))
        if outage
        else RuntimeError("private prompt")
    )
    response = client.get(f"/evaluations/{JOB_ID}{suffix}")
    assert response.status_code == (503 if outage else 500)
    assert "private" not in response.text and "password" not in response.text


@pytest.mark.parametrize("raises", [False, True])
def test_completed_without_result_is_server_error(setup, raises):
    client, service = setup
    service.get.return_value = job("completed")
    service.get_result.return_value = None
    if raises:
        service.get_result.side_effect = LifecycleConflict("private SQL")
    response = client.get(f"/evaluations/{JOB_ID}")
    assert response.status_code == 500
    assert "private" not in response.text


def test_openapi_result_schemas_and_health(setup):
    client, _ = setup
    paths = client.get("/openapi.json").json()["paths"]
    responses = paths["/evaluations/{job_id}"]["get"]["responses"]
    for code, model in [
        ("200", "EvaluationResultResponse"),
        ("202", "EvaluationStatusResponse"),
    ]:
        assert responses[code]["content"]["application/json"]["schema"] == {
            "$ref": f"#/components/schemas/{model}"
        }
    assert set(paths["/evaluations"]) == {"post"}
    assert client.get("/health").json() == {"status": "ok"}

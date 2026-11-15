"""HTTP-to-PostgreSQL verification on the validated dedicated test database."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import UUID, uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete, func, select

from llm_eval.db.models import EvaluationJob, EvaluationResult
from llm_eval.main import create_app
from llm_eval.schemas.evaluation import TokenUsage
from llm_eval.services.jobs import FailureReason, ResultData

pytestmark = pytest.mark.integration
BODY = {
    "prompt": "cache database load",
    "response": "reuse cached query results",
    "metrics": ["relevance"],
}


@pytest.fixture
def api(database, monkeypatch):
    engine, settings = database
    from llm_eval.evaluation import relevance, semantic

    def forbidden(*args, **kwargs):
        pytest.fail("HTTP integration must not load a model or execute an evaluator")

    monkeypatch.setattr(semantic, "get_model", forbidden)
    monkeypatch.setattr(semantic, "_load_model", forbidden)
    monkeypatch.setattr(semantic.SentenceEmbeddingEvaluator, "score", forbidden)
    monkeypatch.setattr(relevance.TokenOverlapEvaluator, "score", forbidden)
    monkeypatch.setenv(
        "LLM_EVAL_DATABASE_URL", settings.database_url.get_secret_value()
    )
    monkeypatch.setenv("LLM_EVAL_SEMANTIC_ENABLED", "false")
    keys = []

    def post(client, body=None, key=None):
        key = key or f"http-integration-{uuid4()}"
        keys.append(key)
        return client.post(
            "/evaluations",
            json=BODY if body is None else body,
            headers={"Idempotency-Key": key},
        )

    try:
        with TestClient(create_app(), raise_server_exceptions=False) as client:
            yield client, client.app.state.job_service, post
    finally:
        # Track keys before sending: cleanup still works if response creation fails.
        if keys:
            with engine.begin() as connection:
                connection.execute(
                    delete(EvaluationJob).where(EvaluationJob.idempotency_key.in_(keys))
                )
            with engine.connect() as connection:
                assert (
                    connection.execute(
                        select(func.count())
                        .select_from(EvaluationJob)
                        .where(EvaluationJob.idempotency_key.in_(keys))
                    ).scalar_one()
                    == 0
                )


def test_submission_persists_and_pending_reads(api):
    client, service, post = api
    response = post(client)
    assert response.status_code == 202
    acknowledgement = response.json()
    job_id = UUID(acknowledgement["job_id"])
    stored = service.get(job_id)
    assert stored.status == "queued" and stored.request.prompt == BODY["prompt"]
    assert stored.evaluator_config.evaluator_name == "token_overlap_jaccard"
    assert acknowledgement["submitted_at"] == stored.submitted_at.isoformat().replace(
        "+00:00", "Z"
    )
    assert response.headers["location"] == f"/evaluations/{job_id}/status"
    status = client.get(response.headers["location"])
    assert status.status_code == 200 and status.json()["status"] == "queued"
    result = client.get(f"/evaluations/{job_id}")
    assert result.status_code == 202 and "relevance_score" not in result.json()
    assert "prompt" not in status.json() and "prompt" not in result.json()
    assert (
        status.headers["cache-control"] == result.headers["cache-control"] == "no-store"
    )


def test_replay_and_conflicting_content(api):
    client, _, post = api
    key = f"http-integration-{uuid4()}"
    first = post(client, key=key)
    replay = post(client, key=key)
    assert first.status_code == replay.status_code == 202
    assert first.json() == replay.json()
    private_prompt = "private-conflicting-prompt-873e5c"
    conflict = post(client, BODY | {"prompt": private_prompt}, key)
    assert conflict.status_code == 409
    assert private_prompt not in conflict.text


@pytest.mark.parametrize(
    "body",
    [
        {},
        BODY | {"prompt": ""},
        BODY | {"response": " "},
        BODY | {"metrics": ["faithfulness"], "reference_context": "source"},
        BODY | {"evaluator": "unapproved"},
    ],
)
def test_invalid_submissions_are_sanitized(api, body):
    client, _, post = api
    response = post(client, body)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
    assert BODY["response"] not in response.text


@pytest.mark.parametrize("suffix", ["", "/status"])
def test_unknown_and_invalid_identifiers(api, suffix):
    client, _, _ = api
    missing = client.get(f"/evaluations/{uuid4()}{suffix}")
    invalid = client.get(f"/evaluations/private-invalid{suffix}")
    assert missing.status_code == 404
    assert invalid.status_code == 422 and "private-invalid" not in invalid.text


def test_completed_stored_result_and_replay(api):
    client, service, post = api
    key = f"http-integration-{uuid4()}"
    submitted = post(client, key=key).json()
    job_id = UUID(submitted["job_id"])
    claimed = service.claim(job_id, 0)
    service.complete(
        job_id,
        claimed.state_version,
        ResultData(
            relevance_score=0.75,
            processing_latency_ms=0.0,
            token_usage=TokenUsage(input_tokens=0),
            metadata=claimed.evaluator_config,
        ),
    )
    result = client.get(f"/evaluations/{job_id}")
    assert result.status_code == 200
    data = result.json()
    assert data["status"] == "completed" and data["relevance_score"] == 0.75
    assert data["processing_latency_ms"] == 0.0
    assert data["token_usage"] == {"input_tokens": 0, "output_tokens": None}
    assert data["faithfulness_score"] is None and data["estimated_cost_usd"] is None
    assert data["metadata"]["evaluator_name"] == "token_overlap_jaccard"
    assert data["metadata"]["evaluator_version"] == "1.0.0"
    assert client.get(f"/evaluations/{job_id}/status").json()["status"] == "completed"
    replay = post(client, key=key)
    assert replay.status_code == 202 and replay.json()["status"] == "completed"
    assert replay.json()["submitted_at"] == submitted["submitted_at"]


@pytest.mark.parametrize("processing", [False, True])
def test_failed_result_has_no_result_record(api, database, processing):
    client, service, post = api
    job_id = UUID(post(client).json()["job_id"])
    record = service.get(job_id)
    if processing:
        record = service.claim(job_id, record.state_version)
        assert client.get(f"/evaluations/{job_id}").status_code == 202
    service.fail(job_id, record.state_version, FailureReason.EVALUATION_FAILED)
    response = client.get(f"/evaluations/{job_id}")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "failed"
    assert data["error"] == {
        "code": "evaluation_failed",
        "message": "Evaluation could not be completed.",
    }
    for field in (
        "relevance_score",
        "faithfulness_score",
        "processing_latency_ms",
        "token_usage",
        "estimated_cost_usd",
    ):
        assert data[field] is None
    with database[0].connect() as connection:
        assert (
            connection.execute(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == job_id)
            ).scalar_one()
            == 0
        )


def test_concurrent_identical_submissions(api, database):
    client, _, post = api
    key = f"http-integration-{uuid4()}"
    barrier = Barrier(2)

    def submit():
        barrier.wait(timeout=10)
        return post(client, key=key)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(submit) for _ in range(2)]
        responses = [future.result(timeout=20) for future in futures]
    assert all(response.status_code == 202 for response in responses)
    assert responses[0].json() == responses[1].json()
    with database[0].connect() as connection:
        assert (
            connection.execute(
                select(func.count())
                .select_from(EvaluationJob)
                .where(EvaluationJob.idempotency_key == key)
            ).scalar_one()
            == 1
        )


def test_connection_failure_is_sanitized(api, monkeypatch):
    client, service, post = api
    engine = service._sessions.kw["bind"]
    engine.dispose()  # Only this test client's pool; does not stop PostgreSQL.

    def unavailable(*args, **kwargs):
        raise psycopg.OperationalError("private password and connection information")

    monkeypatch.setattr(engine.dialect, "connect", unavailable)
    response = post(client)
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "service_unavailable"
    assert "private" not in response.text and "password" not in response.text
    assert "location" not in response.headers
    assert client.get("/health").json() == {"status": "ok"}


def test_semantic_gating_and_openapi(api):
    client, service, post = api
    assert post(client, BODY | {"evaluator": "sentence_embedding"}).status_code == 503
    client.app.state.semantic_enabled = True
    response = post(client, BODY | {"evaluator": "sentence_embedding"})
    assert response.status_code == 202
    stored = service.get(UUID(response.json()["job_id"]))
    assert stored.evaluator_config.model.endswith(
        "@1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
    )
    paths = client.get("/openapi.json").json()["paths"]
    assert set(paths["/evaluations"]) == {"post"}
    responses = paths["/evaluations/{job_id}"]["get"]["responses"]
    assert responses["200"]["content"]["application/json"]["schema"]["$ref"].endswith(
        "EvaluationResultResponse"
    )
    assert responses["202"]["content"]["application/json"]["schema"]["$ref"].endswith(
        "EvaluationStatusResponse"
    )
    assert client.get("/health").json() == {"status": "ok"}

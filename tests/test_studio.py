"""Presentation contracts: original tokenizer, safe text, no inference or writes."""

from unittest.mock import Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from llm_eval.api.dependencies import get_job_service
from llm_eval.evaluation.relevance import token_overlap_score, tokenize
from llm_eval.main import create_app
from llm_eval.web.report import explain_vocabulary
from tests.test_evaluation_retrieval_api import job


@pytest.mark.parametrize(
    "prompt,response,shared,union",
    [
        ("alpha beta", "beta gamma", ["beta"], ["alpha", "beta", "gamma"]),
        ("Hello, HELLO!", "hello", ["hello"], ["hello"]),
        ("!!!", "...", [], []),
        ("!!!", "alpha", [], ["alpha"]),
        ("Straße", "STRASSE", ["strasse"], ["strasse"]),
        ("İstanbul", "i STANBUL", ["i", "stanbul"], ["i", "stanbul"]),
        ("😀alpha １２３", "ALPHA", ["alpha"], ["alpha"]),
        ("ﬃ test", "FFI", ["ffi"], ["ffi", "test"]),
        ("café", "CAFÉ", ["caf"], ["caf"]),
        ("<script>alert(1)</script>", "alert", ["alert"], ["1", "alert", "script"]),
    ],
)
def test_report_uses_canonical_casefold_and_original_text(
    prompt, response, shared, union
):
    report = explain_vocabulary(prompt, response)
    assert report.prompt_tokens == sorted(tokenize(prompt))
    assert report.response_tokens == sorted(tokenize(response))
    assert report.shared_tokens == shared
    assert report.union_tokens == union
    assert report.shared_count == len(shared)
    assert report.total_unique_count == len(union)
    assert "".join(s.text for s in report.prompt_segments) == prompt
    assert "".join(s.text for s in report.response_segments) == response
    expected = len(shared) / len(union) if union else 0
    assert token_overlap_score(prompt, response) == expected


@pytest.fixture
def studio(monkeypatch):
    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)
    app = create_app()
    service = Mock()
    service.get.return_value = job("completed")
    app.dependency_overrides[get_job_service] = lambda: service
    with TestClient(app) as client:
        yield client, service


def test_static_pages_are_local_and_do_not_resolve_database(studio):
    client, service = studio
    html = client.get("/")
    assert html.status_code == 200 and "Eval Studio" in html.text
    assert "script-src 'self'" in html.headers["content-security-policy"]
    assert "https://" not in html.text
    for file in ("studio.js", "studio.css", "mark.svg"):
        assert client.get("/studio-assets/" + file).status_code == 200
    assert client.get("/health").json() == {"status": "ok"}
    assert client.get("/docs").status_code == 200
    assert client.get("/openapi.json").status_code == 200
    service.get.assert_not_called()


def test_report_reads_original_inputs_without_invoking_evaluation(studio, monkeypatch):
    client, service = studio
    forbidden = Mock(side_effect=AssertionError("inference must not run"))
    monkeypatch.setattr("llm_eval.evaluation.relevance.token_overlap_score", forbidden)
    monkeypatch.setattr(
        "llm_eval.evaluation.engine.EvaluationEngine.evaluate", forbidden
    )
    response = client.get(f"/studio/evaluations/{uuid4()}/report")
    assert response.status_code == 200
    body = response.json()
    assert body["prompt"] == "private prompt" and body["response"] == "private answer"
    assert body["vocabulary"]["shared_tokens"] == ["private"]
    assert response.headers["cache-control"] == "no-store"
    assert "relevance_score" not in body and "evaluator_config" not in body
    assert service.get.call_count == 1
    assert len(service.mock_calls) == 1
    forbidden.assert_not_called()


def test_report_unknown_and_invalid_ids(studio):
    client, service = studio
    service.get.return_value = None
    assert client.get(f"/studio/evaluations/{uuid4()}/report").status_code == 404
    assert client.get("/studio/evaluations/not-a-uuid/report").status_code == 422


def test_unknown_evaluator_has_no_fabricated_breakdown(studio):
    client, service = studio
    record = job("completed")
    service.get.return_value = record.model_copy(
        update={
            "evaluator_config": record.evaluator_config.model_copy(
                update={"evaluator_version": "future"}
            )
        }
    )
    assert (
        client.get(f"/studio/evaluations/{uuid4()}/report").json()["vocabulary"] is None
    )


def test_photo_allowlist_and_graceful_missing_assets(studio, tmp_path, monkeypatch):
    client, _ = studio
    monkeypatch.setattr("llm_eval.web.routes.TEAM_ASSETS", tmp_path)
    assert client.get("/studio-team/vishva.webp").status_code == 404
    assert client.get("/studio-team/secret.env").status_code == 404
    (tmp_path / "vishva.webp").write_bytes(b"private-demo-photo")
    response = client.get("/studio-team/vishva.webp")
    assert response.status_code == 200
    assert response.headers["content-type"] == "image/webp"
    assert response.headers["cache-control"].startswith("private")
    assert client.get("/studio-team/abhinaya.webp").status_code == 404


def test_report_without_database_has_safe_unavailable_response(monkeypatch):
    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)
    with TestClient(create_app()) as client:
        response = client.get(f"/studio/evaluations/{uuid4()}/report")
        assert response.status_code == 503
        assert (
            "postgresql" not in response.text
            and "traceback" not in response.text.lower()
        )
        assert client.get("/").status_code == 200
        assert client.get("/health").json() == {"status": "ok"}

"""Submission identity and validation without database access or model loading."""

import subprocess
import sys
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from llm_eval.evaluation.configuration import resolve_evaluator
from llm_eval.schemas.errors import ErrorResponse
from llm_eval.schemas.evaluation import (
    EvaluationJobResponse,
    EvaluationRequest,
    EvaluationSubmissionRequest,
    EvaluatorSelection,
    JobStatus,
)
from llm_eval.services.jobs import EvaluatorSpec, fingerprint

DATA = {"prompt": "question", "response": "answer", "metrics": ["relevance"]}


@pytest.mark.parametrize("selection", list(EvaluatorSelection))
def test_approved_selections(selection: EvaluatorSelection) -> None:
    request = EvaluationSubmissionRequest(**DATA, evaluator=selection)
    assert request.evaluator == selection
    internal = request.to_evaluation_request()
    assert type(internal) is EvaluationRequest
    assert internal.model_dump(mode="json") == DATA | {"reference_context": None}
    snapshot = resolve_evaluator(selection)
    assert EvaluatorSpec.model_validate(snapshot.model_dump()) == EvaluatorSpec(
        **snapshot.model_dump()
    )
    assert len(fingerprint(internal, snapshot)) == 64


def test_default_is_jaccard() -> None:
    request = EvaluationSubmissionRequest(**DATA)
    assert request.evaluator == EvaluatorSelection.JACCARD
    assert resolve_evaluator(request.evaluator).model_dump() == {
        "evaluator_name": "token_overlap_jaccard",
        "evaluator_version": "1.0.0",
        "model": None,
        "pricing_version": None,
    }


def test_semantic_snapshot_is_pinned_and_frozen() -> None:
    snapshot = resolve_evaluator(EvaluatorSelection.SENTENCE_EMBEDDING)
    assert snapshot.evaluator_name == "sentence_embedding_cosine_clipped"
    assert snapshot.evaluator_version == "1.0.0"
    assert snapshot.model == (
        "sentence-transformers/all-MiniLM-L6-v2@"
        "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
    )
    assert snapshot.pricing_version is None
    with pytest.raises(ValidationError, match="frozen"):
        snapshot.evaluator_version = "changed"
    assert resolve_evaluator(EvaluatorSelection.SENTENCE_EMBEDDING) == snapshot


@pytest.mark.parametrize("name", ["unknown", "JACCARD", "", "../model", None])
def test_invalid_evaluator(name: object) -> None:
    with pytest.raises(ValidationError):
        EvaluationSubmissionRequest(**DATA, evaluator=name)


def test_resolver_rejects_unknown_selection() -> None:
    with pytest.raises(ValueError):
        resolve_evaluator("unknown")


@pytest.mark.parametrize(
    "metrics",
    [
        [],
        ["faithfulness"],
        ["relevance", "faithfulness"],
        ["other"],
        ["relevance", "relevance"],
    ],
)
def test_unsupported_metrics(metrics: list[str]) -> None:
    with pytest.raises(ValidationError):
        EvaluationSubmissionRequest(
            **(DATA | {"metrics": metrics, "reference_context": "evidence"})
        )


@pytest.mark.parametrize("field", ["prompt", "response", "metrics"])
def test_required_fields(field: str) -> None:
    with pytest.raises(ValidationError):
        EvaluationSubmissionRequest(**{k: v for k, v in DATA.items() if k != field})


@pytest.mark.parametrize("field", ["prompt", "response", "reference_context"])
@pytest.mark.parametrize("value", ["", " \n", 123])
def test_invalid_text(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        EvaluationSubmissionRequest(**(DATA | {field: value}))


@pytest.mark.parametrize(
    "field,limit",
    [("prompt", 32000), ("response", 32000), ("reference_context", 128000)],
)
def test_text_limits(field: str, limit: int) -> None:
    EvaluationSubmissionRequest(**(DATA | {field: "x" * limit}))
    with pytest.raises(ValidationError):
        EvaluationSubmissionRequest(**(DATA | {field: "x" * (limit + 1)}))


@pytest.mark.parametrize("field", ["model", "revision", "path", "configuration"])
def test_arbitrary_configuration_rejected(field: str) -> None:
    with pytest.raises(ValidationError, match="Extra inputs"):
        EvaluationSubmissionRequest(**DATA, **{field: "client-controlled"})


@pytest.mark.parametrize("status", list(JobStatus))
def test_replay_reports_current_status(status: JobStatus) -> None:
    acknowledgement = EvaluationJobResponse(
        job_id=uuid4(), status=status, submitted_at=datetime.now(UTC)
    )
    assert acknowledgement.model_dump(mode="json")["status"] == status.value


def test_public_error_shape() -> None:
    data = {"error": {"code": "idempotency_conflict", "message": "Key reused."}}
    assert ErrorResponse.model_validate(data).model_dump(mode="json") == data


@pytest.mark.parametrize(
    "data",
    [
        {},
        {"error": {}},
        {"error": {"code": "Bad Code", "message": "message"}},
        {"error": {"code": "failure", "message": ""}},
        {"error": {"code": "failure", "message": "x" * 1001}},
        {"error": {"code": "failure", "message": "safe", "traceback": "private"}},
        {"error": {"code": "failure", "message": "safe"}, "sql": "private"},
    ],
)
def test_invalid_public_error(data: dict) -> None:
    with pytest.raises(ValidationError):
        ErrorResponse.model_validate(data)


def test_internal_faithfulness_contract_unchanged() -> None:
    request = EvaluationRequest(
        **(DATA | {"metrics": ["faithfulness"], "reference_context": "evidence"})
    )
    assert request.metrics == ["faithfulness"]


def test_selection_has_no_inference_or_database_side_effects() -> None:
    code = """
import sys
import psycopg

def forbidden(*args, **kwargs):
    raise AssertionError("unexpected model or database operation")

psycopg.connect = forbidden
from llm_eval.evaluation import semantic
semantic.get_model = forbidden
semantic._load_model = forbidden
semantic.SentenceEmbeddingEvaluator.score = forbidden
from llm_eval.evaluation.configuration import resolve_evaluator
from llm_eval.schemas.evaluation import EvaluatorSelection
for selection in EvaluatorSelection:
    resolve_evaluator(selection)
assert "sentence_transformers" not in sys.modules
assert "torch" not in sys.modules
"""
    subprocess.run([sys.executable, "-I", "-c", code], check=True)

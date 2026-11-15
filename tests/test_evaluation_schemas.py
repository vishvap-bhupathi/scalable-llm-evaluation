"""Validation of provisional contracts without services or model execution."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from pydantic import ValidationError

from llm_eval.schemas.evaluation import (
    EvaluationJobResponse,
    EvaluationRequest,
    EvaluationResultResponse,
    EvaluationStatusResponse,
    TokenUsage,
)

JOB = UUID("419b8643-ca7c-80f1-a301-c34c023dfe66")
SUBMITTED = datetime(2026, 11, 14, 12, tzinfo=UTC)
STARTED = SUBMITTED + timedelta(seconds=2)
FINISHED = STARTED + timedelta(seconds=1)


def request_data() -> dict:
    return {"prompt": "Question", "response": "Answer", "metrics": ["relevance"]}


def result_data() -> dict:
    return {
        "job_id": JOB,
        "status": "completed",
        "submitted_at": SUBMITTED,
        "started_at": STARTED,
        "finished_at": FINISHED,
    }


def test_valid_request_preserves_text() -> None:
    data = request_data() | {"prompt": " Question "}
    request = EvaluationRequest(**data)
    assert request.prompt == " Question "
    assert request.metrics == ["relevance"]
    assert request.reference_context is None


def test_faithfulness_only_and_combined_metrics() -> None:
    for metrics in [["faithfulness"], ["relevance", "faithfulness"]]:
        request = EvaluationRequest(
            **(request_data() | {"metrics": metrics, "reference_context": "Source"})
        )
        assert request.metrics == metrics


@pytest.mark.parametrize("field", ["prompt", "response", "metrics"])
def test_missing_required_request_fields(field: str) -> None:
    data = request_data()
    del data[field]
    with pytest.raises(ValidationError):
        EvaluationRequest(**data)


@pytest.mark.parametrize("field", ["prompt", "response", "reference_context"])
@pytest.mark.parametrize("value", ["", " \n\t"])
def test_blank_text(field: str, value: str) -> None:
    with pytest.raises(ValidationError):
        EvaluationRequest(**(request_data() | {field: value}))


@pytest.mark.parametrize(
    ("field", "limit"),
    [("prompt", 32_000), ("response", 32_000), ("reference_context", 128_000)],
)
def test_input_size_boundaries(field: str, limit: int) -> None:
    EvaluationRequest(**(request_data() | {field: "x" * limit}))
    with pytest.raises(ValidationError):
        EvaluationRequest(**(request_data() | {field: "x" * (limit + 1)}))


@pytest.mark.parametrize(
    "metrics", [[], ["unknown"], ["relevance", "relevance"], ["faithfulness"]]
)
def test_invalid_metric_selection(metrics: list[str]) -> None:
    with pytest.raises(ValidationError):
        EvaluationRequest(**(request_data() | {"metrics": metrics}))


def test_unknown_request_field() -> None:
    with pytest.raises(ValidationError):
        EvaluationRequest(**(request_data() | {"typo": "value"}))


def test_job_acknowledgement_json() -> None:
    job = EvaluationJobResponse(
        job_id=JOB, status="queued", submitted_at=SUBMITTED.isoformat()
    )
    assert job.model_dump(mode="json") == {
        "job_id": str(JOB),
        "status": "queued",
        "submitted_at": "2026-11-14T12:00:00Z",
    }


@pytest.mark.parametrize(
    ("model", "data"),
    [
        (EvaluationJobResponse, {"status": "processing"}),
        (EvaluationStatusResponse, {"status": "unknown"}),
        (EvaluationResultResponse, {"status": "processing"}),
    ],
)
def test_invalid_status(model: type, data: dict) -> None:
    payload = result_data()
    if model is EvaluationJobResponse:
        payload.pop("started_at")
        payload.pop("finished_at")
    with pytest.raises(ValidationError):
        model(**(payload | data))


@pytest.mark.parametrize("field", ["relevance_score", "faithfulness_score"])
@pytest.mark.parametrize("value", [-0.01, 1.01, float("nan"), float("inf")])
def test_invalid_scores(field: str, value: float) -> None:
    with pytest.raises(ValidationError):
        EvaluationResultResponse(**(result_data() | {field: value}))


def test_independent_scores_and_missing_measurements() -> None:
    result = EvaluationResultResponse(**result_data())
    assert result.relevance_score is None
    assert result.faithfulness_score is None
    assert result.processing_latency_ms is None
    assert result.token_usage is None
    assert result.estimated_cost_usd is None
    for field in ["relevance_score", "faithfulness_score"]:
        for value in [0, 1]:
            result = EvaluationResultResponse(**(result_data() | {field: value}))
            assert getattr(result, field) == value


@pytest.mark.parametrize("field", ["processing_latency_ms", "estimated_cost_usd"])
@pytest.mark.parametrize("value", [-1, float("nan"), float("inf")])
def test_invalid_measurement(field: str, value: float) -> None:
    with pytest.raises(ValidationError):
        EvaluationResultResponse(**(result_data() | {field: value}))


@pytest.mark.parametrize("field", ["input_tokens", "output_tokens"])
@pytest.mark.parametrize("value", [-1, 1.5, True])
def test_invalid_token_counts(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        TokenUsage(**{field: value})


def test_zero_measurements_are_not_missing() -> None:
    result = EvaluationResultResponse(
        **result_data(),
        processing_latency_ms=0,
        estimated_cost_usd=0,
        token_usage=TokenUsage(input_tokens=0),
    )
    assert result.processing_latency_ms == 0
    assert result.estimated_cost_usd == 0
    assert result.token_usage.input_tokens == 0
    assert result.token_usage.output_tokens is None


@pytest.mark.parametrize("field", ["submitted_at", "started_at", "finished_at"])
def test_naive_timestamps_rejected(field: str) -> None:
    with pytest.raises(ValidationError):
        EvaluationResultResponse(
            **(result_data() | {field: FINISHED.replace(tzinfo=None)})
        )


def test_offset_timestamp_normalizes_to_utc_and_roundtrips() -> None:
    result = EvaluationResultResponse(
        **(result_data() | {"submitted_at": "2026-11-14T05:00:00-07:00"})
    )
    assert result.submitted_at == SUBMITTED
    assert result.submitted_at.tzinfo == UTC
    restored = EvaluationResultResponse.model_validate_json(result.model_dump_json())
    assert restored == result


@pytest.mark.parametrize(
    "changes",
    [
        {"started_at": SUBMITTED - timedelta(seconds=1)},
        {"finished_at": SUBMITTED},
        {"finished_at": None},
        {"started_at": None},
        {"error": {"code": "error", "message": "Failure"}},
    ],
)
def test_invalid_completed_lifecycle(changes: dict) -> None:
    with pytest.raises(ValidationError):
        EvaluationResultResponse(**(result_data() | changes))


def test_all_valid_statuses_and_failure_before_start() -> None:
    for status, extra in [
        ("queued", {}),
        ("processing", {"started_at": STARTED}),
        ("completed", {"started_at": STARTED, "finished_at": FINISHED}),
        ("failed", {"finished_at": FINISHED}),
    ]:
        result = EvaluationStatusResponse(
            job_id=JOB, status=status, submitted_at=SUBMITTED, **extra
        )
        assert result.status == status
    failed = EvaluationResultResponse(
        job_id=JOB,
        status="failed",
        submitted_at=SUBMITTED,
        finished_at=FINISHED,
        error={"code": "invalid_input", "message": "Evaluation could not start"},
    )
    assert failed.started_at is None
    assert failed.error.code == "invalid_input"


@pytest.mark.parametrize(
    "changes",
    [
        {"status": "queued", "started_at": STARTED},
        {"status": "processing"},
        {"status": "processing", "started_at": STARTED, "finished_at": FINISHED},
    ],
)
def test_invalid_nonterminal_timestamps(changes: dict) -> None:
    with pytest.raises(ValidationError):
        EvaluationStatusResponse(job_id=JOB, submitted_at=SUBMITTED, **changes)


def test_invalid_job_identifier() -> None:
    with pytest.raises(ValidationError):
        EvaluationJobResponse(
            job_id="not-a-uuid", status="queued", submitted_at=SUBMITTED
        )


@pytest.mark.parametrize("started_at", [None, STARTED])
def test_failed_job_cannot_finish_before_submission_or_start(
    started_at: datetime | None,
) -> None:
    with pytest.raises(ValidationError):
        EvaluationResultResponse(
            job_id=JOB,
            status="failed",
            submitted_at=SUBMITTED,
            started_at=started_at,
            finished_at=SUBMITTED - timedelta(seconds=1),
        )

"""Unit checks: no PostgreSQL, Docker, or model inference."""

import subprocess
import sys
from contextlib import contextmanager
from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql

from llm_eval.db.models import EvaluationJob
from llm_eval.persistence import jobs as repository
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import (
    PUBLIC_ERRORS,
    EvaluatorSpec,
    FailureReason,
    IdempotencyConflict,
    JobService,
    LifecycleConflict,
    ResultData,
    canonical_metrics,
    fingerprint,
    validate_version,
)

SPEC = EvaluatorSpec(evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0")


def request() -> EvaluationRequest:
    return EvaluationRequest(
        prompt="question", response="answer", metrics=["relevance"]
    )


def job(status: str = "queued", version: int = 0) -> EvaluationJob:
    now = datetime.now(UTC)
    return EvaluationJob(
        id=uuid4(),
        prompt="question",
        response="answer",
        requested_metrics=["relevance"],
        evaluator_config=SPEC.model_dump(mode="json"),
        status=status,
        state_version=version,
        submitted_at=now,
        started_at=now if status != "queued" else None,
        finished_at=now if status in {"completed", "failed"} else None,
    )


class Sessions:
    def __init__(self) -> None:
        self.events: list[str] = []
        self.session = Mock()

    @contextmanager
    def begin(self):
        self.events.append("begin")
        try:
            yield self.session
        except Exception:
            self.events.append("rollback")
            raise
        else:
            self.events.append("commit")
        finally:
            self.events.append("close")


def test_fingerprint_canonicalizes_metric_order_but_preserves_content() -> None:
    first = EvaluationRequest(
        prompt="q",
        response="a",
        reference_context="c",
        metrics=["faithfulness", "relevance"],
    )
    second = EvaluationRequest(
        **(first.model_dump() | {"metrics": ["relevance", "faithfulness"]})
    )
    assert canonical_metrics(first) == ["relevance", "faithfulness"]
    assert fingerprint(first, SPEC) == fingerprint(second, SPEC)
    changed = EvaluationRequest(**(second.model_dump() | {"response": "different"}))
    assert fingerprint(first, SPEC) != fingerprint(changed, SPEC)
    assert fingerprint(first, SPEC) != fingerprint(
        first, SPEC.model_copy(update={"evaluator_version": "2.0.0"})
    )
    assert len(fingerprint(first, SPEC)) == 64


@pytest.mark.parametrize("version", [-1, True, 0.5, 2**31 - 1])
def test_invalid_versions(version: object) -> None:
    with pytest.raises(ValueError):
        validate_version(version)


@pytest.mark.parametrize("key", ["", "  ", "x" * 129])
def test_invalid_keys_open_no_session(key: str) -> None:
    sessions = Sessions()
    with pytest.raises(ValueError):
        JobService(sessions).create(request(), SPEC, key)
    assert not sessions.events


def test_create_owns_short_transaction(monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = Sessions()
    stored = job()
    insert_mock = Mock(return_value=stored.id)
    monkeypatch.setattr(repository, "insert_job", insert_mock)
    monkeypatch.setattr(repository, "get_job", Mock(return_value=stored))
    result = JobService(sessions).create(request(), SPEC, "key")
    assert result.job_id == stored.id
    values = insert_mock.call_args.args[1]
    assert values["request_fingerprint"] == fingerprint(request(), SPEC)
    assert sessions.events == ["begin", "commit", "close"]


def test_idempotency_conflict_rolls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = Sessions()
    stored = job()
    stored.request_fingerprint = "0" * 64
    monkeypatch.setattr(repository, "insert_job", Mock(return_value=None))
    monkeypatch.setattr(repository, "get_by_key", Mock(return_value=stored))
    with pytest.raises(IdempotencyConflict):
        JobService(sessions).create(request(), SPEC, "key")
    assert sessions.events == ["begin", "rollback", "close"]


def test_claim_conflict_closes_session(monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = Sessions()
    transition = Mock(return_value=None)
    monkeypatch.setattr(repository, "transition", transition)
    with pytest.raises(LifecycleConflict):
        JobService(sessions).claim(uuid4(), 0)
    assert transition.call_args.args[3:] == (("queued",), "processing")
    assert sessions.events == ["begin", "rollback", "close"]


def test_invalid_completion_rolls_back_without_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = Sessions()
    monkeypatch.setattr(
        repository, "transition", Mock(return_value=job("completed", 2))
    )
    insert_mock = Mock()
    monkeypatch.setattr(repository, "insert_result", insert_mock)
    data = ResultData(metadata=SPEC.model_copy(update={"model": "wrong-model"}))
    with pytest.raises(ValueError, match="snapshot"):
        JobService(sessions).complete(uuid4(), 1, data)
    insert_mock.assert_not_called()
    assert sessions.events == ["begin", "rollback", "close"]


def test_unrequested_score_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = Sessions()
    monkeypatch.setattr(
        repository, "transition", Mock(return_value=job("completed", 2))
    )
    with pytest.raises(ValueError, match="unrequested"):
        JobService(sessions).complete(
            uuid4(), 1, ResultData(metadata=SPEC, faithfulness_score=0.5)
        )
    assert "rollback" in sessions.events


def test_failure_uses_only_fixed_public_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = Sessions()
    stored = job("failed", 1)
    stored.error_code = "evaluation_failed"
    stored.error_message = PUBLIC_ERRORS[FailureReason.EVALUATION_FAILED]
    transition = Mock(return_value=stored)
    monkeypatch.setattr(repository, "transition", transition)
    record = JobService(sessions).fail(stored.id, 0)
    assert record.error.message == "Evaluation could not be completed."
    assert transition.call_args.args[3:] == (
        ("queued", "processing"),
        "failed",
        ("evaluation_failed", record.error.message),
    )
    with pytest.raises(ValueError):
        JobService(sessions).fail(stored.id, 0, "password=do-not-store")


def test_transition_sql_contains_state_version_and_result_guards() -> None:
    session = Mock()
    session.scalars.return_value.one_or_none.return_value = None
    repository.transition(session, uuid4(), 7, ("processing",), "completed")
    statement = session.scalars.call_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect()))
    assert "evaluation_jobs.state_version =" in sql
    assert "evaluation_jobs.status IN" in sql
    assert "NOT (EXISTS" in sql
    assert "clock_timestamp()" in sql
    assert "RETURNING evaluation_jobs.id" in sql
    session.commit.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("relevance_score", -1),
        ("faithfulness_score", 2),
        ("processing_latency_ms", -1),
        ("estimated_cost_usd", "NaN"),
        ("estimated_cost_usd", "0.00000000001"),
        ("token_usage", {"input_tokens": 2**63}),
    ],
)
def test_invalid_result_data(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        ResultData(**{field: value, "metadata": SPEC})


def test_missing_result_measurements_are_none() -> None:
    data = ResultData(metadata=SPEC)
    assert data.relevance_score is None and data.faithfulness_score is None
    assert data.token_usage is None and data.estimated_cost_usd is None


def test_successful_completion_writes_nulls_in_one_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = Sessions()
    stored = job("completed", 2)
    monkeypatch.setattr(repository, "transition", Mock(return_value=stored))
    write = Mock()
    monkeypatch.setattr(repository, "insert_result", write)
    result = JobService(sessions).complete(stored.id, 1, ResultData(metadata=SPEC))
    values = write.call_args.args[1]
    assert result.status == "completed"
    assert values["job_id"] == stored.id
    for field in (
        "relevance_score",
        "faithfulness_score",
        "processing_latency_ms",
        "input_tokens",
        "output_tokens",
        "estimated_cost_usd",
    ):
        assert values[field] is None
    assert sessions.events == ["begin", "commit", "close"]


def test_result_write_error_rolls_back_and_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = Sessions()
    monkeypatch.setattr(
        repository, "transition", Mock(return_value=job("completed", 2))
    )
    monkeypatch.setattr(
        repository, "insert_result", Mock(side_effect=RuntimeError("test"))
    )
    with pytest.raises(RuntimeError):
        JobService(sessions).complete(uuid4(), 1, ResultData(metadata=SPEC))
    assert sessions.events == ["begin", "rollback", "close"]


def test_idempotency_replay_returns_current_terminal_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = Sessions()
    stored = job("completed", 2)
    stored.request_fingerprint = fingerprint(request(), SPEC)
    monkeypatch.setattr(repository, "insert_job", Mock(return_value=None))
    monkeypatch.setattr(repository, "get_by_key", Mock(return_value=stored))
    record = JobService(sessions).create(request(), SPEC, "key")
    assert record.status == "completed" and record.state_version == 2


def test_keyed_insert_does_not_overwrite_existing_job() -> None:
    session = Mock()
    repository.insert_job(session, {"idempotency_key": "key"})
    sql = str(session.execute.call_args.args[0].compile(dialect=postgresql.dialect()))
    assert (
        "ON CONFLICT ON CONSTRAINT uq_evaluation_jobs_idempotency_key DO NOTHING" in sql
    )
    assert "DO UPDATE" not in sql
    session.commit.assert_not_called()


def test_factory_and_service_imports_open_no_connections() -> None:
    code = (
        "import psycopg; "
        "forbidden=lambda *a, **k: "
        "(_ for _ in ()).throw(AssertionError('unexpected connection')); "
        "psycopg.connect=forbidden; "
        "from llm_eval.db.session import build_engine, build_session_factory; "
        "from llm_eval.services.jobs import JobService; "
        "from llm_eval.config import DatabaseSettings; "
        "settings=DatabaseSettings(database_url="
        "'postgresql+psycopg://test:placeholder@localhost/unit_test_db'); "
        "engine=build_engine(settings); factory=build_session_factory(engine); "
        "service=JobService(factory); assert engine.pool.checkedout()==0; "
        "engine.dispose()"
    )
    subprocess.run([sys.executable, "-I", "-c", code], check=True)


def test_completed_job_without_result_is_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = Sessions()
    stored = job("completed", 2)
    monkeypatch.setattr(repository, "get_job", Mock(return_value=stored))
    monkeypatch.setattr(repository, "get_result", Mock(return_value=None))
    with pytest.raises(LifecycleConflict, match="no stored result"):
        JobService(sessions).get_result(stored.id)
    assert sessions.events == ["begin", "rollback", "close"]

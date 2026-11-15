"""Opt-in tests against an existing dedicated llm_eval_test database only."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import pytest
from alembic.config import Config
from sqlalchemy import delete, func, inspect, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from alembic import command
from llm_eval.config import DatabaseSettings
from llm_eval.db.models import EvaluationJob, EvaluationResult
from llm_eval.db.session import build_engine, build_session_factory
from llm_eval.persistence import jobs as repository
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import (
    EvaluatorSpec,
    FailureReason,
    IdempotencyConflict,
    JobService,
    LifecycleConflict,
    ResultData,
)

pytestmark = pytest.mark.integration
SPEC = EvaluatorSpec(evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0")
REQUEST = EvaluationRequest(prompt="question", response="answer", metrics=["relevance"])


@pytest.fixture(scope="module")
def database():
    raw = os.environ.get("LLM_EVAL_INTEGRATION_DATABASE_URL")
    if not raw:
        pytest.skip(
            "Dedicated integration URL not supplied; no database setup performed"
        )
    settings = DatabaseSettings(database_url=raw)
    url = make_url(settings.database_url.get_secret_value())
    if (
        url.database != "llm_eval_test"
        or url.host not in {"127.0.0.1", "localhost"}
        or url.port != 55432
        or url.query
    ):
        pytest.fail(
            "Integration URL must target local llm_eval_test:55432 only", pytrace=False
        )
    engine = build_engine(settings)
    with engine.connect() as connection:
        assert (
            connection.exec_driver_sql("SELECT current_database()").scalar_one()
            == "llm_eval_test"
        )
        names = set(inspect(connection).get_table_names())
        assert names <= {"evaluation_jobs", "evaluation_results", "alembic_version"}
    previous = os.environ.get("LLM_EVAL_DATABASE_URL")
    os.environ["LLM_EVAL_DATABASE_URL"] = settings.database_url.get_secret_value()
    try:
        command.upgrade(
            Config(str(Path(__file__).parents[2] / "alembic.ini")),
            "0001_evaluation_schema",
        )
    finally:
        if previous is None:
            os.environ.pop("LLM_EVAL_DATABASE_URL", None)
        else:
            os.environ["LLM_EVAL_DATABASE_URL"] = previous
    yield engine, settings
    engine.dispose()


@pytest.fixture
def harness(database):
    engine, settings = database
    service = JobService(build_session_factory(engine))
    created = []

    def submit(key=None):
        record = service.create(REQUEST, SPEC, key)
        created.append(record.job_id)
        return record

    yield service, engine, settings, submit
    if created:
        with engine.begin() as connection:
            connection.execute(
                delete(EvaluationJob).where(EvaluationJob.id.in_(created))
            )


def test_creation_retrieval_and_nulls(harness) -> None:
    service, _, _, submit = harness
    queued = submit()
    assert service.get(queued.job_id) == queued
    assert service.get(uuid4()) is None
    assert service.get_result(queued.job_id) is None
    claimed = service.claim(queued.job_id, queued.state_version)
    service.complete(claimed.job_id, claimed.state_version, ResultData(metadata=SPEC))
    result = service.get_result(queued.job_id)
    assert result.status == "completed" and result.relevance_score is None
    assert result.token_usage is None and result.estimated_cost_usd is None


@pytest.mark.parametrize("claim_first", [False, True])
def test_failure_and_terminal_states(harness, claim_first: bool) -> None:
    service, engine, _, submit = harness
    record = submit()
    if claim_first:
        record = service.claim(record.job_id, record.state_version)
    failed = service.fail(
        record.job_id, record.state_version, FailureReason.EVALUATION_FAILED
    )
    assert failed.error.message == "Evaluation could not be completed."
    assert service.get_result(record.job_id) is None
    with engine.connect() as connection:
        assert (
            connection.execute(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == record.job_id)
            ).scalar_one()
            == 0
        )
    with pytest.raises(LifecycleConflict):
        service.claim(failed.job_id, failed.state_version)
    with pytest.raises(LifecycleConflict):
        service.complete(failed.job_id, failed.state_version, ResultData(metadata=SPEC))


def compete(action):
    barrier = Barrier(2)

    def call():
        barrier.wait(timeout=10)
        try:
            action()
            return True
        except LifecycleConflict:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(call) for _ in range(2)]
        assert sorted(future.result(timeout=20) for future in futures) == [False, True]


def test_duplicate_claims(harness) -> None:
    service, _, _, submit = harness
    record = submit()
    compete(lambda: service.claim(record.job_id, record.state_version))
    assert service.get(record.job_id).state_version == 1


def test_competing_completions(harness) -> None:
    service, engine, _, submit = harness
    record = submit()
    claimed = service.claim(record.job_id, record.state_version)
    compete(
        lambda: service.complete(
            claimed.job_id,
            claimed.state_version,
            ResultData(metadata=SPEC, relevance_score=0.5),
        )
    )
    assert service.get(record.job_id).state_version == 2
    with engine.connect() as connection:
        assert (
            connection.execute(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == record.job_id)
            ).scalar_one()
            == 1
        )


def test_stale_versions(harness) -> None:
    service, _, _, submit = harness
    record = submit()
    service.claim(record.job_id, record.state_version)
    with pytest.raises(LifecycleConflict):
        service.fail(record.job_id, record.state_version)
    with pytest.raises(LifecycleConflict):
        service.complete(record.job_id, record.state_version, ResultData(metadata=SPEC))


def test_completion_versus_failure_race(harness) -> None:
    service, engine, _, submit = harness
    queued = submit()
    claimed = service.claim(queued.job_id, queued.state_version)
    barrier = Barrier(2)

    def transition(complete: bool) -> bool:
        # Each service operation owns a separate session and transaction.
        barrier.wait(timeout=10)
        try:
            if complete:
                service.complete(
                    claimed.job_id,
                    claimed.state_version,
                    ResultData(metadata=SPEC, relevance_score=0.5),
                )
            else:
                service.fail(claimed.job_id, claimed.state_version)
            return True
        except LifecycleConflict:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(transition, complete) for complete in (True, False)]
        outcomes = [future.result(timeout=20) for future in futures]
    assert sorted(outcomes) == [False, True]
    final = service.get(claimed.job_id)
    assert final.state_version == claimed.state_version + 1
    assert final.status == ("completed" if outcomes[0] else "failed")
    assert final.finished_at is not None
    with engine.connect() as connection:
        count = connection.execute(
            select(func.count())
            .select_from(EvaluationResult)
            .where(EvaluationResult.job_id == claimed.job_id)
        ).scalar_one()
    assert count == (1 if outcomes[0] else 0)
    result = service.get_result(claimed.job_id)
    if outcomes[0]:
        assert result is not None and result.relevance_score == 0.5
        assert final.error is None
    else:
        assert result is None and final.error is not None
    # Neither a stale version nor knowledge of the terminal version reopens it.
    for version in (claimed.state_version, final.state_version):
        with pytest.raises(LifecycleConflict):
            service.complete(claimed.job_id, version, ResultData(metadata=SPEC))
        with pytest.raises(LifecycleConflict):
            service.fail(claimed.job_id, version)
    assert service.get(claimed.job_id) == final


def test_completion_failure_rolls_back_state(harness, monkeypatch) -> None:
    service, _, _, submit = harness
    record = submit()
    claimed = service.claim(record.job_id, record.state_version)

    def fail(*args, **kwargs):
        raise RuntimeError("injected result write failure")

    monkeypatch.setattr(repository, "insert_result", fail)
    with pytest.raises(RuntimeError):
        service.complete(
            claimed.job_id, claimed.state_version, ResultData(metadata=SPEC)
        )
    assert service.get(record.job_id) == claimed
    assert service.get_result(record.job_id) is None


def test_idempotent_submission(harness) -> None:
    service, _, _, submit = harness
    key = f"test-{uuid4()}"
    first = submit(key)
    assert submit(key).job_id == first.job_id
    with pytest.raises(IdempotencyConflict):
        service.create(
            EvaluationRequest(prompt="different", response="a", metrics=["relevance"]),
            SPEC,
            key,
        )


def test_concurrent_idempotency_reuse(harness) -> None:
    _, _, _, submit = harness
    barrier = Barrier(2)
    key = f"test-{uuid4()}"

    def call():
        barrier.wait(timeout=10)
        return submit(key).job_id

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(call) for _ in range(2)]
        assert len({future.result(timeout=20) for future in futures}) == 1


def test_duplicate_result_constraint(harness) -> None:
    service, engine, _, submit = harness
    record = submit()
    claimed = service.claim(record.job_id, 0)
    service.complete(record.job_id, claimed.state_version, ResultData(metadata=SPEC))
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(
            EvaluationResult.__table__.insert().values(job_id=record.job_id)
        )


def test_data_survives_engine_recreation(harness) -> None:
    _, engine, settings, submit = harness
    record = submit()
    engine.dispose()
    replacement = build_engine(settings)
    try:
        assert (
            JobService(build_session_factory(replacement)).get(record.job_id) == record
        )
    finally:
        replacement.dispose()

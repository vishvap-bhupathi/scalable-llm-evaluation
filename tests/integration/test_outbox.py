"""Pending until the approved 0002 migration is applied to llm_eval_test."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError

from llm_eval.db.models import EvaluationAttempt, EvaluationJob, EvaluationOutbox
from llm_eval.db.session import build_session_factory
from llm_eval.persistence import jobs as repository
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import EvaluatorSpec, IdempotencyConflict, JobService

pytestmark = pytest.mark.integration
REQUEST = EvaluationRequest(prompt="question", response="answer", metrics=["relevance"])
SPEC = EvaluatorSpec(evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0")


@pytest.fixture
def outbox_harness(database):
    engine, _ = database
    service = JobService(build_session_factory(engine))
    keys = []

    def create(key=None):
        key = key or f"outbox-test-{uuid4()}"
        keys.append(key)
        return service.create(REQUEST, SPEC, key)

    try:
        yield engine, service, create
    finally:
        if keys:
            with engine.begin() as connection:
                connection.execute(
                    delete(EvaluationJob).where(EvaluationJob.idempotency_key.in_(keys))
                )


def count(engine, model, **filters):
    with engine.connect() as connection:
        return connection.execute(
            select(func.count()).select_from(model).filter_by(**filters)
        ).scalar_one()


def test_job_and_initial_event_commit_without_processing(outbox_harness):
    engine, service, create = outbox_harness
    job = create()
    assert count(engine, EvaluationOutbox, job_id=job.job_id) == 1
    with engine.connect() as connection:
        row = (
            connection.execute(
                select(EvaluationOutbox).where(EvaluationOutbox.job_id == job.job_id)
            )
            .mappings()
            .one()
        )
    assert row["delivery_generation"] == 1 and row["schema_version"] == 1
    assert row["published_at"] is None and row["publication_attempts"] == 0
    assert service.get(job.job_id).status == "queued"
    assert count(engine, EvaluationAttempt, job_id=job.job_id) == 0


def test_outbox_write_failure_rolls_back_both_records(outbox_harness, monkeypatch):
    engine, _, create = outbox_harness
    original = repository.insert_initial_outbox
    before = (count(engine, EvaluationJob), count(engine, EvaluationOutbox))

    def fail_after_flush(session, job_id):
        original(session, job_id)
        raise RuntimeError("injected failure after event flush")

    monkeypatch.setattr(repository, "insert_initial_outbox", fail_after_flush)
    with pytest.raises(RuntimeError, match="event flush"):
        create()
    assert (count(engine, EvaluationJob), count(engine, EvaluationOutbox)) == before


def test_replay_and_conflict_do_not_add_events(outbox_harness):
    engine, service, create = outbox_harness
    key = f"outbox-test-{uuid4()}"
    first = create(key)
    assert create(key).job_id == first.job_id
    with pytest.raises(IdempotencyConflict):
        service.create(
            EvaluationRequest(
                prompt="different", response="answer", metrics=["relevance"]
            ),
            SPEC,
            key,
        )
    assert count(engine, EvaluationOutbox, job_id=first.job_id) == 1


def test_concurrent_submissions_create_one_event(outbox_harness):
    engine, _, create = outbox_harness
    key = f"outbox-test-{uuid4()}"
    barrier = Barrier(2)

    def submit():
        barrier.wait(timeout=10)
        return create(key)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(submit) for _ in range(2)]
        records = [future.result(timeout=20) for future in futures]
    assert records[0].job_id == records[1].job_id
    assert count(engine, EvaluationOutbox, job_id=records[0].job_id) == 1


def test_outbox_generation_unique_constraint(outbox_harness):
    engine, _, create = outbox_harness
    record = create()
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(
            EvaluationOutbox.__table__.insert().values(
                job_id=record.job_id, delivery_generation=1
            )
        )
    assert count(engine, EvaluationOutbox, job_id=record.job_id) == 1


@pytest.mark.parametrize("attempt", [False, True])
def test_delivery_records_reject_orphan_job(outbox_harness, attempt):
    engine, _, _ = outbox_harness
    model = EvaluationAttempt if attempt else EvaluationOutbox
    values = {"job_id": uuid4()}
    if attempt:
        values |= {
            "attempt_number": 1,
            "delivery_generation": 1,
            "claim_token": uuid4(),
            "worker_id": "test-worker",
        }
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(model.__table__.insert().values(**values))


@pytest.mark.parametrize("generation", [0, -1])
def test_outbox_generation_must_be_positive(outbox_harness, generation):
    engine, _, create = outbox_harness
    record = create()
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(
            EvaluationOutbox.__table__.insert().values(
                job_id=record.job_id, delivery_generation=generation
            )
        )

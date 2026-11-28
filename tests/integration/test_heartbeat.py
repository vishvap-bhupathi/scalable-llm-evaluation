"""Opt-in PostgreSQL heartbeat checks; no Redis or recovery process involved."""

import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, select, update
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import (
    EvaluationAttempt,
    EvaluationJob,
    EvaluationOutbox,
    EvaluationResult,
)
from llm_eval.db.session import build_session_factory
from llm_eval.dispatch.contracts import EventEnvelope
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import (
    EvaluatorSpec,
    FailureReason,
    JobService,
    LifecycleConflict,
    ResultData,
)
from llm_eval.services.worker_jobs import WorkerJobService

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_HEARTBEAT_INTEGRATION") != "1",
        reason="Heartbeat integration requires separate explicit approval",
    ),
]


@pytest.fixture
def heartbeat_harness(database):
    engine, _ = database
    sessions = build_session_factory(engine)
    jobs = JobService(sessions)
    keys = []

    def claim(timeout=120):
        key = f"heartbeat-test-{uuid4()}"
        keys.append(key)
        record = jobs.create(
            EvaluationRequest(prompt="q", response="a", metrics=["relevance"]),
            EvaluatorSpec(
                evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
            ),
            key,
        )
        with engine.connect() as connection:
            event_id = connection.execute(
                select(EvaluationOutbox.id).where(
                    EvaluationOutbox.job_id == record.job_id
                )
            ).scalar_one()
        service = WorkerJobService(sessions, execution_timeout_seconds=timeout)
        claimed = service.claim_event(
            EventEnvelope(
                event_id=event_id, job_id=record.job_id, delivery_generation=1
            ),
            "heartbeat-worker",
            60,
        )
        return service, claimed

    try:
        yield engine, jobs, claim
    finally:
        if keys:
            with engine.begin() as connection:
                connection.execute(
                    delete(EvaluationJob).where(EvaluationJob.idempotency_key.in_(keys))
                )


def test_real_heartbeat_renews_without_version_change(heartbeat_harness):
    engine, jobs, acquire = heartbeat_harness
    service, claim = acquire()
    with engine.connect() as connection:
        old = connection.execute(
            select(EvaluationJob.lease_expires_at).where(
                EvaluationJob.id == claim.job.job_id
            )
        ).scalar_one()
    renewed = service.heartbeat(claim, 90)
    assert engine.pool.checkedout() == 0
    # Renewal returned its connection and locks before evaluation/finalization.
    with engine.begin() as connection:
        for model in (EvaluationJob, EvaluationAttempt):
            connection.execute(
                select(model)
                .where(
                    model.id == claim.job.job_id
                    if model is EvaluationJob
                    else model.job_id == claim.job.job_id
                )
                .with_for_update(nowait=True)
            ).all()
    assert old < renewed <= claim.execution_deadline
    assert jobs.get(claim.job.job_id).state_version == claim.job.state_version
    with engine.connect() as connection:
        heartbeat = connection.execute(
            select(EvaluationAttempt.heartbeat_at).where(
                EvaluationAttempt.job_id == claim.job.job_id
            )
        ).scalar_one()
    assert heartbeat >= claim.job.started_at
    service.complete(claim, ResultData(metadata=claim.job.evaluator_config))
    assert jobs.get(claim.job.job_id).status == "completed"


@pytest.mark.parametrize("state", ["stale", "expired", "completed", "failed"])
def test_heartbeat_cannot_renew_invalid_attempt(heartbeat_harness, state):
    engine, _, acquire = heartbeat_harness
    service, claim = acquire()
    if state == "stale":
        claim = replace(claim, token=uuid4())
    elif state == "expired":
        with engine.begin() as connection:
            connection.execute(
                update(EvaluationJob)
                .where(EvaluationJob.id == claim.job.job_id)
                .values(lease_expires_at=EvaluationJob.started_at)
            )
    elif state == "completed":
        service.complete(claim, ResultData(metadata=claim.job.evaluator_config))
    else:
        service.fail(claim, FailureReason.EVALUATION_FAILED)
    with pytest.raises(LifecycleConflict):
        service.heartbeat(claim)


def test_renewal_and_initial_claim_are_capped_at_deadline(heartbeat_harness):
    engine, _, acquire = heartbeat_harness
    service, claim = acquire(timeout=10)
    with engine.connect() as connection:
        initial = connection.execute(
            select(EvaluationJob.lease_expires_at).where(
                EvaluationJob.id == claim.job.job_id
            )
        ).scalar_one()
    assert initial == claim.execution_deadline
    assert service.heartbeat(claim, 3600) == claim.execution_deadline
    assert (
        service.heartbeat(
            replace(
                claim, execution_deadline=claim.execution_deadline + timedelta(hours=1)
            ),
            3600,
        )
        == claim.execution_deadline
    )


def test_expired_execution_deadline_is_not_revived(heartbeat_harness):
    engine, _, acquire = heartbeat_harness
    service, claim = acquire()
    # Move only test-owned start times into the past, with a still-live lease.
    with engine.begin() as connection:
        now = connection.scalar(select(func.clock_timestamp()))
        past = now - timedelta(seconds=121)
        connection.execute(
            update(EvaluationJob)
            .where(EvaluationJob.id == claim.job.job_id)
            .values(
                submitted_at=past,
                started_at=past,
                lease_expires_at=now + timedelta(seconds=30),
            )
        )
        connection.execute(
            update(EvaluationAttempt)
            .where(EvaluationAttempt.job_id == claim.job.job_id)
            .values(started_at=past, heartbeat_at=past)
        )
    with pytest.raises(LifecycleConflict):
        service.heartbeat(claim)


@pytest.mark.parametrize("terminal", ["completed", "failed"])
def test_heartbeat_and_finalization_serialize(heartbeat_harness, terminal):
    engine, jobs, acquire = heartbeat_harness
    service, claim = acquire()
    barrier = Barrier(2)

    def renew():
        barrier.wait(timeout=5)
        try:
            service.heartbeat(claim)
            return "renewed"
        except LifecycleConflict:
            return "terminal"

    def finish():
        barrier.wait(timeout=5)
        if terminal == "completed":
            service.complete(claim, ResultData(metadata=claim.job.evaluator_config))
        else:
            service.fail(claim, FailureReason.EVALUATION_FAILED)

    with ThreadPoolExecutor(max_workers=2) as pool:
        pulse, completion = pool.submit(renew), pool.submit(finish)
        completion.result(timeout=10)
        assert pulse.result(timeout=10) in {"renewed", "terminal"}
    final = jobs.get(claim.job.job_id)
    assert (
        final.status == terminal and final.state_version == claim.job.state_version + 1
    )
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(EvaluationAttempt.status).where(
                    EvaluationAttempt.job_id == claim.job.job_id
                )
            )
            == terminal
        )
        assert connection.scalar(
            select(func.count())
            .select_from(EvaluationResult)
            .where(EvaluationResult.job_id == claim.job.job_id)
        ) == (1 if terminal == "completed" else 0)
    with pytest.raises(LifecycleConflict):
        service.heartbeat(claim)


def test_attempt_write_failure_rolls_back_lease_renewal(heartbeat_harness):
    engine, jobs, acquire = heartbeat_harness
    service, claim = acquire()

    def snapshot():
        with engine.connect() as connection:
            return connection.execute(
                select(
                    EvaluationJob.lease_expires_at,
                    EvaluationJob.state_version,
                    EvaluationAttempt.heartbeat_at,
                )
                .join(EvaluationAttempt, EvaluationAttempt.job_id == EvaluationJob.id)
                .where(EvaluationJob.id == claim.job.job_id)
            ).one()

    before = snapshot()
    writes = []

    def fail_attempt_write(conn, cursor, statement, parameters, context, many):
        if statement.startswith("UPDATE evaluation_jobs SET"):
            writes.append("job")
        if statement.startswith("UPDATE evaluation_attempts SET"):
            assert writes == ["job"]
            writes.append("attempt")
            raise OperationalError("injected attempt write failure", {}, Exception())

    event.listen(engine, "before_cursor_execute", fail_attempt_write)
    try:
        with pytest.raises(OperationalError):
            service.heartbeat(claim, 90)
    finally:
        event.remove(engine, "before_cursor_execute", fail_attempt_write)
    assert writes == ["job", "attempt"]
    assert snapshot() == before
    assert engine.pool.checkedout() == 0
    assert jobs.get(claim.job.job_id).status == "processing"

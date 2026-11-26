"""Opt-in recovery verification; use only the dedicated PostgreSQL database."""

import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event
from time import monotonic
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, select, update
from sqlalchemy.exc import IntegrityError, OperationalError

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
from llm_eval.services.recovery import RecoveryService, RecoverySettings
from llm_eval.services.worker_jobs import ClaimDecision, WorkerJobService

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_RECOVERY_INTEGRATION") != "1",
        reason="Recovery integration requires opt-in and dedicated test database",
    ),
]


@pytest.fixture
def recovery_harness(database):
    engine, _ = database
    sessions = build_session_factory(engine)
    jobs = JobService(sessions)
    workers = WorkerJobService(sessions)
    recovery = RecoveryService(sessions, jitter=lambda a, b: 0)
    keys = []

    def claim(job_id):
        with engine.connect() as connection:
            row = connection.execute(
                select(EvaluationOutbox.id, EvaluationOutbox.delivery_generation)
                .where(EvaluationOutbox.job_id == job_id)
                .order_by(EvaluationOutbox.delivery_generation.desc())
                .limit(1)
            ).one()
        envelope = EventEnvelope(
            event_id=row.id, job_id=job_id, delivery_generation=row.delivery_generation
        )
        return workers.claim_event(envelope, "recovery-test-worker", 60), envelope

    def create():
        key = f"recovery-test-{uuid4()}"
        keys.append(key)
        job = jobs.create(
            EvaluationRequest(
                prompt="red blue", response="blue green", metrics=["relevance"]
            ),
            EvaluatorSpec(
                evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
            ),
            key,
        )
        item, envelope = claim(job.job_id)
        return item, envelope

    def expire(item):
        with engine.begin() as connection:
            connection.execute(
                update(EvaluationJob)
                .where(EvaluationJob.id == item.job.job_id)
                .values(lease_expires_at=EvaluationJob.started_at)
            )

    try:
        yield engine, sessions, jobs, workers, recovery, create, claim, expire
    finally:
        if keys:
            with engine.begin() as connection:
                connection.execute(
                    delete(EvaluationJob).where(EvaluationJob.idempotency_key.in_(keys))
                )


def test_retry_and_stale_worker_fencing(recovery_harness):
    engine, _, jobs, workers, recovery, create, claim_next, expire = recovery_harness
    item, old_envelope = create()
    assert recovery.recover_once() == []  # A live lease is never recovered.
    expire(item)
    reports = recovery.recover_once()
    assert len(reports) == 1 and reports[0].outcome == "retry_scheduled"
    with engine.connect() as connection:
        job = connection.execute(
            select(EvaluationJob.__table__).where(EvaluationJob.id == item.job.job_id)
        ).one()
        assert (
            job.status == "queued" and job.state_version == item.job.state_version + 1
        )
        assert job.delivery_generation == 2 and job.attempt_count == 1
        assert job.claim_token is job.worker_id is job.lease_expires_at is None
        assert job.started_at is job.finished_at is job.error_code is None
        assert job.submitted_at == item.job.submitted_at
        outbox = connection.execute(
            select(EvaluationOutbox.__table__)
            .where(EvaluationOutbox.job_id == job.id)
            .order_by(EvaluationOutbox.delivery_generation)
        ).all()
        assert len(outbox) == 2
        assert outbox[1].available_at == job.next_attempt_at
        attempt = connection.execute(
            select(EvaluationAttempt.__table__).where(
                EvaluationAttempt.job_id == job.id
            )
        ).one()
        assert (
            attempt.status == "abandoned"
            and attempt.error_code == "worker_lease_expired"
        )
    assert recovery.recover_once() == []
    assert workers.claim_event(old_envelope, "old-delivery", 60) == ClaimDecision(
        "obsolete"
    )
    newer, _ = claim_next(item.job.job_id)
    assert newer.token != item.token
    for action in [
        lambda: workers.heartbeat(item),
        lambda: workers.complete(item, ResultData(metadata=item.job.evaluator_config)),
        lambda: workers.fail(item, FailureReason.EVALUATION_FAILED),
    ]:
        with pytest.raises(LifecycleConflict):
            action()
    workers.complete(
        newer, ResultData(relevance_score=1 / 3, metadata=newer.job.evaluator_config)
    )
    assert jobs.get(item.job.job_id).status == "completed"


def test_three_attempt_limit_preserves_history_without_result(recovery_harness):
    engine, _, jobs, workers, recovery, create, claim_next, expire = recovery_harness
    item, _ = create()
    original = item.job.submitted_at
    for number in range(1, 4):
        expire(item)
        report = recovery.recover_once()
        assert report[0].outcome == (
            "retry_scheduled" if number < 3 else "attempts_exhausted"
        )
        if number < 3:
            item, _ = claim_next(item.job.job_id)
    job = jobs.get(item.job.job_id)
    assert job.status == "failed" and job.submitted_at == original
    assert job.error.code == "execution_attempts_exhausted"
    with engine.connect() as connection:
        attempts = connection.execute(
            select(EvaluationAttempt.status, EvaluationAttempt.attempt_number)
            .where(EvaluationAttempt.job_id == job.job_id)
            .order_by(EvaluationAttempt.attempt_number)
        ).all()
        assert attempts == [("abandoned", 1), ("abandoned", 2), ("abandoned", 3)]
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
            )
            == 3
        )
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == job.job_id)
            )
            == 0
        )
    assert recovery.recover_once() == []
    with pytest.raises(LifecycleConflict):
        workers.complete(item, ResultData(metadata=item.job.evaluator_config))


def test_competing_recovery_calls_schedule_one_event(recovery_harness):
    engine, sessions, _, _, _, create, _, expire = recovery_harness
    item, _ = create()
    expire(item)
    first = GatedSessions(sessions)
    second = GatedSessions(sessions, hold=False)
    with paused_operation(
        first, lambda: RecoveryService(first).recover_once()
    ) as pending:
        # First recovery has executed all writes, but has NOT committed or unlocked.
        assert RecoveryService(second).recover_once() == []
        assert first.pid != second.pid
        # Other connections still see the original committed processing record.
        with engine.connect() as connection:
            assert (
                connection.scalar(
                    select(EvaluationJob.status).where(
                        EvaluationJob.id == item.job.job_id
                    )
                )
                == "processing"
            )
    assert len(pending.result(timeout=5)) == 1
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == item.job.job_id)
            )
            == 2
        )
        assert (
            connection.scalar(
                select(EvaluationJob.state_version).where(
                    EvaluationJob.id == item.job.job_id
                )
            )
            == item.job.state_version + 1
        )


def test_outbox_failure_rolls_back_requeue_and_abandonment(recovery_harness):
    engine, _, jobs, _, recovery, create, _, expire = recovery_harness
    item, _ = create()
    expire(item)

    def reject_insert(conn, cursor, statement, parameters, context, many):
        if statement.startswith("INSERT INTO evaluation_outbox"):
            raise OperationalError("injected outbox failure", {}, Exception())

    event.listen(engine, "before_cursor_execute", reject_insert)
    try:
        with pytest.raises(OperationalError):
            recovery.recover_once()
    finally:
        event.remove(engine, "before_cursor_execute", reject_insert)
    assert jobs.get(item.job.job_id).status == "processing"
    assert jobs.get(item.job.job_id).state_version == item.job.state_version
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(EvaluationAttempt.status).where(
                    EvaluationAttempt.job_id == item.job.job_id
                )
            )
            == "processing"
        )
        assert (
            connection.scalar(
                select(EvaluationJob.claim_token).where(
                    EvaluationJob.id == item.job.job_id
                )
            )
            == item.token
        )
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == item.job.job_id)
            )
            == 1
        )


def test_bounded_batch_and_due_timestamp(recovery_harness):
    engine, sessions, _, workers, _, create, _, expire = recovery_harness
    first, envelope = create()
    second, _ = create()
    expire(first)
    expire(second)
    service = RecoveryService(
        sessions,
        RecoverySettings(batch_size=1, base_delay_seconds=300),
        jitter=lambda a, b: b,
    )
    assert len(service.recover_once()) == 1
    with engine.connect() as connection:
        due = connection.scalar(
            select(EvaluationJob.next_attempt_at).where(
                EvaluationJob.id == first.job.job_id
            )
        )
        assert due > connection.scalar(select(func.clock_timestamp()))
        next_event = connection.scalar(
            select(EvaluationOutbox.id).where(
                EvaluationOutbox.job_id == first.job.job_id,
                EvaluationOutbox.delivery_generation == 2,
            )
        )
    assert workers.claim_event(
        EventEnvelope(
            event_id=next_event, job_id=envelope.job_id, delivery_generation=2
        ),
        "early-worker",
        60,
    ) == ClaimDecision("not_due")
    assert len(service.recover_once()) == 1
    assert engine.pool.checkedout() == 0


def test_submission_replay_after_recovery_keeps_single_retry_event(recovery_harness):
    engine, _, jobs, _, recovery, create, _, expire = recovery_harness
    item, _ = create()
    expire(item)
    recovery.recover_once()
    with engine.connect() as connection:
        key = connection.scalar(
            select(EvaluationJob.idempotency_key).where(
                EvaluationJob.id == item.job.job_id
            )
        )
    replay = jobs.create(item.job.request, item.job.evaluator_config, key)
    assert replay.job_id == item.job.job_id and replay.status == "queued"
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == item.job.job_id)
            )
            == 2
        )


def test_missing_attempt_rolls_back_recovery(recovery_harness):
    engine, _, jobs, _, recovery, create, _, expire = recovery_harness
    item, _ = create()
    expire(item)
    # Deliberately corrupt only this fixture's record to verify fail-closed behavior.
    with engine.begin() as connection:
        connection.execute(
            delete(EvaluationAttempt).where(EvaluationAttempt.job_id == item.job.job_id)
        )
    with pytest.raises(LifecycleConflict):
        recovery.recover_once()
    assert jobs.get(item.job.job_id).status == "processing"
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(EvaluationJob.claim_token).where(
                    EvaluationJob.id == item.job.job_id
                )
            )
            == item.token
        )
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == item.job.job_id)
            )
            == 1
        )


class GatedSessions:
    """Test-only transaction gate after writes and before commit; never a daemon."""

    def __init__(self, sessions, *, hold=True):
        self.sessions = sessions
        self.hold = hold
        self.ready = Event()
        self.release = Event()
        self.pid = None

    @contextmanager
    def begin(self):
        try:
            with self.sessions.begin() as session:
                self.pid = session.scalar(select(func.pg_backend_pid()))
                yield session
                if self.hold:
                    self.ready.set()
                    assert self.release.wait(timeout=10), "transaction gate timed out"
        finally:
            self.ready.set()


@contextmanager
def paused_operation(gate, operation):
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(operation)
        try:
            assert gate.ready.wait(timeout=5), "operation did not reach its gate"
            if future.done():
                future.result(
                    timeout=1
                )  # Surface the actual error before gate assertions.
            assert not future.done(), "operation did not hold an open transaction"
            yield future
        finally:
            gate.release.set()
            future.result(timeout=5)


def snapshot(engine):
    """Full test-only records, compared in memory and never printed."""
    with engine.connect() as connection:
        return {
            model.__tablename__: connection.execute(
                select(model.__table__).order_by(*model.__table__.primary_key.columns)
            ).all()
            for model in (
                EvaluationJob,
                EvaluationAttempt,
                EvaluationOutbox,
                EvaluationResult,
            )
        }


def wait_for_blocker(engine, blocked, blocker):
    """Observe an actual PostgreSQL row-lock wait; events alone are insufficient."""
    deadline = monotonic() + 0.75
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        while monotonic() < deadline:
            pids = connection.scalar(select(func.pg_blocking_pids(blocked)))
            if blocker in pids:
                return
            Event().wait(0.005)  # Poll pacing, never the correctness condition.
    pytest.fail("Expected PostgreSQL blocking relationship was not observed")


def worker_action(workers, item, action):
    if action == "heartbeat":
        return workers.heartbeat(item, 90)
    if action == "completed":
        return workers.complete(
            item, ResultData(relevance_score=0.5, metadata=item.job.evaluator_config)
        )
    return workers.fail(item, FailureReason.EVALUATION_FAILED)


@pytest.mark.parametrize("action", ["heartbeat", "completed", "failed"])
def test_recovery_fences_overlapping_worker_operation(recovery_harness, action):
    engine, sessions, jobs, _, _, create, _, expire = recovery_harness
    item, _ = create()
    expire(item)
    recovery_gate = GatedSessions(sessions)
    worker_gate = GatedSessions(sessions, hold=False)
    workers = WorkerJobService(worker_gate)
    with paused_operation(
        recovery_gate, lambda: RecoveryService(recovery_gate).recover_once()
    ):
        with ThreadPoolExecutor(max_workers=1) as pool:
            losing = pool.submit(worker_action, workers, item, action)
            try:
                # pid is assigned before the worker attempts its locking SQL.
                deadline = monotonic() + 1
                while worker_gate.pid is None and monotonic() < deadline:
                    worker_gate.ready.wait(timeout=0.005)
                assert worker_gate.pid is not None
                assert worker_gate.pid != recovery_gate.pid
                if action == "heartbeat":
                    wait_for_blocker(engine, worker_gate.pid, recovery_gate.pid)
                else:
                    # Terminal UPDATE can reject the already-expired committed
                    # lease without waiting for recovery's uncommitted row write.
                    with pytest.raises(LifecycleConflict):
                        losing.result(timeout=5)
            finally:
                recovery_gate.release.set()
            with pytest.raises(LifecycleConflict):
                losing.result(timeout=5)
    assert jobs.get(item.job.job_id).status == "queued"
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(EvaluationAttempt.status).where(
                    EvaluationAttempt.job_id == item.job.job_id
                )
            )
            == "abandoned"
        )
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == item.job.job_id)
            )
            == 0
        )


@pytest.mark.parametrize("action", ["heartbeat", "completed", "failed"])
def test_recovery_skips_worker_owned_transaction(recovery_harness, action):
    engine, sessions, jobs, _, recovery, create, _, _ = recovery_harness
    item, _ = create()
    worker_gate = GatedSessions(sessions)
    worker = WorkerJobService(worker_gate)
    with paused_operation(worker_gate, lambda: worker_action(worker, item, action)):
        recovery_gate = GatedSessions(sessions, hold=False)
        assert RecoveryService(recovery_gate).recover_once() == []
        assert recovery_gate.pid != worker_gate.pid
    assert jobs.get(item.job.job_id).status == (
        "processing" if action == "heartbeat" else action
    )
    assert recovery.recover_once() == []
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == item.job.job_id)
            )
            == 1
        )


def test_late_batch_error_rolls_back_earlier_recovery(recovery_harness):
    engine, _, _, _, recovery, create, _, expire = recovery_harness
    first, _ = create()
    second, _ = create()
    expire(first)
    expire(second)
    before = snapshot(engine)
    inserted_for = []

    def fail_second(connection, cursor, statement, params, context, many):
        if statement.startswith("INSERT INTO evaluation_outbox"):
            job_id = context.compiled_parameters[0]["job_id"]
            inserted_for.append(job_id)
            if job_id == second.job.job_id:
                # In this same transaction the first job, attempt, and event changed.
                assert (
                    connection.scalar(
                        select(EvaluationJob.status).where(
                            EvaluationJob.id == first.job.job_id
                        )
                    )
                    == "queued"
                )
                assert (
                    connection.scalar(
                        select(EvaluationAttempt.status).where(
                            EvaluationAttempt.job_id == first.job.job_id
                        )
                    )
                    == "abandoned"
                )
                assert (
                    connection.scalar(
                        select(func.count())
                        .select_from(EvaluationOutbox)
                        .where(EvaluationOutbox.job_id == first.job.job_id)
                    )
                    == 2
                )
                raise OperationalError("injected later batch error", {}, Exception())

    event.listen(engine, "before_cursor_execute", fail_second)
    try:
        with pytest.raises(OperationalError):
            recovery.recover_once()
    finally:
        event.remove(engine, "before_cursor_execute", fail_second)
    assert inserted_for == [first.job.job_id, second.job.job_id]
    assert snapshot(engine) == before


def test_duplicate_generation_constraint_rolls_back_recovery(recovery_harness):
    engine, _, _, _, recovery, create, _, expire = recovery_harness
    item, _ = create()
    expire(item)
    # Deliberately create an unexpected future event using only this test job.
    with engine.begin() as connection:
        connection.execute(
            EvaluationOutbox.__table__.insert().values(
                job_id=item.job.job_id, delivery_generation=2
            )
        )
    before = snapshot(engine)
    with pytest.raises(IntegrityError) as caught:
        recovery.recover_once()
    assert caught.value.orig.sqlstate == "23505"
    assert (
        caught.value.orig.diag.constraint_name == "uq_evaluation_outbox_job_generation"
    )
    assert snapshot(engine) == before


def test_inconsistent_result_refuses_recovery(recovery_harness):
    engine, _, _, _, recovery, create, _, expire = recovery_harness
    item, _ = create()
    expire(item)
    with engine.begin() as connection:
        connection.execute(
            EvaluationResult.__table__.insert().values(
                job_id=item.job.job_id, relevance_score=0.5
            )
        )
    before = snapshot(engine)
    with pytest.raises(LifecycleConflict):
        recovery.recover_once()
    assert snapshot(engine) == before


@pytest.mark.parametrize("terminal", ["completed", "failed"])
def test_terminal_jobs_are_untouched(recovery_harness, terminal):
    engine, _, _, workers, recovery, create, _, _ = recovery_harness
    item, _ = create()
    worker_action(workers, item, terminal)
    before = snapshot(engine)
    assert recovery.recover_once() == []
    assert snapshot(engine) == before
    with pytest.raises(LifecycleConflict):
        workers.heartbeat(item)


def test_historical_attempt_fields_are_preserved(recovery_harness):
    engine, _, _, workers, recovery, create, claim_next, expire = recovery_harness
    old, _ = create()
    expire(old)
    recovery.recover_once()
    with engine.connect() as connection:
        prior = connection.execute(
            select(EvaluationAttempt.__table__).where(
                EvaluationAttempt.claim_token == old.token
            )
        ).one()
    new, _ = claim_next(old.job.job_id)
    workers.heartbeat(new)
    expire(new)
    recovery.recover_once()
    with engine.connect() as connection:
        assert (
            connection.execute(
                select(EvaluationAttempt.__table__).where(
                    EvaluationAttempt.claim_token == old.token
                )
            ).one()
            == prior
        )
    assert prior.status == "abandoned" and prior.finished_at is not None
    assert prior.started_at == old.job.started_at
    assert prior.heartbeat_at == old.job.started_at
    assert prior.worker_id == "recovery-test-worker"
    assert prior.attempt_number == 1 and prior.delivery_generation == 1
    assert prior.error_code == "worker_lease_expired"

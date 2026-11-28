"""Prepared reconciliation DB tests; no Redis, publications, or schema changes."""

import os
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, select, update
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import EvaluationJob, EvaluationOutbox, EvaluationResult
from llm_eval.db.session import build_session_factory
from llm_eval.dispatch.contracts import ClaimedEvent
from llm_eval.persistence import outbox
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import EvaluatorSpec, JobService, ResultData
from llm_eval.services.reconciliation import (
    ReconciliationService,
    ReconciliationSettings,
)
from llm_eval.services.worker_jobs import WorkerJobService
from tests.integration.test_recovery import GatedSessions, paused_operation

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_RECONCILIATION_INTEGRATION") != "1",
        reason="Reconciliation database verification requires separate explicit opt-in",
    ),
]


@pytest.fixture
def reconciliation_harness(database):
    engine, _ = database
    sessions = build_session_factory(engine)
    jobs = JobService(sessions)
    settings = ReconciliationSettings(reconciler_id="reconciliation-test")
    service = ReconciliationService(sessions, settings, jitter=lambda low, high: high)
    keys = []

    def create(**event_values):
        key = "reconciliation-test-" + str(uuid4())
        keys.append(key)
        job = jobs.create(
            EvaluationRequest(prompt="q", response="a", metrics=["relevance"]),
            EvaluatorSpec(
                evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
            ),
            key,
        )
        with engine.begin() as c:
            past = c.scalar(select(func.clock_timestamp())) - timedelta(minutes=10)
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(
                    **(
                        {
                            "created_at": past,
                            "available_at": past,
                            "published_at": past,
                            "redis_message_id": "123-0",
                        }
                        | event_values
                    )
                )
            )
        return job

    try:
        yield engine, sessions, jobs, service, create
    finally:
        if keys:
            with engine.begin() as c:
                c.execute(
                    delete(EvaluationJob).where(EvaluationJob.idempotency_key.in_(keys))
                )


def rows(engine, job_id):
    with engine.connect() as c:
        return (
            c.execute(
                select(EvaluationJob.__table__).where(EvaluationJob.id == job_id)
            ).one(),
            c.execute(
                select(EvaluationOutbox.__table__).where(
                    EvaluationOutbox.job_id == job_id
                )
            ).one(),
        )


@pytest.mark.parametrize("explicit_due", [False, True])
def test_reservation_keeps_job_and_publication_unchanged(
    reconciliation_harness, explicit_due
):
    engine, _, _, service, create = reconciliation_harness
    job = create()
    if explicit_due:
        with engine.begin() as c:
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(next_reconciliation_at=EvaluationOutbox.published_at)
            )
    original, previous = rows(engine, job.job_id)
    claim = service.reserve_batch()[0]
    current, stored = rows(engine, job.job_id)
    assert current == original
    assert stored.published_at == previous.published_at
    assert stored.redis_message_id == "123-0" and stored.redelivery_count == 0
    assert stored.dispatch_token == claim.token and stored.dispatcher_id == claim.owner
    assert stored.dispatch_lease_expires_at == claim.lease_expires_at
    assert service.revalidate(claim)
    assert engine.pool.checkedout() == 0
    with engine.begin() as c:
        c.execute(
            select(EvaluationJob.id)
            .where(EvaluationJob.id == job.job_id)
            .with_for_update(nowait=True)
        ).one()
        c.execute(
            select(EvaluationOutbox.id)
            .where(EvaluationOutbox.job_id == job.job_id)
            .with_for_update(nowait=True)
        ).one()


@pytest.mark.parametrize(
    "reason",
    [
        "unpublished",
        "young",
        "inspection_future",
        "attempt_future",
        "stale_generation",
        "result_exists",
        "attempt_limit",
        "reserved",
        "processing",
        "completed",
        "failed",
    ],
)
def test_ineligible_jobs_or_events_are_not_reserved(reconciliation_harness, reason):
    engine, sessions, jobs, service, create = reconciliation_harness
    job = create()
    with engine.begin() as c:
        now = c.scalar(select(func.clock_timestamp()))
        if reason == "unpublished":
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(published_at=None)
            )
        elif reason == "young":
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(published_at=now)
            )
        elif reason == "inspection_future":
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(next_reconciliation_at=now + timedelta(hours=1))
            )
        elif reason == "attempt_future":
            c.execute(
                update(EvaluationJob)
                .where(EvaluationJob.id == job.job_id)
                .values(next_attempt_at=now + timedelta(hours=1))
            )
        elif reason == "stale_generation":
            c.execute(
                update(EvaluationJob)
                .where(EvaluationJob.id == job.job_id)
                .values(delivery_generation=2)
            )
        elif reason == "result_exists":
            c.execute(EvaluationResult.__table__.insert().values(job_id=job.job_id))
        elif reason == "attempt_limit":
            c.execute(
                update(EvaluationJob)
                .where(EvaluationJob.id == job.job_id)
                .values(attempt_count=3)
            )
        elif reason == "reserved":
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(
                    dispatch_token=uuid4(),
                    dispatcher_id="other",
                    dispatch_lease_expires_at=now + timedelta(minutes=5),
                )
            )
    if reason in ("processing", "completed"):
        owned = jobs.claim(job.job_id, job.state_version)
        if reason == "completed":
            jobs.complete(
                job.job_id,
                owned.state_version,
                ResultData(metadata=job.evaluator_config),
            )
    elif reason == "failed":
        jobs.fail(job.job_id, job.state_version)
    before = rows(engine, job.job_id)
    assert service.reserve_batch() == []
    assert rows(engine, job.job_id) == before


def test_rearm_same_event_hands_off_to_dispatcher_with_fresh_token(
    reconciliation_harness,
):
    engine, sessions, _, service, create = reconciliation_harness
    job = create()
    original, previous = rows(engine, job.job_id)
    claim = service.reserve_batch()[0]
    # Published reservations are invisible to the unchanged dispatcher query.
    with sessions.begin() as s:
        assert outbox.claim_due(s, "dispatcher", 10, 30) == []
    assert service.rearm(claim) and not service.rearm(claim)
    current, stored = rows(engine, job.job_id)
    assert (
        current == original
        and stored.id == previous.id
        and stored.delivery_generation == previous.delivery_generation
    )
    assert stored.published_at is None and stored.redelivery_count == 1
    assert (
        stored.dispatch_token
        is stored.dispatcher_id
        is stored.dispatch_lease_expires_at
        is None
    )
    assert stored.redis_message_id == "123-0"
    assert service.reserve_batch() == []
    with sessions.begin() as s:
        forged = ClaimedEvent(claim.envelope, claim.token, claim.owner, 1)
        assert not outbox.mark_published(s, forged, "123-0")
        dispatch = outbox.claim_due(s, "dispatcher", 10, 30)[0]
    assert dispatch.token != claim.token
    assert not service.revalidate(claim)
    assert rows(engine, job.job_id)[0] == original


@pytest.mark.parametrize("mutation", ["token", "expired", "version", "generation"])
def test_stale_reservations_cannot_change_publication(reconciliation_harness, mutation):
    engine, _, _, service, create = reconciliation_harness
    job = create()
    claim = service.reserve_batch()[0]
    if mutation == "token":
        claim = replace(claim, token=uuid4())
    else:
        with engine.begin() as c:
            if mutation == "expired":
                c.execute(
                    update(EvaluationOutbox)
                    .where(EvaluationOutbox.job_id == job.job_id)
                    .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
                )
            elif mutation == "version":
                c.execute(
                    update(EvaluationJob)
                    .where(EvaluationJob.id == job.job_id)
                    .values(state_version=EvaluationJob.state_version + 1)
                )
            else:
                c.execute(
                    update(EvaluationJob)
                    .where(EvaluationJob.id == job.job_id)
                    .values(delivery_generation=2)
                )
    before = rows(engine, job.job_id)
    for method in ("revalidate", "release", "defer", "rearm"):
        assert not getattr(service, method)(claim)
    assert rows(engine, job.job_id) == before


def test_expired_reservation_reclaimed_with_new_token(reconciliation_harness):
    engine, _, _, service, create = reconciliation_harness
    job = create()
    old = service.reserve_batch()[0]
    with engine.begin() as c:
        c.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == job.job_id)
            .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
        )
    new = service.reserve_batch()[0]
    assert new.envelope == old.envelope and new.token != old.token
    assert not service.rearm(old) and not service.release(old)
    assert service.rearm(new)
    assert rows(engine, job.job_id)[1].redelivery_count == 1


def test_outage_backoff_and_success_cooldown_are_persistent(reconciliation_harness):
    engine, _, _, service, create = reconciliation_harness
    job = create()
    for failure, seconds in [(1, 5), (2, 10)]:
        claim = service.reserve_batch()[0]
        with engine.connect() as c:
            before = c.scalar(select(func.clock_timestamp()))
        assert service.defer(claim)
        with engine.connect() as c:
            after = c.scalar(select(func.clock_timestamp()))
        _, stored = rows(engine, job.job_id)
        assert (
            before + timedelta(seconds=seconds)
            <= stored.next_reconciliation_at
            <= after + timedelta(seconds=seconds)
        )
        assert (
            stored.reconciliation_failures == failure and stored.redelivery_count == 0
        )
        assert (
            stored.last_error_code == "redis_inspection_failed"
            and stored.published_at is not None
        )
        assert service.reserve_batch() == []
        with engine.begin() as c:
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(next_reconciliation_at=EvaluationOutbox.published_at)
            )
    claim = service.reserve_batch()[0]
    assert service.release(claim)
    assert service.reserve_batch() == []
    _, stored = rows(engine, job.job_id)
    assert stored.reconciliation_failures == 0 and stored.redelivery_count == 0
    assert stored.last_error_code is None and stored.published_at is not None


@pytest.mark.parametrize("operation", ["reserve", "rearm"])
def test_competing_reconcilers_hold_genuine_overlapping_transactions(
    reconciliation_harness, operation
):
    engine, sessions, _, service, create = reconciliation_harness
    job = create()
    gate = GatedSessions(sessions)
    first = ReconciliationService(gate, service.settings)
    claim = service.reserve_batch()[0] if operation == "rearm" else None
    action = (
        (lambda: first.rearm(claim)) if operation == "rearm" else first.reserve_batch
    )
    with paused_operation(gate, action) as pending:
        if operation == "rearm":
            assert not service.rearm(claim)
        else:
            assert service.reserve_batch() == []
    result = pending.result(timeout=5)
    if operation == "rearm":
        assert result is True
    else:
        assert len(result) == 1
        assert service.rearm(result[0])
    current, stored = rows(engine, job.job_id)
    assert stored.redelivery_count == 1 and current.attempt_count == 0
    with engine.connect() as c:
        assert c.scalar(select(func.count()).select_from(EvaluationOutbox)) == 1


def test_worker_claim_and_terminal_state_defeat_reservation(reconciliation_harness):
    engine, sessions, jobs, service, create = reconciliation_harness
    job = create()
    claim = service.reserve_batch()[0]
    execution = WorkerJobService(sessions)
    owned = execution.claim_event(claim.envelope, "worker", 60)
    assert not service.rearm(claim) and not service.defer(claim)
    execution.complete(owned, ResultData(metadata=job.evaluator_config))
    before = rows(engine, job.job_id)
    assert not service.release(claim) and service.reserve_batch() == []
    assert (
        rows(engine, job.job_id) == before
        and jobs.get(job.job_id).status == "completed"
    )


def test_rearm_write_failure_rolls_back_and_releases_sessions(reconciliation_harness):
    engine, _, _, service, create = reconciliation_harness
    job = create()
    claim = service.reserve_batch()[0]
    before = rows(engine, job.job_id)
    seen = []

    def injected(conn, cursor, statement, parameters, context, many):
        if (
            statement.startswith("UPDATE evaluation_outbox")
            and "redelivery_count" in statement
        ):
            seen.append(True)
            raise OperationalError("injected after UPDATE", {}, Exception())

    event.listen(engine, "after_cursor_execute", injected)
    try:
        with pytest.raises(OperationalError):
            service.rearm(claim)
    finally:
        event.remove(engine, "after_cursor_execute", injected)
    assert seen == [True] and rows(engine, job.job_id) == before
    assert engine.pool.checkedout() == 0


def test_batch_limit_is_respected(reconciliation_harness):
    _, sessions, _, service, create = reconciliation_harness
    create()
    create()
    small = ReconciliationService(
        sessions, service.settings.model_copy(update={"batch_size": 1})
    )
    assert len(small.reserve_batch()) == 1
    assert len(small.reserve_batch()) == 1
    assert small.reserve_batch() == []


@pytest.mark.parametrize("operation", ["claim", "complete", "generation", "takeover"])
def test_uncommitted_job_changes_fence_rearming(reconciliation_harness, operation):
    """A second connection must skip the locked job, then reject stale ownership."""
    engine, sessions, _, service, create = reconciliation_harness
    job = create()
    claim = service.reserve_batch()[0]
    workers = WorkerJobService(sessions)
    owned = (
        workers.claim_event(claim.envelope, "worker", 60)
        if operation == "complete"
        else None
    )
    if operation == "takeover":
        with engine.begin() as c:
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
            )
    gate = GatedSessions(sessions)

    def change_generation():
        with gate.begin() as s:
            s.execute(
                update(EvaluationJob)
                .where(EvaluationJob.id == job.job_id)
                .values(delivery_generation=2)
            )

    actions = {
        "claim": lambda: WorkerJobService(gate).claim_event(
            claim.envelope, "worker", 60
        ),
        "complete": lambda: WorkerJobService(gate).complete(
            owned, ResultData(metadata=job.evaluator_config)
        ),
        "generation": change_generation,
        "takeover": ReconciliationService(gate, service.settings).reserve_batch,
    }
    with paused_operation(gate, actions[operation]):
        assert not service.rearm(claim)
    assert not service.rearm(claim)
    stored_job, stored_event = rows(engine, job.job_id)
    assert stored_event.redelivery_count == 0
    assert stored_event.published_at is not None
    assert stored_job.attempt_count == (1 if operation in {"claim", "complete"} else 0)
    assert engine.pool.checkedout() == 0


def test_locked_outbox_is_skipped_after_job_lock(reconciliation_harness):
    """An event lock cannot make reconciliation wait or invert locks."""
    engine, _, _, service, create = reconciliation_harness
    job = create()
    with engine.begin() as c:
        c.execute(
            select(EvaluationOutbox.id)
            .where(EvaluationOutbox.job_id == job.job_id)
            .with_for_update()
        ).one()
        assert service.reserve_batch() == []
    assert len(service.reserve_batch()) == 1


@pytest.mark.parametrize("fault", ["injected", "constraint"])
def test_later_batch_failure_rolls_back_earlier_reservation(
    reconciliation_harness, fault
):
    """Fail after the second real write; the first reservation must also disappear."""
    from sqlalchemy.exc import IntegrityError

    from tests.integration.test_recovery import snapshot

    engine, _, _, service, create = reconciliation_harness
    create()
    create()
    before = snapshot(engine)
    writes = []

    def after_write(conn, cursor, statement, parameters, context, many):
        if not statement.startswith("UPDATE evaluation_outbox"):
            return
        writes.append(True)
        if len(writes) != 2:
            return
        # The first reservation really exists within this still-open transaction.
        assert (
            conn.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.dispatch_token.is_not(None))
            )
            == 2
        )
        if fault == "injected":
            raise OperationalError("test failure after second write", {}, Exception())
        # A genuine PostgreSQL CHECK violation, not a mocked IntegrityError.
        conn.execute(update(EvaluationOutbox).values(reconciliation_failures=-1))

    event.listen(engine, "after_cursor_execute", after_write)
    try:
        expected = OperationalError if fault == "injected" else IntegrityError
        with pytest.raises(expected) as caught:
            service.reserve_batch()
        if fault == "constraint":
            assert caught.value.orig.sqlstate == "23514"
            assert (
                caught.value.orig.diag.constraint_name
                == "ck_evaluation_outbox_reconciliation_failures"
            )
    finally:
        event.remove(engine, "after_cursor_execute", after_write)
    assert len(writes) == 2
    assert snapshot(engine) == before
    assert engine.pool.checkedout() == 0


def test_rearm_holds_job_before_event_and_serializes_worker_claim(
    reconciliation_harness,
):
    from concurrent.futures import ThreadPoolExecutor

    from tests.integration.test_recovery import wait_for_blocker

    engine, sessions, _, service, create = reconciliation_harness
    job = create()
    claim = service.reserve_batch()[0]
    gate = GatedSessions(sessions)
    first = ReconciliationService(gate, service.settings)
    worker_gate = GatedSessions(sessions, hold=False)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with paused_operation(gate, lambda: first.rearm(claim)):
            # Dispatcher cannot take ownership of an uncommitted rearm.
            with sessions.begin() as s:
                assert outbox.claim_due(s, "dispatcher", 10, 30) == []
            worker = pool.submit(
                WorkerJobService(worker_gate).claim_event,
                claim.envelope,
                "worker",
                60,
            )
            # Observe the server's actual lock wait, not elapsed wall-clock time.
            from threading import Event
            from time import monotonic

            deadline = monotonic() + 2
            while worker_gate.pid is None and monotonic() < deadline:
                Event().wait(0.001)
            assert worker_gate.pid is not None
            wait_for_blocker(engine, worker_gate.pid, gate.pid)
        owned = worker.result(timeout=5)
    assert owned.job.job_id == job.job_id
    stored_job, stored_event = rows(engine, job.job_id)
    assert stored_job.status == "processing" and stored_job.attempt_count == 1
    assert stored_event.redelivery_count == 1
    assert stored_event.dispatch_token is None
    assert not service.rearm(claim)

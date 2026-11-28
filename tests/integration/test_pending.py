"""PostgreSQL + isolated Redis PEL tests; never enabled implicitly."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import Mock
from uuid import uuid4

import pytest
from redis.exceptions import TimeoutError
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import (
    EvaluationAttempt,
    EvaluationJob,
    EvaluationOutbox,
    EvaluationResult,
)
from llm_eval.db.session import build_session_factory
from llm_eval.dispatch.publisher import (
    RedisSettings,
    RedisStreamPublisher,
    build_redis_client,
)
from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
from llm_eval.persistence import outbox
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import EvaluatorSpec, FailureReason, JobService
from llm_eval.services.recovery import RecoveryService
from llm_eval.services.worker_jobs import WorkerJobService
from llm_eval.worker.consumer import RedisStreamConsumer, WorkerSettings
from llm_eval.worker.pending import PendingRecovery, PendingSettings
from llm_eval.worker.service import JaccardWorker, WorkerDatabaseError

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_PENDING_INTEGRATION") != "1",
        reason="Pending recovery requires opt-in and isolated PostgreSQL/Redis",
    ),
]


@pytest.fixture
def pending_harness(database, monkeypatch):
    from llm_eval.evaluation import semantic

    def forbidden(*args, **kwargs):
        pytest.fail("Semantic inference/download is outside this milestone")

    monkeypatch.setattr(semantic, "get_model", forbidden)
    monkeypatch.setattr(semantic, "_load_model", forbidden)
    password = os.environ.get("LLM_EVAL_REDIS_INTEGRATION_PASSWORD")
    if not password:
        pytest.skip("Isolated Redis test credentials not provided")
    engine, _ = database
    sessions = build_session_factory(engine)
    stream = f"llm-eval:test:pending:{uuid4()}"
    publisher = RedisStreamPublisher(
        RedisSettings(port=56380, password=password), stream
    )
    group = f"pending-{uuid4()}"
    original = RedisStreamConsumer(
        publisher.client,
        WorkerSettings(worker_id="original", stream=stream, group=group, block_ms=1),
    )
    rescue = RedisStreamConsumer(
        publisher.client,
        WorkerSettings(worker_id="rescue", stream=stream, group=group, block_ms=1),
    )
    jobs = JobService(sessions)
    executions = WorkerJobService(sessions)
    old_worker = JaccardWorker(original, executions)
    new_worker = JaccardWorker(rescue, executions)
    clock = Mock(return_value=0.0)
    pending = PendingRecovery(new_worker, clock=clock)
    dispatcher = OutboxDispatcher(
        sessions, publisher, DispatcherSettings(dispatcher_id="pending-test")
    )
    keys = []
    owned = False

    def create():
        key = f"pending-test-{uuid4()}"
        keys.append(key)
        return jobs.create(
            EvaluationRequest(
                prompt="red blue", response="blue green", metrics=["relevance"]
            ),
            EvaluatorSpec(
                evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
            ),
            key,
        )

    def age(message_id):
        # Explicit test-only IDLE assignment, no timing sleeps.
        publisher.client.xclaim(stream, group, "original", 0, [message_id], idle=60001)

    try:
        assert publisher.client.ping() and not publisher.client.exists(stream)
        owned = True
        original.ensure_group()
        yield (
            engine,
            sessions,
            jobs,
            executions,
            old_worker,
            new_worker,
            pending,
            publisher,
            dispatcher,
            create,
            age,
            clock,
        )
    finally:
        try:
            if owned:
                publisher.client.delete(stream)
                assert not publisher.client.exists(stream)
        finally:
            publisher.close()
            if keys:
                with engine.begin() as connection:
                    connection.execute(
                        delete(EvaluationJob).where(
                            EvaluationJob.idempotency_key.in_(keys)
                        )
                    )


def pel(publisher, worker):
    return publisher.client.xpending(publisher.stream, worker.consumer.settings.group)[
        "pending"
    ]


def test_pending_queued_job_completes_outside_database_transactions(
    pending_harness, monkeypatch
):
    engine, _, jobs, _, old, new, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    item = create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    age(message.message_id)
    for name in ("xclaim", "xack"):
        method = getattr(publisher.client, name)

        def transport(*args, _method=method, **kwargs):
            assert engine.pool.checkedout() == 0
            return _method(*args, **kwargs)

        monkeypatch.setattr(publisher.client, name, transport)
    evaluate = new.engine.evaluate

    def scoring(request):
        assert engine.pool.checkedout() == 0
        with engine.begin() as connection:
            connection.execute(
                select(EvaluationJob.id)
                .where(EvaluationJob.id == item.job_id)
                .with_for_update(nowait=True)
            ).scalar_one()
        return evaluate(request)

    monkeypatch.setattr(new.engine, "evaluate", scoring)
    assert pending.recover_once().outcomes[0].acknowledged
    assert jobs.get_result(item.job_id).relevance_score == pytest.approx(1 / 3)
    assert pel(publisher, old) == 0


def test_completed_job_lost_ack_is_reconciled_without_inference(
    pending_harness, monkeypatch
):
    _, _, jobs, _, old, new, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    item = create()
    dispatcher.dispatch_once()
    acknowledge = publisher.client.xack
    monkeypatch.setattr(publisher.client, "xack", Mock(side_effect=TimeoutError()))
    assert old.run_once().outcome == "acknowledgement_failed"
    assert jobs.get_result(item.job_id).status == "completed"
    monkeypatch.setattr(publisher.client, "xack", acknowledge)
    age(publisher.client.xrange(publisher.stream)[0][0])
    monkeypatch.setattr(
        new.engine, "evaluate", Mock(side_effect=AssertionError("reevaluation"))
    )
    outcome = pending.recover_once().outcomes[0]
    assert outcome.outcome == "terminal" and outcome.acknowledged
    assert pel(publisher, old) == 0


def test_valid_active_lease_does_not_change_redis_owner(pending_harness, monkeypatch):
    _, _, _, executions, old, _, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    claim = executions.claim_event(message.envelope(), "original", 60)
    age(message.message_id)
    reclaim = Mock(wraps=publisher.client.xclaim)
    monkeypatch.setattr(publisher.client, "xclaim", reclaim)
    assert pending.recover_once().outcomes[0].outcome == "active"
    reclaim.assert_not_called()
    rows = publisher.client.xpending_range(
        publisher.stream, old.consumer.settings.group, "-", "+", 10
    )
    assert rows[0]["consumer"] == "original"
    assert executions.heartbeat(claim) is not None


def test_old_generation_acknowledged_after_postgres_retry(pending_harness):
    (
        engine,
        sessions,
        jobs,
        executions,
        old,
        new,
        pending,
        publisher,
        dispatcher,
        create,
        age,
        _,
    ) = pending_harness
    item = create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    executions.claim_event(message.envelope(), "original", 60)
    with engine.begin() as connection:
        connection.execute(
            update(EvaluationJob)
            .where(EvaluationJob.id == item.job_id)
            .values(lease_expires_at=EvaluationJob.started_at)
        )
    RecoveryService(sessions, jitter=lambda a, b: 0).recover_once()
    age(message.message_id)
    report = pending.recover_once().outcomes[0]
    assert report.outcome == "obsolete" and report.acknowledged
    assert jobs.get(item.job_id).status == "queued"
    assert jobs.get_result(item.job_id) is None
    assert dispatcher.dispatch_once().published == 1
    assert new.run_once().acknowledged
    assert jobs.get_result(item.job_id).relevance_score == pytest.approx(1 / 3)
    assert pel(publisher, old) == 0


def test_malformed_entry_remains_pending_without_tight_loop(pending_harness):
    _, _, _, _, old, _, pending, publisher, _, _, age, _ = pending_harness
    publisher.client.xadd(publisher.stream, {"invalid": "payload"})
    message = old.consumer.read_one()
    age(message.message_id)
    assert pending.recover_once().outcomes[0].outcome == "invalid_message"
    assert pending.recover_once().state == "cooldown"
    assert pel(publisher, old) == 1


def test_database_outage_does_not_ack_or_reassign(pending_harness, monkeypatch):
    _, _, _, executions, old, _, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    age(message.message_id)
    monkeypatch.setattr(
        executions,
        "pending_disposition",
        Mock(side_effect=OperationalError("injected", {}, Exception())),
    )
    with pytest.raises(WorkerDatabaseError):
        pending.recover_once()
    assert pel(publisher, old) == 1
    assert (
        publisher.client.xpending_range(
            publisher.stream, old.consumer.settings.group, "-", "+", 1
        )[0]["consumer"]
        == "original"
    )


def test_duplicate_pending_deliveries_create_one_result(pending_harness):
    engine, _, _, _, old, _, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    item = create()
    dispatcher.dispatch_once()
    fields = publisher.client.xrange(publisher.stream)[0][1]
    publisher.client.xadd(publisher.stream, fields)
    for _ in range(2):
        age(old.consumer.read_one().message_id)
    reports = pending.recover_once().outcomes
    assert [r.outcome for r in reports] == ["completed", "terminal"]
    assert all(r.acknowledged for r in reports)
    with engine.connect() as connection:
        for model in (EvaluationAttempt, EvaluationResult):
            assert (
                connection.scalar(
                    select(func.count())
                    .select_from(model)
                    .where(model.job_id == item.job_id)
                )
                == 1
            )


def test_reclaimed_ack_failure_keeps_result_and_can_reconcile(
    pending_harness, monkeypatch
):
    _, _, jobs, _, old, new, pending, publisher, dispatcher, create, age, clock = (
        pending_harness
    )
    item = create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    age(message.message_id)
    ack = publisher.client.xack
    monkeypatch.setattr(publisher.client, "xack", Mock(side_effect=TimeoutError()))
    assert pending.recover_once().outcomes[0].outcome == "acknowledgement_failed"
    assert jobs.get_result(item.job_id).status == "completed"
    monkeypatch.setattr(publisher.client, "xack", ack)
    monkeypatch.setattr(
        new.engine, "evaluate", Mock(side_effect=AssertionError("reevaluation"))
    )
    age(message.message_id)
    clock.return_value = 5
    assert pending.recover_once().outcomes == ()  # Finish this cursor pass.
    clock.return_value = 10
    assert pending.recover_once().outcomes[0].acknowledged


def test_deleted_stream_entry_is_reported_without_fabricating_payload(pending_harness):
    _, _, jobs, _, old, _, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    item = create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    age(message.message_id)
    publisher.client.xdel(publisher.stream, message.message_id)
    assert pending.recover_once().outcomes[0].outcome == "missing_entry"
    assert jobs.get(item.job_id).status == "queued"
    assert pel(publisher, old) == 1


def test_unconfirmed_publication_can_complete_then_duplicate_is_safe(
    pending_harness, monkeypatch
):
    engine, _, jobs, _, old, new, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    item = create()
    mark = outbox.mark_published
    monkeypatch.setattr(
        outbox,
        "mark_published",
        Mock(
            side_effect=OperationalError(
                "injected confirmation failure", {}, Exception()
            )
        ),
    )
    with pytest.raises(OperationalError):
        dispatcher.dispatch_once()
    monkeypatch.setattr(outbox, "mark_published", mark)
    age(old.consumer.read_one().message_id)
    assert pending.recover_once().outcomes[0].acknowledged
    assert jobs.get_result(item.job_id).status == "completed"
    with engine.begin() as connection:
        connection.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == item.job_id)
            .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
        )
    assert dispatcher.dispatch_once().published == 1
    monkeypatch.setattr(
        new.engine, "evaluate", Mock(side_effect=AssertionError("duplicate inference"))
    )
    assert new.run_once().outcome == "terminal"


def test_failed_job_pending_entry_is_acknowledged_without_result(
    pending_harness, monkeypatch
):
    (
        engine,
        _,
        jobs,
        executions,
        old,
        new,
        pending,
        publisher,
        dispatcher,
        create,
        age,
        _,
    ) = pending_harness
    item = create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    owner = executions.claim_event(message.envelope(), "original", 60)
    executions.fail(owner, FailureReason.EVALUATION_FAILED)
    age(message.message_id)
    monkeypatch.setattr(
        new.engine, "evaluate", Mock(side_effect=AssertionError("failed job inference"))
    )
    report = pending.recover_once().outcomes[0]
    assert report.outcome == "terminal" and report.acknowledged
    assert jobs.get(item.job_id).status == "failed"
    assert jobs.get_result(item.job_id) is None and pel(publisher, old) == 0
    with engine.connect() as connection:
        assert (
            connection.scalar(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == item.job_id)
            )
            == 0
        )


def test_batch_cursor_advances_past_malformed_entry_and_wraps(pending_harness):
    _, _, jobs, _, old, new, _, publisher, dispatcher, create, age, clock = (
        pending_harness
    )
    publisher.client.xadd(publisher.stream, {"bad": "payload"})
    malformed = old.consumer.read_one()
    age(malformed.message_id)
    items = [create(), create()]
    dispatcher.dispatch_once()
    messages = [old.consumer.read_one(), old.consumer.read_one()]
    for message in messages:
        age(message.message_id)
    recovery = PendingRecovery(new, PendingSettings(batch_size=1), clock=clock)
    assert recovery.recover_once().outcomes[0].outcome == "invalid_message"
    for moment, message in zip((5, 10), messages):
        clock.return_value = moment
        report = recovery.recover_once().outcomes
        assert len(report) == 1 and report[0].message_id == message.message_id
        assert report[0].acknowledged
    clock.return_value = 15
    assert recovery.recover_once().outcomes == ()
    clock.return_value = 20
    report = recovery.recover_once().outcomes
    assert report[0].message_id == malformed.message_id
    assert report[0].outcome == "invalid_message" and pel(publisher, old) == 1
    assert all(jobs.get(item.job_id).status == "completed" for item in items)


def test_competing_reclaimers_overlap_before_xclaim(pending_harness, monkeypatch):
    engine, sessions, _, _, old, new, first, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    item = create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    age(message.message_id)
    other_client = build_redis_client(
        RedisSettings(
            port=56380, password=os.environ["LLM_EVAL_REDIS_INTEGRATION_PASSWORD"]
        )
    )
    other_consumer = RedisStreamConsumer(
        other_client,
        WorkerSettings(
            worker_id="other-rescue",
            stream=publisher.stream,
            group=old.consumer.settings.group,
            block_ms=1,
        ),
    )
    other_worker = JaccardWorker(other_consumer, WorkerJobService(sessions))
    second = PendingRecovery(other_worker)
    barrier = Barrier(2)
    calls = []
    # Both prechecks must have returned ready before either reclaim reaches Redis.
    for consumer in (new.consumer, other_consumer):
        original = consumer.reclaim

        def reclaim(*args, _original=original, **kwargs):
            barrier.wait(timeout=5)
            return _original(*args, **kwargs)

        monkeypatch.setattr(consumer, "reclaim", reclaim)
    for worker in (new, other_worker):
        score = worker.engine.evaluate

        def evaluate(request, _score=score):
            calls.append("scored")
            return _score(request)

        monkeypatch.setattr(worker.engine, "evaluate", evaluate)
    try:
        assert publisher.client.client_id() != other_client.client_id()
        with ThreadPoolExecutor(max_workers=2) as pool:
            a, b = pool.submit(first.recover_once), pool.submit(second.recover_once)
            outcomes = a.result(timeout=10).outcomes + b.result(timeout=10).outcomes
        assert sorted(r.outcome for r in outcomes) == ["claim_raced", "completed"]
        assert sum(r.acknowledged for r in outcomes) == 1
        assert calls == ["scored"] and pel(publisher, old) == 0
        with engine.connect() as connection:
            for model in (EvaluationAttempt, EvaluationResult):
                assert (
                    connection.scalar(
                        select(func.count())
                        .select_from(model)
                        .where(model.job_id == item.job_id)
                    )
                    == 1
                )
    finally:
        other_client.close()


def test_postgres_claim_between_precheck_and_reclaim_is_fenced(
    pending_harness, monkeypatch
):
    (
        engine,
        _,
        jobs,
        executions,
        old,
        new,
        pending,
        publisher,
        dispatcher,
        create,
        age,
        clock,
    ) = pending_harness
    item = create()
    dispatcher.dispatch_once()
    message = old.consumer.read_one()
    age(message.message_id)
    reclaim = new.consumer.reclaim
    owners = []

    def race(*args, **kwargs):
        assert engine.pool.checkedout() == 0
        owners.append(executions.claim_event(message.envelope(), "racing-owner", 60))
        assert engine.pool.checkedout() == 0
        return reclaim(*args, **kwargs)

    wrapped = Mock(side_effect=race)
    monkeypatch.setattr(new.consumer, "reclaim", wrapped)
    monkeypatch.setattr(
        new.engine,
        "evaluate",
        Mock(side_effect=AssertionError("unauthorized evaluation")),
    )
    report = pending.recover_once().outcomes[0]
    assert report.outcome == "busy" and not report.acknowledged
    assert jobs.get(item.job_id).status == "processing" and pel(publisher, old) == 1
    clock.return_value = 5
    assert pending.recover_once().outcomes == ()
    # XCLAIM resets Redis idle independently of the controller's mocked clock.
    # Age this test-owned entry without changing its current Redis owner.
    publisher.client.xclaim(
        publisher.stream,
        new.consumer.settings.group,
        new.consumer.settings.worker_id,
        0,
        [message.message_id],
        idle=60001,
    )
    clock.return_value = 10
    assert pending.recover_once().outcomes[0].outcome == "active"
    wrapped.assert_called_once()
    assert executions.heartbeat(owners[0]) is not None

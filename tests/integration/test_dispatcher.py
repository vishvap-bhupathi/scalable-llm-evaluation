"""PostgreSQL + isolated Redis tests; explicitly gated, never auto-enabled."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy import delete, func, select, update

from llm_eval.db.models import EvaluationJob, EvaluationOutbox
from llm_eval.db.session import build_session_factory
from llm_eval.dispatch.publisher import (
    PublicationError,
    RedisSettings,
    RedisStreamPublisher,
)
from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
from llm_eval.persistence import outbox
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import EvaluatorSpec, JobService

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_DISPATCHER_INTEGRATION") != "1",
        reason="Dispatcher integration requires separate explicit approval and opt-in",
    ),
]


@pytest.fixture
def dispatch_harness(database, monkeypatch):
    password = os.environ.get("LLM_EVAL_REDIS_INTEGRATION_PASSWORD")
    if not password:
        pytest.skip("Isolated Redis test password not supplied")
    engine, _ = database
    sessions = build_session_factory(engine)
    stream = f"llm-eval:test:dispatcher:{uuid4()}"
    publisher = RedisStreamPublisher(
        RedisSettings(port=56380, password=password), stream
    )
    keys = []
    owns_stream = False
    service = JobService(sessions)
    monkeypatch.setattr(
        "llm_eval.dispatch.service.random.uniform", lambda low, high: 0.0
    )

    def create(key=None):
        key = key or f"dispatcher-test-{uuid4()}"
        keys.append(key)
        return service.create(
            EvaluationRequest(prompt="q", response="a", metrics=["relevance"]),
            EvaluatorSpec(
                evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
            ),
            key,
        )

    try:
        assert publisher.client.ping()
        assert publisher.client.exists(stream) == 0
        owns_stream = True
        yield engine, sessions, publisher, create
    finally:
        # No FLUSH commands: delete only this fixture's fresh stream and job keys.
        try:
            if owns_stream:
                publisher.client.delete(stream)
                assert publisher.client.exists(stream) == 0
        finally:
            publisher.close()
            if keys:
                with engine.begin() as connection:
                    connection.execute(
                        delete(EvaluationJob).where(
                            EvaluationJob.idempotency_key.in_(keys)
                        )
                    )


def dispatcher(sessions, publisher, name="test-dispatcher"):
    return OutboxDispatcher(sessions, publisher, DispatcherSettings(dispatcher_id=name))


def event_for(engine, job_id):
    with engine.connect() as connection:
        return (
            connection.execute(
                select(EvaluationOutbox.__table__).where(
                    EvaluationOutbox.job_id == job_id
                )
            )
            .mappings()
            .one()
        )


def test_successful_xadd_and_conditional_database_record(dispatch_harness, monkeypatch):
    engine, sessions, publisher, create = dispatch_harness
    key = f"dispatcher-test-{uuid4()}"
    job = create(key)
    assert create(key).job_id == job.job_id
    with engine.connect() as connection:
        assert (
            connection.execute(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
            ).scalar_one()
            == 1
        )
    original = publisher.publish

    def publish_without_checkout(envelope):
        assert engine.pool.checkedout() == 0
        # A second transaction can acquire the event lock immediately.
        with engine.begin() as connection:
            connection.execute(
                select(EvaluationOutbox.id)
                .where(EvaluationOutbox.id == envelope.event_id)
                .with_for_update(nowait=True)
            ).scalar_one()
        assert engine.pool.checkedout() == 0
        return original(envelope)

    monkeypatch.setattr(publisher, "publish", publish_without_checkout)
    report = dispatcher(sessions, publisher).dispatch_once()
    assert report.published == 1
    event = event_for(engine, job.job_id)
    assert event["published_at"] is not None and event["dispatch_token"] is None
    messages = publisher.client.xrange(publisher.stream)
    assert len(messages) == 1
    assert messages[0][1] == {
        "event_id": str(event["id"]),
        "job_id": str(job.job_id),
        "delivery_generation": "1",
        "schema_version": "1",
    }
    assert dispatcher(sessions, publisher).dispatch_once().claimed == 0
    assert publisher.client.xlen(publisher.stream) == 1


def test_concurrent_claims_are_disjoint(dispatch_harness):
    _, sessions, _, create = dispatch_harness
    for _ in range(4):
        create()
    barrier = Barrier(2)
    claimed_barrier = Barrier(2)

    def take(name):
        barrier.wait(timeout=10)
        with sessions.begin() as session:
            claimed = outbox.claim_due(session, name, 2, 30)
            # Both transactions remain open until both have claimed rows.
            claimed_barrier.wait(timeout=10)
            return claimed

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(take, name) for name in ("dispatcher-a", "dispatcher-b")]
        claims = [f.result(timeout=20) for f in futures]
    sets = [{claim.envelope.event_id for claim in group} for group in claims]
    assert len(sets[0]) == len(sets[1]) == 2
    assert sets[0].isdisjoint(sets[1])


def test_redis_failure_records_retry_without_publication(dispatch_harness, monkeypatch):
    engine, sessions, publisher, create = dispatch_harness
    job = create()

    def fail(*args, **kwargs):
        raise RedisTimeoutError("private timeout details")

    monkeypatch.setattr(publisher.client, "xadd", fail)
    monkeypatch.setattr(
        "llm_eval.dispatch.service.random.uniform", lambda low, high: high
    )
    assert dispatcher(sessions, publisher).dispatch_once().deferred == 1
    event = event_for(engine, job.job_id)
    assert event["published_at"] is None and event["dispatch_token"] is None
    assert event["last_error_code"] == "redis_publication_failed"
    assert event["publication_attempts"] == 1
    with engine.connect() as connection:
        delay = connection.execute(
            select(
                func.extract(
                    "epoch", EvaluationOutbox.available_at - func.clock_timestamp()
                )
            ).where(EvaluationOutbox.id == event["id"])
        ).scalar_one()
    assert 0 < delay <= 2
    assert dispatcher(sessions, publisher).dispatch_once().claimed == 0
    assert publisher.client.xlen(publisher.stream) == 0


def test_uncertain_acceptance_can_duplicate_same_event(dispatch_harness, monkeypatch):
    engine, sessions, publisher, create = dispatch_harness
    job = create()
    original = publisher.publish

    def accept_then_lose_response(envelope):
        original(envelope)
        raise PublicationError("response lost")

    monkeypatch.setattr(publisher, "publish", accept_then_lose_response)
    assert dispatcher(sessions, publisher).dispatch_once().deferred == 1
    monkeypatch.setattr(publisher, "publish", original)
    assert dispatcher(sessions, publisher).dispatch_once().published == 1
    messages = publisher.client.xrange(publisher.stream)
    assert len(messages) == 2 and messages[0][1] == messages[1][1]
    event = event_for(engine, job.job_id)
    assert event["published_at"] is not None and event["publication_attempts"] == 2


def test_expired_lease_reclaims_with_new_token(dispatch_harness):
    engine, sessions, _, create = dispatch_harness
    job = create()
    with sessions.begin() as session:
        old = outbox.claim_due(session, "old-dispatcher", 1, 30)[0]
    with engine.begin() as connection:
        connection.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == job.job_id)
            .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
        )
    with sessions.begin() as session:
        new = outbox.claim_due(session, "new-dispatcher", 1, 30)[0]
    assert old.envelope == new.envelope and old.token != new.token
    with sessions.begin() as session:
        assert outbox.mark_published(session, old, "123-0") is False
        assert outbox.defer_publication(session, old, 1) is False
        assert outbox.refresh_lease(session, old, 30) is False
    current = event_for(engine, job.job_id)
    assert current["dispatch_token"] == new.token
    assert current["dispatcher_id"] == new.dispatcher_id
    assert current["published_at"] is None


def test_database_failure_after_xadd_leaves_event_recoverable(
    dispatch_harness, monkeypatch
):
    engine, sessions, publisher, create = dispatch_harness
    job = create()
    original = outbox.mark_published

    def fail(*args):
        raise RuntimeError("injected database failure")

    monkeypatch.setattr(outbox, "mark_published", fail)
    with pytest.raises(RuntimeError):
        dispatcher(sessions, publisher).dispatch_once()
    assert event_for(engine, job.job_id)["published_at"] is None
    with engine.begin() as connection:
        connection.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == job.job_id)
            .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
        )
    monkeypatch.setattr(outbox, "mark_published", original)
    assert dispatcher(sessions, publisher).dispatch_once().published == 1
    messages = publisher.client.xrange(publisher.stream)
    assert len(messages) == 2 and messages[0][1] == messages[1][1]


def test_actual_id_is_persisted_and_confirmed_events_are_not_republished(
    dispatch_harness,
):
    engine, sessions, publisher, create = dispatch_harness
    dispatch = dispatcher(sessions, publisher)
    job = create()
    assert dispatch.dispatch_once().published == 1
    messages = publisher.client.xrange(publisher.stream)
    assert len(messages) == 1
    with engine.connect() as c:
        stored = c.execute(
            select(EvaluationOutbox).where(EvaluationOutbox.job_id == job.job_id)
        ).one()
        assert stored.redis_message_id == messages[0][0]
        assert stored.published_at is not None and stored.dispatch_token is None
        assert stored.delivery_generation == 1
    assert dispatch.dispatch_once().published == 0
    assert publisher.client.xlen(publisher.stream) == 1


@pytest.mark.parametrize("ownership", ["stale_token", "expired_lease"])
def test_late_confirmation_cannot_replace_recorded_id(dispatch_harness, ownership):
    from dataclasses import replace

    engine, sessions, publisher, create = dispatch_harness
    job = create()
    with sessions.begin() as s:
        old = outbox.claim_due(s, "old", 1, 30)[0]
    first_id = publisher.publish(old.envelope)
    with engine.begin() as c:
        c.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == job.job_id)
            .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
        )
    if ownership == "expired_lease":
        with sessions.begin() as s:
            assert not outbox.mark_published(s, old, first_id)
    with sessions.begin() as s:
        newer = outbox.claim_due(s, "new", 1, 30)[0]
    second_id = publisher.publish(newer.envelope)
    with sessions.begin() as s:
        assert outbox.mark_published(s, newer, second_id)
    before = event_for(engine, job.job_id)
    with sessions.begin() as s:
        assert not outbox.mark_published(s, old, first_id)
        assert not outbox.mark_published(s, replace(newer, token=uuid4()), first_id)
    assert event_for(engine, job.job_id) == before
    assert before["redis_message_id"] == second_id
    assert before["delivery_generation"] == 1


def test_confirm_update_failure_rolls_back_id_and_timestamp(dispatch_harness):
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError

    engine, sessions, publisher, create = dispatch_harness
    job = create()

    def fail(conn, cursor, statement, parameters, context, many):
        if (
            statement.startswith("UPDATE evaluation_outbox")
            and "redis_message_id" in statement
        ):
            raise OperationalError("test-only confirmation fault", {}, Exception())

    event.listen(engine, "after_cursor_execute", fail)
    try:
        with pytest.raises(OperationalError):
            dispatcher(sessions, publisher).dispatch_once()
    finally:
        event.remove(engine, "after_cursor_execute", fail)
    stored = event_for(engine, job.job_id)
    assert stored["published_at"] is None and stored["redis_message_id"] is None
    assert stored["dispatch_token"] is not None
    assert publisher.client.xlen(publisher.stream) == 1
    assert engine.pool.checkedout() == 0


def test_legacy_null_id_publication_remains_unchanged(dispatch_harness):
    engine, sessions, publisher, create = dispatch_harness
    job = create()
    with engine.begin() as c:
        c.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == job.job_id)
            .values(published_at=func.clock_timestamp(), redis_message_id=None)
        )
    before = event_for(engine, job.job_id)
    assert dispatcher(sessions, publisher).dispatch_once().claimed == 0
    assert event_for(engine, job.job_id) == before
    assert publisher.client.xlen(publisher.stream) == 0


@pytest.mark.parametrize("response_kind", ["string", "bytes", "malformed"])
def test_real_xadd_response_normalization_and_uncertainty(
    dispatch_harness, monkeypatch, response_kind
):
    engine, sessions, publisher, create = dispatch_harness
    job = create()
    original = publisher.client.xadd
    accepted = []

    def response(*args, **kwargs):
        message_id = original(*args, **kwargs)
        accepted.append(message_id)
        if response_kind == "bytes":
            return message_id.encode("ascii")
        return "malformed" if response_kind == "malformed" else message_id

    monkeypatch.setattr(publisher.client, "xadd", response)
    report = dispatcher(sessions, publisher).dispatch_once()
    assert len(accepted) == 1 and publisher.client.xlen(publisher.stream) == 1
    stored = event_for(engine, job.job_id)
    if response_kind == "malformed":
        assert report.deferred == 1 and report.published == 0
        assert stored["redis_message_id"] is None and stored["published_at"] is None
    else:
        assert report.published == 1
        assert stored["redis_message_id"] == accepted[0]
        assert stored["published_at"] is not None


def test_acceptance_then_competing_dispatcher_ownership(dispatch_harness, monkeypatch):
    from threading import Event

    from llm_eval.db.models import EvaluationAttempt

    engine, sessions, publisher, create = dispatch_harness
    job = create()
    accepted, resume = Event(), Event()
    original = publisher.publish
    ids = []

    def pause_first(envelope):
        message_id = original(envelope)
        ids.append(message_id)
        if len(ids) == 1:
            assert engine.pool.checkedout() == 0
            accepted.set()
            assert resume.wait(timeout=5)
        return message_id

    monkeypatch.setattr(publisher, "publish", pause_first)
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(dispatcher(sessions, publisher, "old").dispatch_once)
        try:
            assert accepted.wait(timeout=5)
            with engine.begin() as c:
                c.execute(
                    update(EvaluationOutbox)
                    .where(EvaluationOutbox.job_id == job.job_id)
                    .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
                )
            assert dispatcher(sessions, publisher, "new").dispatch_once().published == 1
            winner = event_for(engine, job.job_id)
        finally:
            resume.set()
        assert first.result(timeout=5).lost_claims == 1
    assert len(ids) == 2 and ids[0] != ids[1]
    assert event_for(engine, job.job_id) == winner
    assert winner["redis_message_id"] == ids[1] and winner["delivery_generation"] == 1
    with engine.connect() as c:
        assert c.scalar(select(func.count()).select_from(EvaluationAttempt)) == 0
        assert (
            c.scalar(
                select(EvaluationJob.attempt_count).where(
                    EvaluationJob.id == job.job_id
                )
            )
            == 0
        )

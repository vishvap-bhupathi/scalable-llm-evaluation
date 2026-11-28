"""Dispatcher unit tests never connect to PostgreSQL or Redis."""

from contextlib import contextmanager
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from redis.exceptions import ConnectionError, ResponseError, TimeoutError
from sqlalchemy.dialects import postgresql

from llm_eval.db.models import EvaluationOutbox
from llm_eval.dispatch.contracts import ClaimedEvent, EventEnvelope
from llm_eval.dispatch.publisher import (
    PublicationError,
    RedisSettings,
    RedisStreamPublisher,
)
from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher, retry_delay
from llm_eval.persistence import outbox


def claim(attempt=1):
    return ClaimedEvent(
        EventEnvelope(event_id=uuid4(), job_id=uuid4(), delivery_generation=1),
        uuid4(),
        "dispatcher-test",
        attempt,
    )


class Sessions:
    def __init__(self):
        self.session = Mock()
        self.active = False
        self.events = []

    @contextmanager
    def begin(self):
        self.active = True
        self.events.append("begin")
        try:
            yield self.session
        except Exception:
            self.events.append("rollback")
            raise
        else:
            self.events.append("commit")
        finally:
            self.active = False
            self.events.append("close")


@pytest.fixture
def rig(monkeypatch):
    sessions = Sessions()
    item = claim()
    repository = {}
    for name, value in [
        ("claim_due", [item]),
        ("refresh_lease", True),
        ("mark_published", True),
        ("defer_publication", True),
    ]:
        repository[name] = Mock(return_value=value)
        monkeypatch.setattr(outbox, name, repository[name])
    publisher = Mock()
    publisher.publish.return_value = "123-0"
    dispatcher = OutboxDispatcher(
        sessions, publisher, DispatcherSettings(dispatcher_id="dispatcher-test")
    )
    return dispatcher, sessions, publisher, item, repository


def test_envelope_is_identifier_only_and_frozen():
    item = claim().envelope
    fields = item.stream_fields()
    assert set(fields) == {
        "event_id",
        "job_id",
        "delivery_generation",
        "schema_version",
    }
    assert all(isinstance(value, str) for value in fields.values())
    assert fields["delivery_generation"] == fields["schema_version"] == "1"
    with pytest.raises(ValidationError):
        item.delivery_generation = 2


@pytest.mark.parametrize(
    "patch",
    [
        {"event_id": "invalid"},
        {"job_id": "invalid"},
        {"delivery_generation": 0},
        {"delivery_generation": True},
        {"delivery_generation": "1"},
        {"schema_version": 2},
        {"schema_version": True},
        {"prompt": "secret"},
        {"response": "secret"},
        {"model": "arbitrary"},
    ],
)
def test_envelope_rejects_invalid_and_sensitive_fields(patch):
    data = claim().envelope.model_dump() | patch
    with pytest.raises(ValidationError):
        EventEnvelope.model_validate(data)


def test_success_commits_claim_and_closes_before_network(rig):
    dispatcher, sessions, publisher, item, repository = rig

    def publish(envelope):
        assert envelope == item.envelope
        assert sessions.active is False
        assert sessions.events == ["begin", "commit", "close"] * 2
        repository["mark_published"].assert_not_called()
        return "123-0"

    publisher.publish.side_effect = publish
    report = dispatcher.dispatch_once()
    assert (report.claimed, report.published, report.deferred, report.lost_claims) == (
        1,
        1,
        0,
        0,
    )
    repository["claim_due"].assert_called_once_with(
        sessions.session, "dispatcher-test", 10, 30.0
    )
    repository["mark_published"].assert_called_once_with(
        sessions.session, item, "123-0"
    )
    assert sessions.events == ["begin", "commit", "close"] * 3


def test_redis_failure_defers_without_marking_published(rig):
    dispatcher, sessions, publisher, item, repository = rig
    publisher.publish.side_effect = PublicationError("safe error")
    report = dispatcher.dispatch_once()
    assert report.deferred == 1 and report.published == 0
    repository["mark_published"].assert_not_called()
    args = repository["defer_publication"].call_args.args
    assert args[:2] == (sessions.session, item)
    assert 0 <= args[2] <= 2
    assert not sessions.active


def test_expired_claim_is_not_published(rig):
    dispatcher, _, publisher, _, repository = rig
    repository["refresh_lease"].return_value = False
    report = dispatcher.dispatch_once()
    assert report.lost_claims == 1
    publisher.publish.assert_not_called()
    repository["mark_published"].assert_not_called()


@pytest.mark.parametrize("failure", [False, True])
def test_lost_token_never_records_success_or_retry(rig, failure):
    dispatcher, _, publisher, _, repository = rig
    if failure:
        publisher.publish.side_effect = PublicationError()
        repository["defer_publication"].return_value = False
    else:
        repository["mark_published"].return_value = False
    report = dispatcher.dispatch_once()
    assert report.lost_claims == 1 and report.published == report.deferred == 0


def test_database_failure_after_acceptance_leaves_recovery_to_lease(rig):
    dispatcher, sessions, publisher, _, repository = rig
    repository["mark_published"].side_effect = RuntimeError("injected database failure")
    with pytest.raises(RuntimeError):
        dispatcher.dispatch_once()
    publisher.publish.assert_called_once()
    repository["defer_publication"].assert_not_called()
    assert sessions.events[-2:] == ["rollback", "close"]


def test_uncertain_acceptance_can_publish_same_event_twice(rig):
    dispatcher, _, publisher, item, repository = rig
    published = []

    def uncertain(envelope):
        published.append(envelope.stream_fields())
        if len(published) == 1:
            raise PublicationError("acceptance response lost")
        return "124-0"

    publisher.publish.side_effect = uncertain
    assert dispatcher.dispatch_once().deferred == 1
    repository["claim_due"].return_value = [
        ClaimedEvent(item.envelope, uuid4(), item.dispatcher_id, 2)
    ]
    assert dispatcher.dispatch_once().published == 1
    assert published[0] == published[1]


def test_empty_batch_does_not_touch_redis(rig):
    dispatcher, _, publisher, _, repository = rig
    repository["claim_due"].return_value = []
    assert dispatcher.dispatch_once().claimed == 0
    publisher.publish.assert_not_called()


@pytest.mark.parametrize(
    "attempt,upper", [(1, 2), (2, 4), (3, 8), (6, 60), (10**100, 60)]
)
def test_exponential_backoff_is_capped_with_jitter(monkeypatch, attempt, upper):
    jitter = Mock(return_value=upper / 2)
    monkeypatch.setattr("llm_eval.dispatch.service.random.uniform", jitter)
    assert retry_delay(attempt, 2, 60) == upper / 2
    jitter.assert_called_once_with(0.0, upper)


@pytest.mark.parametrize(
    "patch",
    [
        {"batch_size": 0},
        {"batch_size": 101},
        {"batch_size": True},
        {"lease_seconds": 0},
        {"lease_seconds": float("inf")},
        {"dispatcher_id": " "},
        {"retry_base_seconds": -1},
    ],
)
def test_dispatcher_limits(patch):
    with pytest.raises(ValidationError):
        DispatcherSettings.model_validate({"dispatcher_id": "test"} | patch)


def test_claim_sql_is_bounded_due_ordered_and_skip_locked():
    session = Mock()
    rows = [
        EvaluationOutbox(
            id=uuid4(),
            job_id=uuid4(),
            delivery_generation=1,
            schema_version=1,
            publication_attempts=0,
        )
        for _ in range(2)
    ]
    session.scalars.return_value.all.return_value = rows
    claims = outbox.claim_due(session, "dispatcher", 2, 30)
    sql = str(session.scalars.call_args.args[0].compile(dialect=postgresql.dialect()))
    assert "FOR UPDATE SKIP LOCKED" in sql and "LIMIT" in sql
    assert "published_at IS NULL" in sql and "available_at <= clock_timestamp()" in sql
    assert "dispatch_lease_expires_at <= clock_timestamp()" in sql
    assert "ORDER BY evaluation_outbox.available_at, evaluation_outbox.id" in sql
    assert len({c.token for c in claims}) == 2
    assert all(c.publication_attempt == 1 for c in claims)
    assert all(row.dispatcher_id == "dispatcher" for row in rows)
    session.flush.assert_called_once()
    session.commit.assert_not_called()


@pytest.mark.parametrize(
    "operation", ["refresh_lease", "mark_published", "defer_publication"]
)
def test_conditional_writes_check_token_owner_expiry_and_publication(operation):
    session = Mock()
    session.execute.return_value.scalar_one_or_none.return_value = None
    item = claim()
    args = (
        (session, item, "123-0")
        if operation == "mark_published"
        else (session, item, 3)
    )
    assert getattr(outbox, operation)(*args) is False
    statement = session.execute.call_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect()))
    where = sql.split("WHERE", 1)[1]
    assert "dispatch_token =" in where and "dispatcher_id =" in where
    assert "dispatch_lease_expires_at > clock_timestamp()" in where
    assert "published_at IS NULL" in where
    if operation == "defer_publication":
        assert (
            statement.compile().params["last_error_code"] == "redis_publication_failed"
        )
    session.commit.assert_not_called()


@pytest.fixture
def publisher(monkeypatch):
    client = Mock()
    constructor = Mock(return_value=client)
    monkeypatch.setattr("llm_eval.dispatch.publisher.Redis", constructor)
    instance = RedisStreamPublisher(RedisSettings(password="private-secret"))
    return instance, client, constructor


def test_redis_client_has_timeouts_no_hidden_retries_and_no_eager_connection(publisher):
    instance, client, constructor = publisher
    kwargs = constructor.call_args.kwargs
    assert kwargs["socket_timeout"] == 3 and kwargs["socket_connect_timeout"] == 2
    assert kwargs["max_connections"] == 1
    assert kwargs["retry"].get_retries() == 0
    client.xadd.assert_not_called()
    instance.close()
    client.close.assert_called_once()


def test_publisher_sends_only_envelope_and_requires_confirmation(publisher):
    instance, client, _ = publisher
    client.xadd.return_value = "123-0"
    envelope = claim().envelope
    instance.publish(envelope)
    client.xadd.assert_called_once_with(instance.stream, envelope.stream_fields())


@pytest.mark.parametrize(
    "failure",
    [
        ConnectionError("password secret"),
        TimeoutError("private URL"),
        ResponseError("private SQL"),
    ],
)
def test_redis_errors_are_sanitized(publisher, failure):
    instance, client, _ = publisher
    client.xadd.side_effect = failure
    with pytest.raises(PublicationError) as caught:
        instance.publish(claim().envelope)
    assert str(caught.value) == "Redis acceptance was not confirmed."
    assert caught.value.__suppress_context__


@pytest.mark.parametrize("message_id", [None, "", "not-an-id", 1])
def test_invalid_acceptance_is_uncertain(publisher, message_id):
    instance, client, _ = publisher
    client.xadd.return_value = message_id
    with pytest.raises(PublicationError):
        instance.publish(claim().envelope)


@pytest.mark.parametrize(
    "value", ["1-0", b"1-0", "0-1", "18446744073709551615-18446744073709551615"]
)
def test_publisher_returns_actual_normalized_id(publisher, value):
    instance, client, _ = publisher
    client.xadd.return_value = value
    assert instance.publish(claim().envelope) == (
        value.decode("ascii") if isinstance(value, bytes) else value
    )


@pytest.mark.parametrize(
    "value",
    [
        "0-0",
        "01-0",
        "1-00",
        "１-0",
        "1-0\n",
        " 1-0",
        "1-0 ",
        "-1-0",
        "18446744073709551616-0",
        "1-18446744073709551616",
        b"\xff",
        True,
        {},
        ["1-0"],
    ],
)
def test_invalid_ids_never_confirm_acceptance(publisher, value):
    instance, client, _ = publisher
    client.xadd.return_value = value
    with pytest.raises(PublicationError, match="Redis acceptance was not confirmed"):
        instance.publish(claim().envelope)


def test_success_sql_sets_id_timestamp_and_ownership_atomically():
    session = Mock()
    session.execute.return_value.scalar_one_or_none.return_value = uuid4()
    item = claim()
    assert outbox.mark_published(session, item, "345-6")
    assert session.execute.call_count == 1
    statement = session.execute.call_args.args[0]
    compiled = statement.compile(dialect=postgresql.dialect())
    sql = str(compiled)
    assert "published_at=clock_timestamp()" in sql
    assert compiled.params["redis_message_id"] == "345-6"
    for field in ("dispatch_token", "dispatcher_id", "dispatch_lease_expires_at"):
        assert compiled.params[field] is None
    where = sql.split("WHERE", 1)[1]
    for field in (
        "id",
        "job_id",
        "delivery_generation",
        "schema_version",
        "dispatch_token",
        "dispatcher_id",
    ):
        assert f"evaluation_outbox.{field} =" in where
    assert "dispatch_lease_expires_at > clock_timestamp()" in where
    assert "published_at IS NULL" in where
    assert "attempt_count" not in sql and "state_version" not in sql
    assert "delivery_generation=" not in sql.split("WHERE", 1)[0]
    session.commit.assert_not_called()


@pytest.mark.parametrize("value", [None, "0-0", b"bad", "1-01"])
def test_invalid_persistence_id_is_rejected_before_sql(value):
    session = Mock()
    with pytest.raises(ValueError, match="Invalid Redis message ID"):
        outbox.mark_published(session, claim(), value)
    session.execute.assert_not_called()


def test_invalid_publisher_contract_is_deferred(rig):
    dispatcher, _, publisher, _, repository = rig
    publisher.publish.return_value = None
    assert dispatcher.dispatch_once().deferred == 1
    repository["mark_published"].assert_not_called()

"""Bounded worker tests with mocked Redis and database dependencies."""

from contextlib import contextmanager
from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import uuid4

import pytest
from redis.exceptions import ResponseError, TimeoutError
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import EvaluationAttempt, EvaluationJob
from llm_eval.dispatch.contracts import EventEnvelope
from llm_eval.persistence import executions
from llm_eval.persistence import jobs as repository
from llm_eval.services.jobs import (
    EvaluatorSpec,
    FailureReason,
    JobService,
    LifecycleConflict,
    ResultData,
    job_record,
)
from llm_eval.services.worker_jobs import ClaimDecision, WorkerClaim, WorkerJobService
from llm_eval.worker.consumer import (
    ConsumerError,
    RedisStreamConsumer,
    StreamMessage,
    WorkerSettings,
)
from llm_eval.worker.service import JaccardWorker, WorkerDatabaseError

SPEC = EvaluatorSpec(evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0")


def orm_job(status="processing"):
    now = datetime.now(UTC)
    return EvaluationJob(
        id=uuid4(),
        prompt="red blue",
        response="blue green",
        requested_metrics=["relevance"],
        evaluator_config=SPEC.model_dump(),
        status=status,
        state_version=1,
        attempt_count=0,
        delivery_generation=1,
        submitted_at=now,
        started_at=now if status != "queued" else None,
        finished_at=now if status in {"completed", "failed"} else None,
    )


class Sessions:
    def __init__(self):
        self.session = Mock()
        self.active = False
        self.events = []

    @contextmanager
    def begin(self):
        self.active = True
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
def rig():
    claim = WorkerClaim(job_record(orm_job()), uuid4())
    event = EventEnvelope(
        event_id=uuid4(), job_id=claim.job.job_id, delivery_generation=1
    )
    message = StreamMessage("1-0", event.stream_fields())
    consumer = Mock()
    consumer.settings = WorkerSettings(worker_id="worker-test")
    consumer.read_one.return_value = message
    consumer.acknowledge.return_value = True
    jobs = Mock()
    jobs.claim_event.return_value = claim
    return JaccardWorker(consumer, jobs), consumer, jobs, claim, event


def test_successful_jaccard_persistence_then_ack(rig):
    worker, consumer, jobs, claim, event = rig
    order = []
    jobs.complete.side_effect = lambda *args: order.append("committed")
    consumer.acknowledge.side_effect = lambda *args: order.append("ack") or True
    report = worker.run_once()
    assert report.outcome == "completed" and report.acknowledged
    assert order == ["committed", "ack"]
    jobs.claim_event.assert_called_once_with(event, "worker-test", 60.0)
    data = jobs.complete.call_args.args[1]
    assert data.relevance_score == pytest.approx(1 / 3)
    assert data.processing_latency_ms >= 0
    assert data.metadata == SPEC
    assert (
        data.faithfulness_score is data.token_usage is data.estimated_cost_usd is None
    )


def test_no_transaction_during_inference(rig):
    worker, _, jobs, claim, _ = rig
    sessions = Sessions()

    def acquire(*args):
        with sessions.begin():
            return claim

    jobs.claim_event.side_effect = acquire
    real = worker.engine.evaluate

    def evaluate(request):
        assert not sessions.active and sessions.events == ["commit", "close"]
        return real(request)

    worker.engine.evaluate = evaluate
    assert worker.run_once().acknowledged


@pytest.mark.parametrize(
    "patch",
    [
        {"event_id": "invalid"},
        {"job_id": "invalid"},
        {"delivery_generation": "0"},
        {"delivery_generation": "-1"},
        {"delivery_generation": "1.5"},
        {"schema_version": "2"},
        {"prompt": "private"},
        {"model": "path"},
    ],
)
def test_invalid_message_never_claimed_or_acknowledged(rig, patch):
    worker, consumer, jobs, _, event = rig
    consumer.read_one.return_value = StreamMessage("1-0", event.stream_fields() | patch)
    assert worker.run_once().outcome == "invalid_message"
    jobs.claim_event.assert_not_called()
    consumer.acknowledge.assert_not_called()


@pytest.mark.parametrize(
    "outcome,ack",
    [
        ("terminal", True),
        ("obsolete", True),
        ("busy", False),
        ("not_due", False),
        ("invalid_event", False),
    ],
)
def test_duplicate_and_unclaimable_deliveries(rig, outcome, ack):
    worker, consumer, jobs, _, _ = rig
    jobs.claim_event.return_value = ClaimDecision(outcome)
    worker.engine = Mock()
    report = worker.run_once()
    assert report.outcome == outcome and report.acknowledged == ack
    worker.engine.evaluate.assert_not_called()
    assert consumer.acknowledge.call_count == int(ack)


@pytest.mark.parametrize(
    "change",
    [
        {"evaluator_version": "2.0.0"},
        {"model": "unexpected"},
        {"evaluator_name": "sentence_embedding_cosine_clipped"},
        {"pricing_version": "x"},
    ],
)
def test_unsupported_snapshot_fails_without_fallback(rig, change):
    worker, _, jobs, claim, _ = rig
    claim.job.evaluator_config = EvaluatorSpec(**(SPEC.model_dump() | change))
    worker.engine = Mock()
    report = worker.run_once()
    assert report.outcome == "failed" and report.acknowledged
    jobs.fail.assert_called_once_with(claim, FailureReason.UNSUPPORTED_EVALUATOR)
    worker.engine.evaluate.assert_not_called()
    jobs.complete.assert_not_called()


def test_evaluator_error_is_sanitized_and_durably_failed(rig):
    worker, _, jobs, claim, _ = rig
    worker.engine = Mock()
    worker.engine.evaluate.side_effect = RuntimeError("private prompt")
    assert worker.run_once().outcome == "failed"
    jobs.fail.assert_called_once_with(claim, FailureReason.EVALUATION_FAILED)


def test_stale_finalization_does_not_acknowledge(rig):
    worker, consumer, jobs, _, _ = rig
    jobs.complete.side_effect = LifecycleConflict("stale token")
    assert worker.run_once().outcome == "state_conflict"
    consumer.acknowledge.assert_not_called()


def test_uncertain_database_completion_does_not_acknowledge(rig):
    worker, consumer, jobs, _, _ = rig
    jobs.complete.side_effect = OperationalError(
        "private SQL", {}, Exception("password")
    )
    with pytest.raises(WorkerDatabaseError) as caught:
        worker.run_once()
    assert str(caught.value) == "Worker database operation failed."
    consumer.acknowledge.assert_not_called()
    jobs.fail.assert_not_called()


def test_ack_failure_keeps_durable_result(rig):
    worker, consumer, jobs, _, _ = rig
    consumer.acknowledge.side_effect = ConsumerError("safe")
    assert worker.run_once().outcome == "acknowledgement_failed"
    jobs.complete.assert_called_once()
    jobs.fail.assert_not_called()


def test_idle(rig):
    worker, consumer, jobs, _, _ = rig
    consumer.read_one.return_value = None
    assert worker.run_once().outcome == "idle"
    jobs.claim_event.assert_not_called()


def test_group_setup_consumption_and_ack():
    client = Mock()
    settings = WorkerSettings(worker_id="w")
    consumer = RedisStreamConsumer(client, settings)
    client.xgroup_create.assert_not_called()
    consumer.ensure_group()
    client.xgroup_create.assert_called_once_with(
        settings.stream, settings.group, id="0", mkstream=True
    )
    client.xgroup_create.side_effect = ResponseError("BUSYGROUP Consumer Group exists")
    consumer.ensure_group()
    client.xreadgroup.return_value = [(settings.stream, [("1-0", {"field": "value"})])]
    message = consumer.read_one()
    assert message == StreamMessage("1-0", {"field": "value"})
    assert client.xreadgroup.call_args.kwargs == {
        "groupname": settings.group,
        "consumername": "w",
        "streams": {settings.stream: ">"},
        "count": 1,
        "block": 500,
    }
    client.xack.return_value = 1
    assert consumer.acknowledge(message)


@pytest.mark.parametrize("operation", ["ensure_group", "read_one", "acknowledge"])
def test_transport_errors_are_sanitized(operation):
    client = Mock()
    consumer = RedisStreamConsumer(client, WorkerSettings(worker_id="w"))
    client.xgroup_create.side_effect = client.xreadgroup.side_effect = (
        client.xack.side_effect
    ) = TimeoutError("password private")
    with pytest.raises(ConsumerError) as caught:
        getattr(consumer, operation)(
            *([StreamMessage("1-0", {})] if operation == "acknowledge" else [])
        )
    assert "password" not in str(caught.value)


def test_claim_and_attempt_are_one_transaction(monkeypatch):
    sessions = Sessions()
    job = orm_job("queued")
    event = EventEnvelope(event_id=uuid4(), job_id=job.id, delivery_generation=1)
    monkeypatch.setattr(executions, "lock_job", Mock(return_value=job))
    monkeypatch.setattr(executions, "event_matches", Mock(return_value=True))

    def transition(*args):
        job.status = "processing"
        job.started_at = datetime.now(UTC)
        job.state_version += 1
        return job

    monkeypatch.setattr(repository, "transition", transition)
    service = WorkerJobService(sessions)
    first = service.claim_event(event, "w", 60)
    assert isinstance(first, WorkerClaim)
    attempt = sessions.session.add.call_args.args[0]
    assert isinstance(attempt, EvaluationAttempt)
    assert attempt.claim_token == first.token == job.claim_token
    assert attempt.attempt_number == job.attempt_count == 1
    assert service.claim_event(event, "second-worker", 60) == ClaimDecision("busy")
    assert sessions.session.add.call_count == 1
    assert sessions.events == ["commit", "close"] * 2


@pytest.mark.parametrize(
    "matches,generation,outcome", [(False, 1, "invalid_event"), (True, 2, "obsolete")]
)
def test_mismatched_event_does_not_claim(monkeypatch, matches, generation, outcome):
    sessions = Sessions()
    job = orm_job("queued")
    job.delivery_generation = generation
    event = EventEnvelope(event_id=uuid4(), job_id=job.id, delivery_generation=1)
    monkeypatch.setattr(executions, "lock_job", Mock(return_value=job))
    monkeypatch.setattr(executions, "event_matches", Mock(return_value=matches))
    transition = Mock()
    monkeypatch.setattr(repository, "transition", transition)
    assert WorkerJobService(sessions).claim_event(event, "w", 60) == ClaimDecision(
        outcome
    )
    transition.assert_not_called()


def test_worker_transition_checks_token_lease_version_and_clears_owner():
    session = Mock()
    repository.transition(
        session, uuid4(), 1, ("processing",), "completed", claim_token=uuid4()
    )
    statement = session.scalars.call_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect()))
    where = sql.split("WHERE", 1)[1]
    assert "state_version =" in where and "claim_token =" in where
    assert "lease_expires_at > clock_timestamp()" in where
    assert statement.compile().params["claim_token"] is None


def test_tokenless_transitions_cannot_finalize_worker_owned_jobs():
    session = Mock()
    repository.transition(session, uuid4(), 1, ("processing",), "failed")
    sql = str(session.scalars.call_args.args[0].compile(dialect=postgresql.dialect()))
    assert "evaluation_jobs.claim_token IS NULL" in sql


def test_claim_clears_queued_only_eligibility_timestamp():
    session = Mock()
    repository.transition(session, uuid4(), 0, ("queued",), "processing")
    statement = session.scalars.call_args.args[0]
    assert "next_attempt_at" in statement.compile().params
    assert statement.compile().params["next_attempt_at"] is None


@pytest.mark.parametrize("present", [False, True])
def test_attempt_finish_participates_in_result_transaction(monkeypatch, present):
    sessions = Sessions()
    job = orm_job("completed")
    token = uuid4()
    monkeypatch.setattr(repository, "transition", Mock(return_value=job))
    monkeypatch.setattr(repository, "insert_result", Mock())
    finish = Mock(return_value=present)
    monkeypatch.setattr(executions, "finish_attempt", finish)
    if present:
        JobService(sessions).complete(
            job.id, 1, ResultData(metadata=SPEC), claim_token=token
        )
        assert sessions.events == ["commit", "close"]
    else:
        with pytest.raises(LifecycleConflict):
            JobService(sessions).complete(
                job.id, 1, ResultData(metadata=SPEC), claim_token=token
            )
        assert sessions.events == ["rollback", "close"]
    assert finish.call_args.args[2] == token


@pytest.mark.parametrize("status,count", [("completed", 1), ("failed", 0)])
def test_terminal_disposition_requires_consistent_result_count(
    monkeypatch, status, count
):
    sessions = Sessions()
    job = orm_job(status)
    event = EventEnvelope(event_id=uuid4(), job_id=job.id, delivery_generation=1)
    monkeypatch.setattr(executions, "lock_job", Mock(return_value=job))
    monkeypatch.setattr(executions, "event_matches", Mock(return_value=True))
    sessions.session.scalar.return_value = count
    service = WorkerJobService(sessions)
    assert service.claim_event(event, "w", 60) == ClaimDecision("terminal")
    sessions.session.scalar.return_value = 1 - count
    with pytest.raises(LifecycleConflict):
        service.claim_event(event, "w", 60)


def test_event_lookup_checks_all_authoritative_identifiers():
    session = Mock()
    session.scalar.return_value = None
    envelope = EventEnvelope(event_id=uuid4(), job_id=uuid4(), delivery_generation=3)
    assert executions.event_matches(session, envelope) is False
    statement = session.scalar.call_args.args[0]
    compiled = statement.compile(dialect=postgresql.dialect())
    assert {envelope.event_id, envelope.job_id, 3, 1, "evaluation_requested"} <= set(
        compiled.params.values()
    )
    assert "published_at" not in str(compiled)


def test_known_unsupported_metric_fails_without_inference(rig):
    worker, _, jobs, claim, _ = rig
    from llm_eval.schemas.evaluation import EvaluationRequest

    claim.job.request = EvaluationRequest(
        prompt="q", response="a", metrics=["faithfulness"], reference_context="c"
    )
    worker.engine = Mock()
    assert worker.run_once().outcome == "failed"
    jobs.fail.assert_called_once_with(claim, FailureReason.UNSUPPORTED_METRIC)
    worker.engine.evaluate.assert_not_called()


@pytest.mark.parametrize("message_id,fields", [("invalid", {}), ("1-0", None)])
def test_malformed_transport_shape_is_not_processed(rig, message_id, fields):
    worker, consumer, jobs, _, _ = rig
    consumer.read_one.return_value = StreamMessage(message_id, fields)
    assert worker.run_once().outcome == "invalid_message"
    jobs.claim_event.assert_not_called()
    consumer.acknowledge.assert_not_called()


def test_failed_failure_persistence_does_not_acknowledge(rig):
    worker, consumer, jobs, claim, _ = rig
    claim.job.evaluator_config = EvaluatorSpec(
        evaluator_name="unsupported", evaluator_version="1"
    )
    jobs.fail.side_effect = OperationalError("private SQL", {}, Exception("password"))
    with pytest.raises(WorkerDatabaseError):
        worker.run_once()
    consumer.acknowledge.assert_not_called()


@pytest.mark.parametrize("present", [False, True])
def test_worker_failure_and_attempt_finish_share_transaction(monkeypatch, present):
    sessions = Sessions()
    job = orm_job("failed")
    token = uuid4()
    monkeypatch.setattr(repository, "transition", Mock(return_value=job))
    finish = Mock(return_value=present)
    monkeypatch.setattr(executions, "finish_attempt", finish)
    if present:
        JobService(sessions).fail(job.id, 1, claim_token=token)
        assert sessions.events == ["commit", "close"]
    else:
        with pytest.raises(LifecycleConflict):
            JobService(sessions).fail(job.id, 1, claim_token=token)
        assert sessions.events == ["rollback", "close"]
    assert finish.call_args.args == (
        sessions.session,
        job.id,
        token,
        "failed",
        job.finished_at,
        "evaluation_failed",
    )

"""PEL transport and reconciliation without PostgreSQL, Redis, or model downloads."""

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from redis.exceptions import TimeoutError
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import EvaluationJob
from llm_eval.dispatch.contracts import EventEnvelope
from llm_eval.persistence import executions
from llm_eval.persistence import jobs as repository
from llm_eval.services.jobs import EvaluatorSpec, LifecycleConflict, job_record
from llm_eval.services.worker_jobs import ClaimDecision, WorkerClaim, WorkerJobService
from llm_eval.worker.consumer import ConsumerError, RedisStreamConsumer, WorkerSettings
from llm_eval.worker.pending import PendingRecovery, PendingSettings
from llm_eval.worker.service import JaccardWorker, WorkerDatabaseError


def job(status="processing"):
    now = datetime.now(UTC)
    return EvaluationJob(
        id=uuid4(),
        prompt="red blue",
        response="blue green",
        requested_metrics=["relevance"],
        evaluator_config=EvaluatorSpec(
            evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
        ).model_dump(),
        status=status,
        state_version=1,
        delivery_generation=1,
        submitted_at=now,
        started_at=now if status != "queued" else None,
        finished_at=now if status in {"completed", "failed"} else None,
        claim_token=uuid4() if status == "processing" else None,
        lease_expires_at=now + timedelta(seconds=60)
        if status == "processing"
        else None,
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
            self.events.append("commit")
        except Exception:
            self.events.append("rollback")
            raise
        finally:
            self.active = False
            self.events.append("close")


@pytest.fixture
def rig():
    item = WorkerClaim(job_record(job()), uuid4())
    envelope = EventEnvelope(
        event_id=uuid4(), job_id=item.job.job_id, delivery_generation=1
    )
    fields = envelope.stream_fields()
    client = Mock()
    client.xpending_range.return_value = [
        {"message_id": "1-0", "time_since_delivered": 60001}
    ]
    client.xrange.return_value = [("1-0", fields)]
    client.xclaim.return_value = [("1-0", fields)]
    client.xack.return_value = 1
    consumer = RedisStreamConsumer(client, WorkerSettings(worker_id="rescue"))
    jobs = Mock()
    jobs.pending_disposition.return_value = "ready"
    jobs.claim_event.return_value = item
    worker = JaccardWorker(consumer, jobs)
    clock = Mock(return_value=0.0)
    recovery = PendingRecovery(worker, clock=clock)
    return recovery, worker, client, jobs, envelope, clock


def test_reclaimed_delivery_uses_normal_worker_and_ack_after_commit(rig):
    recovery, worker, client, jobs, envelope, _ = rig
    order = []
    jobs.complete.side_effect = lambda *a: order.append("committed")
    client.xack.side_effect = lambda *a: order.append("ack") or 1
    result = recovery.recover_once()
    assert result.outcomes[0].outcome == "completed" and result.outcomes[0].acknowledged
    assert order == ["committed", "ack"]
    jobs.pending_disposition.assert_called_once_with(envelope)
    jobs.claim_event.assert_called_once_with(envelope, "rescue", 60)
    data = jobs.complete.call_args.args[1]
    assert data.relevance_score == pytest.approx(1 / 3)
    assert (
        data.faithfulness_score is data.token_usage is data.estimated_cost_usd is None
    )
    client.xclaim.assert_called_once_with(
        worker.consumer.settings.stream,
        worker.consumer.settings.group,
        "rescue",
        60000,
        ["1-0"],
    )


@pytest.mark.parametrize("decision", ["terminal", "obsolete"])
def test_terminal_or_superseded_delivery_ack_without_scoring(rig, decision):
    recovery, worker, client, jobs, _, _ = rig
    jobs.pending_disposition.return_value = decision
    jobs.claim_event.return_value = ClaimDecision(decision)
    worker.engine.evaluate = Mock(side_effect=AssertionError("unexpected inference"))
    assert recovery.recover_once().outcomes[0].acknowledged
    jobs.complete.assert_not_called()
    client.xack.assert_called_once()


@pytest.mark.parametrize("decision", ["active", "blocked", "not_due", "invalid_event"])
def test_no_redis_ownership_change_when_database_precheck_defers(rig, decision):
    recovery, _, client, jobs, _, _ = rig
    jobs.pending_disposition.return_value = decision
    assert recovery.recover_once().outcomes[0].outcome == decision
    client.xclaim.assert_not_called()
    client.xack.assert_not_called()
    jobs.claim_event.assert_not_called()


def test_recent_message_is_skipped_before_database_read(rig):
    recovery, _, client, jobs, _, _ = rig
    client.xpending_range.return_value[0]["time_since_delivered"] = 100
    assert recovery.recover_once().outcomes[0].outcome == "recent"
    client.xrange.assert_not_called()
    jobs.pending_disposition.assert_not_called()


@pytest.mark.parametrize("fields", [{}, {"prompt": "private"}, {"schema_version": "2"}])
def test_malformed_payload_stays_pending_and_scan_is_paced(rig, fields):
    recovery, _, client, jobs, _, clock = rig
    client.xrange.return_value = [("1-0", fields)]
    assert recovery.recover_once().outcomes[0].outcome == "invalid_message"
    for moment in [0, 1, 2, 4]:
        clock.return_value = moment
        assert recovery.recover_once().state == "cooldown"
    # Cooldown polls must not extend the cooldown forever.
    clock.return_value = 5
    client.xpending_range.return_value = []
    assert recovery.recover_once().state == "scanned"
    assert client.xpending_range.call_args.args[2] == "(1-0"
    client.xclaim.assert_not_called()
    client.xack.assert_not_called()
    jobs.pending_disposition.assert_not_called()


@pytest.mark.parametrize("phase", ["pending_disposition", "claim_event", "complete"])
def test_database_failure_never_acknowledges(rig, phase):
    recovery, _, client, jobs, _, _ = rig
    getattr(jobs, phase).side_effect = OperationalError("private SQL", {}, Exception())
    with pytest.raises(WorkerDatabaseError) as caught:
        recovery.recover_once()
    assert "private SQL" not in str(caught.value)
    client.xack.assert_not_called()
    if phase == "pending_disposition":
        client.xclaim.assert_not_called()


def test_inconsistent_database_state_is_not_acknowledged(rig):
    recovery, _, client, jobs, _, _ = rig
    jobs.pending_disposition.side_effect = LifecycleConflict()
    assert recovery.recover_once().outcomes[0].outcome == "state_conflict"
    client.xclaim.assert_not_called()
    client.xack.assert_not_called()


def test_xack_failure_keeps_durable_result(rig):
    recovery, _, client, jobs, _, _ = rig
    client.xack.side_effect = TimeoutError("private credentials")
    report = recovery.recover_once().outcomes[0]
    assert report.outcome == "acknowledgement_failed" and not report.acknowledged
    jobs.complete.assert_called_once()


def test_duplicate_reclaimed_entries_only_evaluate_once(rig):
    recovery, worker, client, jobs, envelope, _ = rig
    client.xpending_range.return_value = [
        {"message_id": f"{n}-0", "time_since_delivered": 60001} for n in (1, 2)
    ]
    client.xrange.side_effect = lambda stream, min, **kw: [
        (min, envelope.stream_fields())
    ]
    client.xclaim.side_effect = lambda *a: [(a[4][0], envelope.stream_fields())]
    jobs.claim_event.side_effect = [
        jobs.claim_event.return_value,
        ClaimDecision("terminal"),
    ]
    worker.engine.evaluate = Mock(wraps=worker.engine.evaluate)
    assert all(x.acknowledged for x in recovery.recover_once().outcomes)
    worker.engine.evaluate.assert_called_once()
    jobs.complete.assert_called_once()
    assert client.xack.call_count == 2


def test_batch_bound_and_cursor_wrap(rig):
    recovery, worker, client, _, _, clock = rig
    recovery = PendingRecovery(worker, PendingSettings(batch_size=1), clock=clock)
    recovery.recover_once()
    assert client.xpending_range.call_args.args[2:] == ("-", "+", 1)
    assert not client.xpending_range.call_args.kwargs  # No server-wide IDLE scan.
    clock.return_value = 5
    client.xpending_range.return_value = []
    recovery.recover_once()
    clock.return_value = 10
    recovery.recover_once()
    assert client.xpending_range.call_args.args[2] == "-"


@pytest.mark.parametrize("phase", ["xpending_range", "xrange", "xclaim"])
def test_redis_transport_errors_are_sanitized_and_paced(rig, phase):
    recovery, _, client, _, _, _ = rig
    getattr(client, phase).side_effect = TimeoutError("private token")
    with pytest.raises(ConsumerError) as caught:
        recovery.recover_once()
    assert "private token" not in str(caught.value)
    assert recovery.recover_once().state == "cooldown"
    client.xack.assert_not_called()


@pytest.mark.parametrize(
    "phase,outcome", [("xrange", "missing_entry"), ("xclaim", "claim_raced")]
)
def test_missing_or_competing_transport_claim_stays_unacknowledged(rig, phase, outcome):
    recovery, _, client, _, _, _ = rig
    getattr(client, phase).return_value = []
    assert recovery.recover_once().outcomes[0].outcome == outcome
    client.xack.assert_not_called()


@pytest.mark.parametrize(
    "rows",
    [
        [{}],
        [{"message_id": "bad", "time_since_delivered": 1}],
        [{"message_id": "1-0", "time_since_delivered": -1}],
        "bad",
    ],
)
def test_invalid_pending_transport_shape_fails_closed(rig, rows):
    recovery, _, client, _, _, _ = rig
    client.xpending_range.return_value = rows
    with pytest.raises(ConsumerError):
        recovery.recover_once()
    client.xack.assert_not_called()


@pytest.mark.parametrize(
    "settings",
    [
        {"batch_size": 0},
        {"batch_size": 101},
        {"min_idle_ms": 0},
        {"min_idle_ms": True},
        {"scan_interval_seconds": 0},
    ],
)
def test_recovery_settings_are_bounded(settings):
    with pytest.raises(ValidationError):
        PendingSettings(**settings)


@pytest.mark.parametrize(
    "status,count,expected",
    [
        ("completed", 1, "terminal"),
        ("failed", 0, "terminal"),
        ("queued", None, "ready"),
        ("processing", True, "active"),
        ("processing", False, "blocked"),
    ],
)
def test_database_precheck_uses_short_read_only_session(
    monkeypatch, status, count, expected
):
    sessions = Sessions()
    row = job(status)
    monkeypatch.setattr(repository, "get_job", Mock(return_value=row))
    monkeypatch.setattr(executions, "event_matches", Mock(return_value=True))
    monkeypatch.setattr(executions, "eligible_now", Mock(return_value=True))
    monkeypatch.setattr(
        executions, "lock_job", Mock(side_effect=AssertionError("unnecessary lock"))
    )
    sessions.session.scalar.return_value = count
    event = EventEnvelope(event_id=uuid4(), job_id=row.id, delivery_generation=1)
    assert WorkerJobService(sessions).pending_disposition(event) == expected
    assert sessions.events == ["commit", "close"] and row.state_version == 1
    if status == "processing":
        assert "clock_timestamp()" in str(sessions.session.scalar.call_args.args[0])


@pytest.mark.parametrize(
    "generation,matches,expected",
    [(1, True, "obsolete"), (3, True, "invalid_event"), (1, False, "invalid_event")],
)
def test_supersession_requires_matching_persisted_event(
    monkeypatch, generation, matches, expected
):
    sessions = Sessions()
    row = job("queued")
    row.delivery_generation = 2
    monkeypatch.setattr(repository, "get_job", Mock(return_value=row))
    monkeypatch.setattr(executions, "event_matches", Mock(return_value=matches))
    event = EventEnvelope(
        event_id=uuid4(), job_id=row.id, delivery_generation=generation
    )
    assert WorkerJobService(sessions).pending_disposition(event) == expected


@pytest.mark.parametrize("status,count", [("completed", 0), ("failed", 1)])
def test_inconsistent_terminal_outcome_rejects_ack_precheck(monkeypatch, status, count):
    sessions = Sessions()
    row = job(status)
    sessions.session.scalar.return_value = count
    monkeypatch.setattr(repository, "get_job", Mock(return_value=row))
    monkeypatch.setattr(executions, "event_matches", Mock(return_value=True))
    with pytest.raises(LifecycleConflict):
        WorkerJobService(sessions).pending_disposition(
            EventEnvelope(event_id=uuid4(), job_id=row.id, delivery_generation=1)
        )
    assert sessions.events == ["rollback", "close"]


def test_database_sessions_end_before_every_redis_operation(rig, monkeypatch):
    recovery, worker, client, _, _, _ = rig
    sessions = Sessions()
    jobs = WorkerJobService(sessions)
    row = job("queued")
    monkeypatch.setattr(repository, "get_job", Mock(return_value=row))
    monkeypatch.setattr(executions, "event_matches", Mock(return_value=True))
    monkeypatch.setattr(executions, "eligible_now", Mock(return_value=True))
    item = WorkerClaim(job_record(job()), uuid4())

    def claim(*args):
        with sessions.begin():
            return item

    def complete(*args):
        with sessions.begin():
            pass

    monkeypatch.setattr(jobs, "claim_event", claim)
    monkeypatch.setattr(jobs, "complete", complete)
    worker.jobs = jobs
    for name in ("xpending_range", "xrange", "xclaim", "xack"):
        method = getattr(client, name)
        value = method.return_value

        def transport(*args, _value=value, **kwargs):
            assert not sessions.active
            return _value

        method.side_effect = transport
    assert recovery.recover_once().outcomes[0].acknowledged
    assert sessions.events == ["commit", "close"] * 3


def test_database_claim_race_after_redis_reclaim_does_not_execute(rig):
    recovery, worker, client, jobs, _, _ = rig
    jobs.claim_event.return_value = ClaimDecision("busy")
    worker.engine.evaluate = Mock(side_effect=AssertionError("unauthorized inference"))
    assert recovery.recover_once().outcomes[0].outcome == "busy"
    client.xclaim.assert_called_once()
    client.xack.assert_not_called()


def test_reclaimed_message_is_validated_again(rig):
    recovery, worker, client, jobs, _, _ = rig
    client.xclaim.return_value = [("1-0", {"invalid": "private"})]
    assert recovery.recover_once().outcomes[0].outcome == "invalid_message"
    jobs.claim_event.assert_not_called()
    client.xack.assert_not_called()


def test_concurrent_scan_is_rejected_without_transport_io(rig):
    recovery, _, client, _, _, _ = rig
    assert recovery._lock.acquire(blocking=False)
    try:
        assert recovery.recover_once().state == "busy"
    finally:
        recovery._lock.release()
    client.xpending_range.assert_not_called()

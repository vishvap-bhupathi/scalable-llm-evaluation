"""Heartbeat SQL/policy and bounded supervision without database connections."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from threading import Event
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import EvaluationJob
from llm_eval.dispatch.contracts import EventEnvelope
from llm_eval.persistence import executions
from llm_eval.services.jobs import EvaluatorSpec, LifecycleConflict, job_record
from llm_eval.services.worker_jobs import WorkerClaim, WorkerJobService
from llm_eval.worker.consumer import StreamMessage, WorkerSettings
from llm_eval.worker.heartbeat import HeartbeatController, HeartbeatSettings
from llm_eval.worker.service import JaccardWorker

NOW = datetime(2026, 11, 16, 12, tzinfo=UTC)


def claim():
    job = EvaluationJob(
        id=uuid4(),
        prompt="red blue",
        response="blue green",
        requested_metrics=["relevance"],
        evaluator_config=EvaluatorSpec(
            evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
        ).model_dump(),
        status="processing",
        state_version=1,
        submitted_at=NOW,
        started_at=NOW,
    )
    return WorkerClaim(job_record(job), uuid4(), NOW + timedelta(seconds=120))


class Sessions:
    def __init__(self):
        self.session = Mock()
        self.events = []
        self.active = False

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


def scalar(value):
    result = Mock()
    result.scalar_one_or_none.return_value = value
    return result


def test_successful_heartbeat_commits_without_changing_claim_version(monkeypatch):
    sessions = Sessions()
    item = claim()
    expires = NOW + timedelta(seconds=60)
    renew = Mock(return_value=expires)
    monkeypatch.setattr(executions, "heartbeat", renew)
    assert WorkerJobService(sessions).heartbeat(item) == expires
    assert item.job.state_version == 1
    assert sessions.events == ["commit", "close"]
    assert renew.call_args.args == (
        sessions.session,
        item.job.job_id,
        item.token,
        1,
        item.execution_deadline,
        60,
        120,
    )


def test_rejected_renewal_rolls_back_without_reopening_job(monkeypatch):
    sessions = Sessions()
    monkeypatch.setattr(executions, "heartbeat", Mock(return_value=None))
    with pytest.raises(LifecycleConflict):
        WorkerJobService(sessions).heartbeat(claim())
    assert sessions.events == ["rollback", "close"]


def test_old_claim_without_deadline_cannot_renew():
    sessions = Sessions()
    with pytest.raises(LifecycleConflict):
        WorkerJobService(sessions).heartbeat(replace(claim(), execution_deadline=None))
    assert sessions.events == []


@pytest.mark.parametrize("duration", [0, -1, True, float("nan"), float("inf"), 3601])
def test_invalid_execution_limit(duration):
    with pytest.raises(ValueError):
        WorkerJobService(Sessions(), execution_timeout_seconds=duration)


@pytest.mark.parametrize("duration", [0, -1, True, float("nan"), float("inf"), 3601])
def test_invalid_heartbeat_lease_does_not_open_session(duration):
    sessions = Sessions()
    with pytest.raises(ValueError):
        WorkerJobService(sessions).heartbeat(claim(), duration)
    assert sessions.events == []


def test_heartbeat_sql_caps_deadline_updates_attempt_atomically(monkeypatch):
    session = Mock()
    item = claim()
    expires = NOW + timedelta(seconds=120)
    monkeypatch.setattr(executions, "lock_job", Mock(return_value=object()))
    session.scalar.return_value = NOW + timedelta(seconds=100)
    session.execute.side_effect = [
        Mock(),
        Mock(),
        scalar(NOW),
        scalar(expires),
        scalar(uuid4()),
    ]
    # Even a later supplied deadline cannot bypass the server's attempt-duration cap.
    assert (
        executions.heartbeat(
            session, item.job.job_id, item.token, 1, NOW + timedelta(hours=1), 60, 120
        )
        == expires
    )
    statements = [call.args[0] for call in session.execute.call_args_list]
    update = statements[3]
    sql = str(update.compile(dialect=postgresql.dialect()))
    assignment, guards = sql.split("WHERE", 1)
    assert "state_version" not in assignment
    assert "least(" in assignment and "greatest(" in assignment
    assert (
        "status =" in guards
        and "claim_token =" in guards
        and "state_version =" in guards
    )
    assert "lease_expires_at > clock_timestamp()" in guards
    assert expires in update.compile().params.values()
    attempt = statements[4]
    assert attempt.compile().params["heartbeat_at"] == session.scalar.return_value
    assert attempt.compile().params["status_1"] == "processing"
    session.commit.assert_not_called()


def test_missing_attempt_rejects_before_lease_update(monkeypatch):
    session = Mock()
    monkeypatch.setattr(executions, "lock_job", Mock(return_value=object()))
    session.execute.side_effect = [Mock(), Mock(), scalar(None)]
    assert executions.heartbeat(session, uuid4(), uuid4(), 1, NOW, 60) is None
    assert session.execute.call_count == 3


def test_failed_attempt_update_rolls_back_job_lease_in_service(monkeypatch):
    sessions = Sessions()
    monkeypatch.setattr(executions, "lock_job", Mock(return_value=object()))
    sessions.session.scalar.return_value = NOW
    sessions.session.execute.side_effect = [
        Mock(),
        Mock(),
        scalar(NOW),
        scalar(NOW + timedelta(seconds=60)),
        scalar(None),
    ]
    with pytest.raises(LifecycleConflict):
        WorkerJobService(sessions).heartbeat(claim())
    assert sessions.events == ["rollback", "close"]


def test_initial_lease_is_clamped_to_execution_deadline():
    session = Mock()
    item = EvaluationJob(
        id=uuid4(), attempt_count=0, delivery_generation=1, started_at=NOW
    )
    executions.start_attempt(
        session, item, "worker", 3600, execution_timeout_seconds=120
    )
    sql = str(item.lease_expires_at.compile(dialect=postgresql.dialect()))
    assert "least(" in sql
    assert (
        NOW + timedelta(seconds=120) in item.lease_expires_at.compile().params.values()
    )


def test_controller_ticks_are_due_bounded_and_explicit():
    clock = Mock(return_value=0.0)
    jobs = Mock()
    controller = HeartbeatController(jobs, clock=clock)
    controller.activate(claim())
    jobs.heartbeat.assert_not_called()
    assert controller.tick() == "not_due"
    for n in range(1, 14):
        clock.return_value = n * 10.0
        assert controller.tick() == "renewed"
    clock.return_value = 140
    assert controller.tick() == "budget_exhausted"
    assert controller.tick() == "inactive"
    assert jobs.heartbeat.call_count == 13


@pytest.mark.parametrize(
    "error,outcome",
    [
        (LifecycleConflict(), "lost_claim"),
        (OperationalError("private SQL", {}, Exception()), "database_error"),
    ],
)
def test_controller_stops_on_failed_renewal(error, outcome):
    clock = Mock(return_value=0.0)
    jobs = Mock()
    jobs.heartbeat.side_effect = error
    controller = HeartbeatController(jobs, clock=clock)
    controller.activate(claim())
    clock.return_value = 10
    assert controller.tick() == outcome
    assert controller.tick() == "inactive"


def test_supervisor_can_tick_during_evaluation_and_stops_after_finalization():
    jobs = Mock()
    jobs.execution_timeout_seconds = 120
    sessions = Sessions()

    def renew(*args):
        with sessions.begin():
            return NOW + timedelta(seconds=60)

    jobs.heartbeat.side_effect = renew
    item = claim()
    jobs.claim_event.return_value = item
    settings = WorkerSettings(worker_id="worker")
    consumer = Mock(settings=settings)
    consumer.settings = settings
    consumer.read_one.return_value = StreamMessage(
        "1-0",
        EventEnvelope(
            event_id=uuid4(),
            job_id=item.job.job_id,
            delivery_generation=1,
        ).stream_fields(),
    )
    consumer.acknowledge.return_value = True
    clock = Mock(return_value=0.0)
    controller = HeartbeatController(jobs, clock=clock)
    worker = JaccardWorker(consumer, jobs, heartbeats=controller)
    entered, release = Event(), Event()
    original = worker.engine.evaluate

    def evaluate(request):
        assert not sessions.active
        entered.set()
        assert release.wait(timeout=5)
        assert not sessions.active
        return original(request)

    worker.engine.evaluate = evaluate
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(worker.run_once)
        try:
            assert entered.wait(timeout=5)
            clock.return_value = 10
            assert controller.tick() == "renewed"
            jobs.complete.assert_not_called()
        finally:
            release.set()
        assert result.result(timeout=5).acknowledged
    assert controller.tick() == "inactive"
    jobs.complete.assert_called_once()
    assert sessions.events == ["commit", "close"]


def test_controller_rejects_interval_longer_than_lease():
    with pytest.raises(ValueError):
        HeartbeatController(
            Mock(), HeartbeatSettings(interval_seconds=60, lease_seconds=60)
        )


def test_worker_rejects_heartbeat_interval_beyond_execution_deadline():
    jobs = Mock(execution_timeout_seconds=5)
    consumer = Mock(settings=WorkerSettings(worker_id="worker"))
    with pytest.raises(ValueError, match="execution timeout"):
        JaccardWorker(consumer, jobs, heartbeats=HeartbeatController(jobs))

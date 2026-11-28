"""Recovery policy and PostgreSQL statement contracts without database access."""

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import EvaluationJob
from llm_eval.persistence import recovery
from llm_eval.services.jobs import LifecycleConflict
from llm_eval.services.recovery import RecoveryService, RecoverySettings

NOW = datetime(2026, 11, 16, tzinfo=UTC)


def expired(attempt=1):
    return EvaluationJob(
        id=uuid4(),
        status="processing",
        claim_token=uuid4(),
        worker_id="worker",
        state_version=attempt * 2 - 1,
        attempt_count=attempt,
        delivery_generation=attempt,
        started_at=NOW - timedelta(seconds=60),
        submitted_at=NOW - timedelta(minutes=10),
    )


class Sessions:
    def __init__(self):
        self.session = Mock()
        self.events = []

    @contextmanager
    def begin(self):
        try:
            yield self.session
        except Exception:
            self.events.append("rollback")
            raise
        else:
            self.events.append("commit")
        finally:
            self.events.append("close")


@pytest.fixture
def harness(monkeypatch):
    sessions = Sessions()
    operations = {}
    for name, value in [
        ("expired_jobs", [expired()]),
        ("recover_job", NOW),
        ("abandon_attempt", True),
        ("insert_retry_event", None),
    ]:
        operations[name] = Mock(return_value=value)
        monkeypatch.setattr(recovery, name, operations[name])
    return sessions, operations


@pytest.mark.parametrize("attempt", [1, 2])
def test_retry_is_one_transaction_and_increments_generation(harness, attempt):
    sessions, ops = harness
    job = expired(attempt)
    ops["expired_jobs"].return_value = [job]
    report = RecoveryService(sessions, jitter=lambda a, b: b).recover_once()
    assert report[0].outcome == "retry_scheduled"
    assert report[0].delivery_generation == attempt + 1
    ops["recover_job"].assert_called_once_with(
        sessions.session, job, retry=True, delay=5 * 2 ** (attempt - 1)
    )
    ops["abandon_attempt"].assert_called_once_with(sessions.session, job, NOW)
    ops["insert_retry_event"].assert_called_once_with(
        sessions.session, job.id, attempt + 1, NOW, 5 * 2 ** (attempt - 1)
    )
    assert sessions.events == ["commit", "close"]
    assert job.submitted_at == NOW - timedelta(minutes=10)


def test_attempt_exhaustion_has_no_event_or_result(harness):
    sessions, ops = harness
    ops["expired_jobs"].return_value = [expired(3)]
    report = RecoveryService(sessions).recover_once()
    assert report[0].outcome == "attempts_exhausted"
    assert report[0].delivery_generation == 3
    assert ops["recover_job"].call_args.kwargs == {"retry": False, "delay": 0}
    ops["abandon_attempt"].assert_called_once()
    ops["insert_retry_event"].assert_not_called()


@pytest.mark.parametrize(
    "operation", ["recover_job", "abandon_attempt", "insert_retry_event"]
)
def test_any_write_error_rolls_back_batch_and_returns_no_report(harness, operation):
    sessions, ops = harness
    ops[operation].side_effect = OperationalError("injected", {}, Exception())
    with pytest.raises(OperationalError):
        RecoveryService(sessions).recover_once()
    assert sessions.events == ["rollback", "close"]


@pytest.mark.parametrize("operation", ["recover_job", "abandon_attempt"])
def test_stale_or_inconsistent_claim_rolls_back(harness, operation):
    sessions, ops = harness
    ops[operation].return_value = None
    with pytest.raises(LifecycleConflict):
        RecoveryService(sessions).recover_once()
    ops["insert_retry_event"].assert_not_called()
    assert sessions.events == ["rollback", "close"]


def test_no_expired_jobs_is_bounded_noop(harness):
    sessions, ops = harness
    ops["expired_jobs"].return_value = []
    assert (
        RecoveryService(sessions, RecoverySettings(batch_size=7)).recover_once() == []
    )
    ops["expired_jobs"].assert_called_once_with(sessions.session, 7)
    ops["recover_job"].assert_not_called()


def test_repeated_recovery_does_not_insert_duplicate_event(harness):
    sessions, ops = harness
    ops["expired_jobs"].side_effect = [[expired()], []]
    service = RecoveryService(sessions)
    assert len(service.recover_once()) == 1
    assert service.recover_once() == []
    ops["insert_retry_event"].assert_called_once()


def test_inconsistent_missing_attempt_count_fails_closed(harness):
    sessions, ops = harness
    ops["expired_jobs"].return_value = [expired(0)]
    with pytest.raises(LifecycleConflict):
        RecoveryService(sessions).recover_once()
    ops["recover_job"].assert_not_called()
    assert sessions.events == ["rollback", "close"]


@pytest.mark.parametrize("attempt,cap", [(1, 5), (2, 8)])
@pytest.mark.parametrize("fraction", [0, 0.5, 1])
def test_full_jitter_bounds_and_exponential_cap(attempt, cap, fraction):
    draw = Mock(side_effect=lambda low, high: high * fraction)
    service = RecoveryService(
        Sessions(), RecoverySettings(max_delay_seconds=8), jitter=draw
    )
    assert service.retry_delay(attempt) == cap * fraction
    draw.assert_called_once_with(0, cap)


@pytest.mark.parametrize("bad", [-1, 6, float("nan"), float("inf")])
def test_invalid_jitter_is_rejected_before_writes(harness, bad):
    sessions, ops = harness
    with pytest.raises(ValueError):
        RecoveryService(sessions, jitter=lambda a, b: bad).recover_once()
    ops["recover_job"].assert_not_called()
    assert sessions.events == ["rollback", "close"]


@pytest.mark.parametrize(
    "settings",
    [
        {"batch_size": 0},
        {"batch_size": 101},
        {"batch_size": True},
        {"base_delay_seconds": 10, "max_delay_seconds": 5},
    ],
)
def test_settings_bound_batch_and_delays(settings):
    with pytest.raises(ValidationError):
        RecoverySettings(**settings)


def test_expired_selection_uses_db_clock_and_skip_locked():
    session = Mock()
    session.scalars.return_value.all.return_value = []
    assert recovery.expired_jobs(session, 7) == []
    statement = session.scalars.call_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect()))
    assert "FOR UPDATE SKIP LOCKED" in sql
    assert "lease_expires_at <= clock_timestamp()" in sql
    assert "claim_token IS NOT NULL" in sql
    assert statement.compile().params["status_1"] == "processing"
    assert statement.compile().params["param_1"] == 7


@pytest.mark.parametrize("retry", [True, False])
def test_transition_fences_current_claim_and_preserves_submission(retry):
    session = Mock()
    session.scalar.return_value = NOW
    job = expired()
    session.execute.return_value.scalar_one_or_none.return_value = job.id
    assert recovery.recover_job(session, job, retry=retry, delay=4) == NOW
    statement = session.execute.call_args.args[0]
    compiled = statement.compile(dialect=postgresql.dialect())
    assignment, where = str(compiled).split("WHERE", 1)
    assert "submitted_at" not in assignment
    assert "attempt_count=" not in assignment
    assert "state_version=(evaluation_jobs.state_version +" in assignment
    assert (
        "delivery_generation=(evaluation_jobs.delivery_generation +" in assignment
        if retry
        else "delivery_generation=" not in assignment
    )
    for guard in [
        "claim_token =",
        "state_version =",
        "attempt_count =",
        "delivery_generation =",
        "lease_expires_at <= clock_timestamp()",
        "NOT (EXISTS",
    ]:
        assert guard in where
    params = compiled.params
    assert params["claim_token"] is None and params["worker_id"] is None
    assert params["lease_expires_at"] is None
    assert params["started_at"] == (None if retry else job.started_at)
    assert params["finished_at"] == (None if retry else NOW)
    assert params["next_attempt_at"] == (NOW + timedelta(seconds=4) if retry else None)
    assert params["error_code"] == (None if retry else "execution_attempts_exhausted")
    assert params["status"] == ("queued" if retry else "failed")


def test_attempt_history_update_matches_only_current_processing_attempt():
    session = Mock()
    session.execute.return_value.scalar_one_or_none.return_value = uuid4()
    job = expired(2)
    assert recovery.abandon_attempt(session, job, NOW)
    statement = session.execute.call_args.args[0]
    params = statement.compile().params
    assert params["status"] == "abandoned"
    assert params["status_1"] == "processing"
    assert params["claim_token_1"] == job.claim_token
    assert params["attempt_number_1"] == 2
    assert params["delivery_generation_1"] == 2
    assert params["finished_at"] == NOW
    assert params["error_code"] == "worker_lease_expired"


def test_retry_event_has_identifier_only_content_and_same_due_time():
    session = Mock()
    job_id = uuid4()
    recovery.insert_retry_event(session, job_id, 2, NOW, 4)
    item = session.add.call_args.args[0]
    assert item.job_id == job_id and item.delivery_generation == 2
    assert item.created_at == NOW
    assert item.available_at == NOW + timedelta(seconds=4)
    session.flush.assert_called_once()

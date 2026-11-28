"""PostgreSQL reconciliation policy/SQL tests without database or Redis access."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import EvaluationOutbox
from llm_eval.dispatch.contracts import EventEnvelope
from llm_eval.persistence import reconciliation as repository
from llm_eval.persistence.reconciliation import ReconciliationReservation
from llm_eval.services.jobs import LifecycleConflict
from llm_eval.services.reconciliation import (
    ReconciliationService,
    ReconciliationSettings,
)

NOW = datetime(2026, 11, 25, tzinfo=UTC)


def reservation():
    return ReconciliationReservation(
        EventEnvelope(event_id=uuid4(), job_id=uuid4(), delivery_generation=1),
        uuid4(),
        "reconciler",
        4,
        NOW - timedelta(minutes=10),
        NOW + timedelta(seconds=30),
        "123-0",
    )


def outbox(item):
    return EvaluationOutbox(
        id=item.envelope.event_id,
        job_id=item.envelope.job_id,
        delivery_generation=1,
        schema_version=1,
        published_at=item.published_at,
        redis_message_id=item.redis_message_id,
        reconciliation_failures=0,
        redelivery_count=0,
        dispatch_token=item.token,
        dispatcher_id=item.owner,
        dispatch_lease_expires_at=item.lease_expires_at,
    )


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


def sql(statement):
    return str(statement.compile(dialect=postgresql.dialect()))


@pytest.fixture
def rig(monkeypatch):
    item = reservation()
    sessions = Sessions()
    calls = {}
    for name, result in [
        ("reserve_batch", [item]),
        ("lock_owned", outbox(item)),
        ("update_owned", True),
    ]:
        calls[name] = Mock(return_value=result)
        monkeypatch.setattr(repository, name, calls[name])
    service = ReconciliationService(
        sessions,
        ReconciliationSettings(reconciler_id="reconciler"),
        jitter=lambda low, high: high,
    )
    return service, sessions, calls, item


def test_reservations_commit_and_close_before_return_to_network_caller(rig):
    service, sessions, calls, item = rig
    assert not sessions.active
    assert service.reserve_batch() == [item]
    assert sessions.events == ["commit", "close"] and not sessions.active
    calls["reserve_batch"].assert_called_once_with(
        sessions.session, "reconciler", 10, 30, 300, 3
    )
    assert set(item.envelope.stream_fields()) == {
        "event_id",
        "job_id",
        "delivery_generation",
        "schema_version",
    }


@pytest.mark.parametrize("method", ["revalidate", "defer", "release", "rearm"])
def test_active_operations_close_sessions(rig, method):
    service, sessions, _, item = rig
    assert getattr(service, method)(item)
    assert sessions.events == ["commit", "close"] and not sessions.active


@pytest.mark.parametrize("method", ["revalidate", "defer", "release", "rearm"])
def test_other_owner_rejected_without_database_work(rig, method):
    service, sessions, calls, item = rig
    assert not getattr(service, method)(replace(item, owner="other"))
    calls["lock_owned"].assert_not_called()
    assert sessions.events == []


@pytest.mark.parametrize("method", ["revalidate", "defer", "release", "rearm"])
def test_expired_stale_or_ineligible_claim_cannot_mutate(rig, method):
    service, sessions, calls, item = rig
    calls["lock_owned"].return_value = None
    assert not getattr(service, method)(item)
    calls["update_owned"].assert_not_called()
    assert sessions.events == ["commit", "close"]


def test_revalidation_neither_renews_nor_updates(rig):
    service, _, calls, item = rig
    assert service.revalidate(item)
    calls["update_owned"].assert_not_called()


@pytest.mark.parametrize("method", ["defer", "release", "rearm"])
def test_final_write_rejection_is_not_reported_as_success(rig, method):
    service, sessions, calls, item = rig
    calls["update_owned"].return_value = False
    assert not getattr(service, method)(item)
    assert sessions.events == ["commit", "close"]


def test_rearm_is_same_row_and_clears_ownership_atomically(rig):
    service, sessions, calls, item = rig
    assert service.rearm(item)
    args = calls["update_owned"].call_args.args
    assert args[:3] == (sessions.session, item, 300)
    values = args[3]
    assert values["published_at"] is None
    assert all(
        values[k] is None
        for k in ("dispatch_token", "dispatcher_id", "dispatch_lease_expires_at")
    )
    assert str(values["available_at"]) == "clock_timestamp()"
    assert "redelivery_count + " in str(values["redelivery_count"])
    assert values["reconciliation_failures"] == 0
    assert (
        not {
            "id",
            "job_id",
            "delivery_generation",
            "redis_message_id",
            "publication_attempts",
            "attempt_count",
            "state_version",
            "status",
            "submitted_at",
            "idempotency_key",
        }
        & values.keys()
    )


def test_outage_defer_uses_database_clock_backoff_and_fixed_error_code(rig):
    service, _, calls, item = rig
    calls["lock_owned"].return_value.reconciliation_failures = 2
    assert service.defer(item)
    values = calls["update_owned"].call_args.args[3]
    assert values["last_error_code"] == "redis_inspection_failed"
    assert (
        timedelta(seconds=20)
        in values["next_reconciliation_at"].compile().params.values()
    )
    assert "clock_timestamp()" in str(values["next_reconciliation_at"])
    assert "reconciliation_failures + " in str(values["reconciliation_failures"])
    assert "published_at" not in values and "redelivery_count" not in values


def test_release_uses_cooldown_and_does_not_rearm(rig):
    service, _, calls, item = rig
    assert service.release(item)
    values = calls["update_owned"].call_args.args[3]
    assert (
        timedelta(seconds=60)
        in values["next_reconciliation_at"].compile().params.values()
    )
    assert values["reconciliation_failures"] == 0
    assert not {"published_at", "available_at", "redelivery_count"} & values.keys()


@pytest.mark.parametrize("operation", ["reserve_batch", "lock_owned", "update_owned"])
def test_write_or_read_errors_rollback_and_close(rig, operation):
    service, sessions, calls, item = rig
    calls[operation].side_effect = OperationalError("private SQL", {}, Exception())
    with pytest.raises(OperationalError):
        service.reserve_batch() if operation == "reserve_batch" else service.rearm(item)
    assert sessions.events == ["rollback", "close"]


@pytest.mark.parametrize(
    "method,field",
    [("rearm", "redelivery_count"), ("defer", "reconciliation_failures")],
)
def test_counter_overflow_fails_closed(rig, method, field):
    service, sessions, calls, item = rig
    setattr(calls["lock_owned"].return_value, field, 2**31 - 1)
    with pytest.raises(LifecycleConflict):
        getattr(service, method)(item)
    calls["update_owned"].assert_not_called()
    assert sessions.events == ["rollback", "close"]


@pytest.mark.parametrize("failures,cap", [(0, 5), (1, 10), (2, 20), (1000000, 300)])
@pytest.mark.parametrize("fraction", [0, 0.5, 1])
def test_bounded_exponential_jitter_has_nonzero_floor(failures, cap, fraction):
    draw = Mock(side_effect=lambda low, high: low + (high - low) * fraction)
    service = ReconciliationService(
        Sessions(), ReconciliationSettings(reconciler_id="reconciler"), jitter=draw
    )
    assert service.failure_delay(failures) == 1 + (cap - 1) * fraction
    draw.assert_called_once_with(1.0, cap)


@pytest.mark.parametrize("value", [0, -1, float("nan"), float("inf"), 6])
def test_invalid_jitter_rolls_back_before_update(rig, value):
    service, sessions, calls, item = rig
    service.jitter = lambda low, high: value
    with pytest.raises(ValueError):
        service.defer(item)
    calls["update_owned"].assert_not_called()
    assert sessions.events == ["rollback", "close"]


@pytest.mark.parametrize(
    "settings",
    [
        dict(reconciler_id=" "),
        dict(batch_size=0),
        dict(batch_size=101),
        dict(batch_size=True),
        dict(lease_seconds=0),
        dict(publication_age_seconds=0),
        dict(cooldown_seconds=0),
        dict(backoff_base_seconds=30, backoff_cap_seconds=10),
    ],
)
def test_settings_validate_bounds(settings):
    with pytest.raises(ValidationError):
        ReconciliationSettings(**({"reconciler_id": "reconciler"} | settings))


def test_candidate_sql_eligibility_and_job_first_skip_locked():
    session = Mock()
    session.execute.return_value.all.return_value = []
    assert repository.reserve_batch(session, "reconciler", 7, 30, 300, 3) == []
    query = session.execute.call_args_list[2].args[0]
    compiled = query.compile(dialect=postgresql.dialect())
    statement = str(compiled)
    assert "FOR UPDATE OF evaluation_jobs SKIP LOCKED" in statement
    assert (
        "evaluation_jobs.status =" in statement and "queued" in compiled.params.values()
    )
    assert "evaluation_jobs.claim_token IS NULL" in statement
    assert "evaluation_jobs.worker_id IS NULL" in statement
    assert "evaluation_jobs.lease_expires_at IS NULL" in statement
    assert (
        "evaluation_jobs.attempt_count <" in statement and 3 in compiled.params.values()
    )
    assert "NOT (EXISTS (SELECT evaluation_results.job_id" in " ".join(
        statement.split()
    )
    assert "evaluation_jobs.next_attempt_at <= clock_timestamp()" in statement
    assert "evaluation_outbox.next_reconciliation_at <= clock_timestamp()" in statement
    assert "evaluation_outbox.published_at <= clock_timestamp() -" in statement
    assert timedelta(seconds=300) in compiled.params.values()
    assert (
        "evaluation_outbox.delivery_generation = evaluation_jobs.delivery_generation"
        in statement
    )
    assert (
        "evaluation_outbox.dispatch_lease_expires_at <= clock_timestamp()" in statement
    )
    assert compiled.params["param_1"] == 7


def test_reservation_rotates_tokens_and_locks_outbox_after_job():
    session = Mock()
    items = [reservation(), reservation()]
    events = [outbox(item) for item in items]
    session.execute.return_value.all.return_value = [
        SimpleNamespace(
            id=i.envelope.job_id, state_version=i.job_version, delivery_generation=1
        )
        for i in items
    ]
    session.scalars.return_value.one_or_none.side_effect = events
    session.refresh.side_effect = lambda event, attribute_names: setattr(
        event, "dispatch_lease_expires_at", NOW + timedelta(seconds=30)
    )
    result = repository.reserve_batch(session, "reconciler", 2, 30, 300, 3)
    assert len(result) == 2 and result[0].token != result[1].token
    assert all(new.token != old.token for new, old in zip(result, items))
    for call in session.scalars.call_args_list:
        assert "FOR UPDATE SKIP LOCKED" in sql(call.args[0])
        assert "evaluation_outbox" in sql(call.args[0])
    assert (
        session.execute.call_args_list[2].args[0]._for_update_arg.of[0].name
        == "evaluation_jobs"
    )
    assert session.flush.call_count == 2


def test_owned_lookup_checks_job_before_outbox_and_rejects_changed_job():
    session = Mock()
    session.scalar.return_value = None
    assert repository.lock_owned(session, reservation(), 300, 3) is None
    session.scalars.assert_not_called()
    query = session.scalar.call_args.args[0]
    assert "state_version =" in sql(query) and "delivery_generation =" in sql(query)
    assert "FOR UPDATE SKIP LOCKED" in sql(query)


def test_rearming_sql_rechecks_token_expiry_publication_generation_and_identity():
    session = Mock()
    session.execute.return_value.scalar_one_or_none.return_value = uuid4()
    item = reservation()
    assert repository.update_owned(
        session,
        item,
        300,
        {
            "published_at": None,
            "dispatch_token": None,
            "redelivery_count": EvaluationOutbox.redelivery_count + 1,
        },
    )
    query = session.execute.call_args.args[0]
    compiled = query.compile(dialect=postgresql.dialect())
    assignments, where = str(compiled).split("WHERE", 1)
    for guard in (
        "dispatch_token =",
        "dispatcher_id =",
        "published_at =",
        "delivery_generation =",
        "job_id =",
        "schema_version =",
        "dispatch_lease_expires_at > clock_timestamp()",
    ):
        assert guard in where
    assert (
        item.token in compiled.params.values()
        and item.published_at in compiled.params.values()
    )
    assert (
        "evaluation_jobs" not in assignments
        and "delivery_generation=" not in assignments
    )
    session.commit.assert_not_called()

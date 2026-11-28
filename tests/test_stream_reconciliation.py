"""Read-only Redis observation and bounded orchestration, without live services."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from redis.exceptions import ConnectionError, ResponseError, TimeoutError
from sqlalchemy.exc import OperationalError

from llm_eval.dispatch.inspection import Observation, RedisStreamInspector, stream_id
from llm_eval.dispatch.reconciliation import OutboxReconciler
from llm_eval.services.reconciliation import ReconciliationService
from llm_eval.worker.consumer import WorkerSettings
from tests.test_reconciliation import Sessions, reservation


@pytest.fixture
def inspection():
    item = reservation()
    client = Mock(spec=["xinfo_groups", "xrange", "xpending_range"])
    client.xinfo_groups.return_value = [
        {"name": "workers", "last-delivered-id": "123-0"}
    ]
    client.xrange.return_value = [("123-0", item.envelope.stream_fields())]
    client.xpending_range.return_value = []
    inspector = RedisStreamInspector(
        client,
        WorkerSettings(worker_id="unused", stream="test:stream", group="workers"),
    )
    return item, client, inspector


@pytest.mark.parametrize(
    "category",
    ["pending", "undelivered", "acknowledged", "missing", "unknown", "group"],
)
def test_observation_categories(inspection, category):
    item, client, inspector = inspection
    expected = Observation.ACKNOWLEDGED
    if category == "pending":
        client.xpending_range.return_value = [
            {
                "message_id": "123-0",
                "consumer": "worker",
                "time_since_delivered": 0,
                "times_delivered": 1,
            }
        ]
        expected = Observation.PENDING
    elif category == "undelivered":
        client.xinfo_groups.return_value[0]["last-delivered-id"] = "122-99"
        expected = Observation.UNDELIVERED
    elif category == "missing":
        client.xrange.return_value = []
        expected = Observation.MISSING
    elif category == "unknown":
        item = replace(item, redis_message_id=None)
        expected = Observation.UNKNOWN_ID
    elif category == "group":
        client.xinfo_groups.return_value = []
        expected = Observation.MISSING_GROUP
    assert inspector.inspect(item) is expected
    if category in {"unknown", "group"}:
        client.xrange.assert_not_called()
        client.xpending_range.assert_not_called()
    else:
        client.xrange.assert_called_once_with(
            "test:stream", min="123-0", max="123-0", count=1
        )


@pytest.mark.parametrize(
    "response",
    [
        None,
        {},
        [None],
        [{"name": 1}],
        [{"name": "workers"}],
        [{"name": "workers", "last-delivered-id": "bad"}],
        [{"name": "workers", "last-delivered-id": "0-0"}] * 2,
        [{"name": "other"}] * 101,
    ],
)
def test_malformed_group_metadata(inspection, response):
    item, client, inspector = inspection
    client.xinfo_groups.return_value = response
    assert inspector.inspect(item) is Observation.UNCERTAIN
    client.xrange.assert_not_called()


@pytest.mark.parametrize(
    "response", [None, {}, [None], [("wrong", {})], [("123-0", {})]]
)
def test_malformed_or_wrong_envelope(inspection, response):
    item, client, inspector = inspection
    client.xrange.return_value = response
    assert inspector.inspect(item) is Observation.UNCERTAIN
    client.xpending_range.assert_not_called()


@pytest.mark.parametrize(
    "response", [None, {}, [None], [{}], [{"message_id": "124-0"}]]
)
def test_malformed_pending_metadata(inspection, response):
    item, client, inspector = inspection
    client.xpending_range.return_value = response
    assert inspector.inspect(item) is Observation.UNCERTAIN


@pytest.mark.parametrize("command", ["xinfo_groups", "xrange", "xpending_range"])
@pytest.mark.parametrize(
    "error,expected",
    [
        (ConnectionError("private"), Observation.UNAVAILABLE),
        (TimeoutError("private"), Observation.UNAVAILABLE),
        (ResponseError("NOGROUP No such group"), Observation.MISSING_GROUP),
        (ResponseError("WRONGTYPE private"), Observation.UNCERTAIN),
    ],
)
def test_redis_errors_are_safe_observations(inspection, command, error, expected):
    item, client, inspector = inspection
    getattr(client, command).side_effect = error
    assert inspector.inspect(item) is expected


@pytest.mark.parametrize(
    "value", [None, b"1-0", "-1-0", "1", "１-0", "1-2-3", "18446744073709551616-0"]
)
def test_invalid_stream_ids(value):
    with pytest.raises(ValueError):
        stream_id(value)


@pytest.mark.parametrize("observation", list(Observation))
def test_reconciliation_decision_and_conditional_write(observation):
    item = reservation()
    service = Mock(spec=ReconciliationService)
    service.reserve_batch.return_value = [item]
    service.revalidate.return_value = True
    service.rearm.return_value = service.release.return_value = (
        service.defer.return_value
    ) = True
    inspector = Mock()
    inspector.inspect.return_value = observation
    report = OutboxReconciler(service, inspector).reconcile_once()
    target = (
        "rearm"
        if observation
        in {Observation.MISSING, Observation.UNKNOWN_ID, Observation.ACKNOWLEDGED}
        else "release"
        if observation in {Observation.PENDING, Observation.UNDELIVERED}
        else "defer"
    )
    getattr(service, target).assert_called_once_with(item)
    for other in {"rearm", "release", "defer"} - {target}:
        getattr(service, other).assert_not_called()
    assert report.reserved == 1 and report.lost_reservations == 0


def test_stale_reservation_not_inspected():
    service, inspector = Mock(), Mock()
    service.reserve_batch.return_value = [reservation()]
    service.revalidate.return_value = False
    report = OutboxReconciler(service, inspector).reconcile_once()
    assert report.lost_reservations == 1
    inspector.inspect.assert_not_called()


@pytest.mark.parametrize(
    "observation", [Observation.MISSING, Observation.PENDING, Observation.UNAVAILABLE]
)
def test_worker_or_new_owner_race_rejects_final_write(observation):
    service, inspector = Mock(), Mock()
    service.reserve_batch.return_value = [reservation()]
    service.revalidate.return_value = True
    service.rearm.return_value = service.release.return_value = (
        service.defer.return_value
    ) = False
    inspector.inspect.return_value = observation
    report = OutboxReconciler(service, inspector).reconcile_once()
    assert report.lost_reservations == 1
    assert report.rearmed == report.cooled_down == report.deferred == 0


@pytest.mark.parametrize("stage", ["reserve_batch", "revalidate", "rearm"])
def test_database_uncertainty_stops_cycle(stage):
    service, inspector = Mock(), Mock()
    service.reserve_batch.return_value = [reservation(), reservation()]
    service.revalidate.return_value = True
    inspector.inspect.return_value = Observation.MISSING
    getattr(service, stage).side_effect = OperationalError("private", {}, Exception())
    with pytest.raises(OperationalError):
        OutboxReconciler(service, inspector).reconcile_once()
    assert inspector.inspect.call_count == (1 if stage == "rearm" else 0)


def test_real_service_closes_sessions_before_redis(monkeypatch):
    from llm_eval.persistence import reconciliation as repository
    from llm_eval.services.reconciliation import ReconciliationSettings

    sessions = Sessions()
    item = reservation()
    monkeypatch.setattr(repository, "reserve_batch", lambda *args: [item])
    monkeypatch.setattr(
        repository, "lock_owned", lambda *args: SimpleNamespace(redelivery_count=0)
    )
    monkeypatch.setattr(repository, "update_owned", lambda *args: True)
    service = ReconciliationService(
        sessions, ReconciliationSettings(reconciler_id=item.owner)
    )
    inspector = Mock()

    def inspect(claim):
        assert not sessions.active
        assert claim is item
        return Observation.MISSING

    inspector.inspect.side_effect = inspect
    assert OutboxReconciler(service, inspector).reconcile_once().rearmed == 1
    assert not sessions.active


def test_concurrent_cycles_use_distinct_database_reservations():
    barrier = Barrier(2)
    items = [reservation(), reservation()]
    services = [Mock(), Mock()]

    def run(index):
        service = services[index]
        service.reserve_batch.return_value = [items[index]]
        service.revalidate.return_value = service.rearm.return_value = True
        inspector = Mock()

        def observe(item):
            barrier.wait(timeout=3)
            return Observation.MISSING

        inspector.inspect.side_effect = observe
        return OutboxReconciler(service, inspector).reconcile_once()

    with ThreadPoolExecutor(max_workers=2) as pool:
        reports = list(pool.map(run, range(2)))
    assert [report.rearmed for report in reports] == [1, 1]
    for service, item in zip(services, items):
        service.rearm.assert_called_once_with(item)


def test_empty_and_bounded_batch():
    service, inspector = Mock(), Mock()
    service.reserve_batch.return_value = []
    assert OutboxReconciler(service, inspector).reconcile_once().reserved == 0
    inspector.inspect.assert_not_called()
    items = [reservation() for _ in range(3)]
    service.reserve_batch.return_value = items
    service.revalidate.return_value = service.release.return_value = True
    inspector.inspect.return_value = Observation.PENDING
    report = OutboxReconciler(service, inspector).reconcile_once()
    assert report.reserved == report.cooled_down == 3
    assert inspector.inspect.call_count == 3
    # No polling loop or refill after the one configured reservation batch.
    assert service.reserve_batch.call_count == 2


@pytest.mark.parametrize(
    "groups",
    [
        None,
        {},
        [None],
        [{}],
        [{"name": b"workers"}],
        [{"name": "workers"}],
        [{"name": "workers", "last-delivered-id": "bad"}],
        [{"name": "workers", "last-delivered-id": "0-0"}] * 2,
        [{"name": "other", "last-delivered-id": "0-0"}] * 101,
    ],
)
def test_malformed_group_metadata_is_uncertain(inspection, groups):
    item, client, inspector = inspection
    client.xinfo_groups.return_value = groups
    assert inspector.inspect(item) is Observation.UNCERTAIN
    client.xrange.assert_not_called()


@pytest.mark.parametrize(
    "rows", [None, {}, [("124-0", {})], [("123-0", {})], [["123-0"]], [None]]
)
def test_malformed_or_unrelated_stream_entries_are_uncertain(inspection, rows):
    item, client, inspector = inspection
    client.xrange.return_value = rows
    assert inspector.inspect(item) is Observation.UNCERTAIN


def test_targeted_commands_and_identifier_only_envelope(inspection):
    item, client, inspector = inspection
    assert inspector.inspect(item) is Observation.ACKNOWLEDGED
    client.xinfo_groups.assert_called_once_with("test:stream")
    client.xrange.assert_called_once_with(
        "test:stream", min="123-0", max="123-0", count=1
    )
    client.xpending_range.assert_called_once_with(
        "test:stream", "workers", "123-0", "123-0", 1
    )
    assert {call[0] for call in client.mock_calls} == {
        "xinfo_groups",
        "xrange",
        "xpending_range",
    }
    fields = item.envelope.stream_fields()
    fields["event_id"] = str(reservation().envelope.event_id)
    client.xrange.return_value = [("123-0", fields)]
    assert inspector.inspect(item) is Observation.UNCERTAIN


def test_unknown_id_does_not_scan_stream(inspection):
    item, client, inspector = inspection
    assert (
        inspector.inspect(replace(item, redis_message_id=None))
        is Observation.UNKNOWN_ID
    )
    client.xrange.assert_not_called()
    client.xpending_range.assert_not_called()


def test_missing_stream_does_not_create_group(inspection):
    item, client, inspector = inspection
    client.xinfo_groups.side_effect = ResponseError("no such key")
    assert inspector.inspect(item) is Observation.MISSING_GROUP
    assert len(client.mock_calls) == 1

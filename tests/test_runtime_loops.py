"""Deterministic loop tests with fake services; no database/Redis connections."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event, current_thread
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
import pytest
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.exc import IntegrityError, OperationalError, ProgrammingError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from llm_eval.runtime import cli, loops, runner
from llm_eval.runtime.config import RuntimeRole, RuntimeSettings
from llm_eval.runtime.control import StopToken
from tests.test_runtime import valid


@pytest.fixture(autouse=True)
def clear_environment(monkeypatch):
    for key in os.environ:
        if key.startswith("LLM_EVAL_RUNTIME_"):
            monkeypatch.delenv(key)


class CountedStop(StopToken):
    def __init__(self, iterations):
        super().__init__()
        self.iterations = iterations
        self.waits = []

    def wait(self, seconds):
        assert 0.05 <= seconds <= 30
        self.waits.append(seconds)
        if len(self.waits) >= self.iterations:
            self.request()
        return self.requested


def test_dispatcher_repeats_and_pauses_after_idle_or_work():
    dispatcher = Mock()
    dispatcher.dispatch_once.side_effect = [
        SimpleNamespace(published=n) for n in (0, 2, 0)
    ]
    stop = CountedStop(3)
    loops.run_dispatcher(valid(role="dispatcher"), dispatcher, stop)
    assert dispatcher.dispatch_once.call_count == 3
    assert stop.waits == [0.5, 0.05, 0.5]


@pytest.mark.parametrize("role", ["dispatcher", "maintenance"])
@pytest.mark.parametrize("problem", ["disabled", "authorization", "wrong_role"])
def test_authorization_is_required_before_loop(role, problem):
    settings = valid(role=role)
    if problem == "disabled":
        settings = RuntimeSettings(role=role)
    elif problem == "authorization":
        settings = settings.model_copy(update={"authorization": "none"})
    else:
        settings = valid(role="worker")
    operation = Mock()
    with pytest.raises(ValueError):
        if role == "dispatcher":
            loops.run_dispatcher(settings, operation, StopToken())
        else:
            loops.run_maintenance(settings, operation, operation, StopToken())
    assert operation.mock_calls == []


def test_dispatcher_shutdown_before_start_or_during_operation():
    operation = Mock()
    stop = CountedStop(1)
    stop.request()
    loops.run_dispatcher(valid(role="dispatcher"), operation, stop)
    operation.dispatch_once.assert_not_called()
    stop = CountedStop(1)
    operation.dispatch_once.side_effect = lambda: (
        stop.request(),
        SimpleNamespace(published=0),
    )[1]
    loops.run_dispatcher(valid(role="dispatcher"), operation, stop)
    assert operation.dispatch_once.call_count == 1 and stop.waits == []


def test_backoff_resets_after_success_and_caps():
    dispatcher = Mock()
    dispatcher.dispatch_once.side_effect = [
        RedisConnectionError("private"),
        RedisConnectionError("private"),
        SimpleNamespace(published=0),
        RedisConnectionError("private"),
        RedisConnectionError("private"),
        RedisConnectionError("private"),
    ]
    stop = CountedStop(6)
    loops.run_dispatcher(
        valid(role="dispatcher", outage_backoff_cap_seconds=3),
        dispatcher,
        stop,
        jitter=lambda low, high: high,
    )
    assert stop.waits == [1, 2, 0.5, 1, 2, 3]


@pytest.mark.parametrize("value", [-1, 0, float("nan"), float("inf"), 100])
def test_invalid_jitter_rejected(value):
    with pytest.raises(ValueError):
        loops.outage_delay(valid(), 1, lambda low, high: value)


@pytest.mark.parametrize(
    "state,expected",
    [
        ("08006", True),
        ("57P01", True),
        ("55P03", True),
        ("40001", True),
        ("40P01", True),
        ("53300", True),
        ("28P01", False),
        ("23505", False),
        ("42P01", False),
    ],
)
def test_database_transience_is_narrow(state, expected):
    error = OperationalError("private SQL", {}, SimpleNamespace(sqlstate=state))
    assert loops.transient(error) is expected


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("private"),
        IntegrityError("private", {}, Exception()),
        ProgrammingError("private", {}, Exception()),
        OperationalError("private", {}, Exception()),
    ],
)
def test_programming_errors_are_fatal_not_outages(error):
    dispatcher = Mock()
    dispatcher.dispatch_once.side_effect = error
    stop = CountedStop(1)
    with pytest.raises(loops.RuntimeLoopError) as caught:
        loops.run_dispatcher(valid(role="dispatcher"), dispatcher, stop)
    assert str(caught.value) == "Runtime operation failed."
    assert stop.waits == []


def test_network_operational_and_pool_errors_are_transient():
    assert loops.transient(
        OperationalError("private", {}, psycopg.OperationalError("private"))
    )
    assert loops.transient(PoolTimeoutError("private"))


@pytest.mark.parametrize("outage", [False, True])
def test_shutdown_interrupts_real_idle_or_backoff(outage):
    entered = Event()

    class NotifyingStop(StopToken):
        def wait(self, seconds):
            entered.set()
            return super().wait(seconds)

    stop = NotifyingStop()
    operation = Mock()
    if outage:
        operation.dispatch_once.side_effect = RedisConnectionError("private")
    else:
        operation.dispatch_once.return_value = SimpleNamespace(published=0)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(
            loops.run_dispatcher,
            valid(role="dispatcher", wait_seconds=30),
            operation,
            stop,
            jitter=lambda low, high: high,
        )
        try:
            assert entered.wait(timeout=2)
        finally:
            stop.request()
        pending.result(timeout=2)
    assert operation.dispatch_once.call_count == 1


def test_slow_redis_does_not_block_lease_recovery():
    inspecting, release, recovered = Event(), Event(), Event()
    stop = StopToken()
    recovery, reconciler = Mock(), Mock()
    threads = []

    def inspect():
        threads.append(current_thread())
        inspecting.set()
        assert release.wait(timeout=3)
        raise RedisConnectionError("private")

    def recover():
        threads.append(current_thread())
        if inspecting.is_set():
            recovered.set()
        return []

    recovery.recover_once.side_effect = recover
    reconciler.reconcile_once.side_effect = inspect
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(
            loops.run_maintenance,
            valid(role="maintenance", recovery_interval_seconds=0.05),
            recovery,
            reconciler,
            stop,
        )
        try:
            assert inspecting.wait(timeout=2)
            assert recovered.wait(timeout=2)
        finally:
            stop.request()
            release.set()
        pending.result(timeout=3)
    assert all(not thread.daemon and not thread.is_alive() for thread in threads)


def test_maintenance_schedules_and_backoff_are_independent():
    stop = StopToken()
    both_waiting = Event()
    waits = {}
    from threading import Lock

    lock = Lock()

    class RecordingStop(StopToken):
        @property
        def requested(self):
            return stop.requested

        def request(self):
            stop.request()

        def wait(self, seconds):
            with lock:
                waits[current_thread().name] = seconds
                if len(waits) == 2:
                    both_waiting.set()
            return stop.wait(30)

    recovery, reconciler = Mock(), Mock()
    reconciler.reconcile_once.side_effect = RedisConnectionError("private")
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            loops.run_maintenance,
            valid(role="maintenance", recovery_interval_seconds=7),
            recovery,
            reconciler,
            RecordingStop(),
            jitter=lambda low, high: high,
        )
        try:
            assert both_waiting.wait(timeout=2)
            assert waits == {
                "llm-eval-lease-recovery": 7,
                "llm-eval-outbox-reconciliation": 1,
            }
        finally:
            stop.request()
        future.result(timeout=2)
    assert recovery.recover_once.call_count == reconciler.reconcile_once.call_count == 1


def test_maintenance_fatal_error_stops_and_joins():
    recovery, reconciler = Mock(), Mock()
    recovery.recover_once.side_effect = IntegrityError("private", {}, Exception())
    stop = StopToken()
    with pytest.raises(loops.RuntimeLoopError, match="Maintenance runtime failed"):
        loops.run_maintenance(valid(role="maintenance"), recovery, reconciler, stop)
    assert stop.requested


@pytest.mark.parametrize(
    "field,value",
    [
        ("dispatcher_batch_size", 0),
        ("recovery_batch_size", 101),
        ("reconciliation_batch_size", True),
        ("recovery_interval_seconds", 0),
        ("reconciliation_interval_seconds", float("inf")),
        ("outage_backoff_cap_seconds", 31),
    ],
)
def test_loop_settings_are_bounded(field, value):
    with pytest.raises(ValidationError):
        valid(**{field: value})


@pytest.fixture
def runtime_resources(monkeypatch):
    engine, publisher, client, dispatch, recover, reconcile = (Mock() for _ in range(6))
    client.info.return_value = {"run_id": "a" * 40}
    publisher.client = client
    monkeypatch.setattr(runner, "validate_resources", Mock())
    monkeypatch.setattr(runner, "create_engine", Mock(return_value=engine))
    monkeypatch.setattr(runner, "build_session_factory", Mock(return_value="sessions"))
    monkeypatch.setattr(runner, "RedisStreamPublisher", Mock(return_value=publisher))
    monkeypatch.setattr(runner, "build_redis_client", Mock(return_value=client))
    monkeypatch.setattr(runner, "OutboxDispatcher", Mock(return_value=dispatch))
    monkeypatch.setattr(runner, "RecoveryService", Mock(return_value=recover))
    monkeypatch.setattr(runner, "OutboxReconciler", Mock(return_value=reconcile))
    return engine, publisher, client, dispatch, recover, reconcile


@pytest.mark.parametrize("role", ["dispatcher", "maintenance"])
@pytest.mark.parametrize("failure", [False, True])
def test_runner_wires_bounded_services_and_cleans_up(
    runtime_resources, monkeypatch, role, failure
):
    engine, publisher, client, dispatch, recover, reconcile = runtime_resources
    stop = StopToken()

    def run(settings, *args):
        assert settings.role == role
        assert args[-1] is stop
        if role == "dispatcher":
            args[0].dispatch_once()
        else:
            args[0].recover_once()
            args[1].reconcile_once()
        if failure:
            raise RuntimeError("private")

    monkeypatch.setattr(
        runner, "run_dispatcher" if role == "dispatcher" else "run_maintenance", run
    )
    if failure:
        with pytest.raises(RuntimeError):
            runner.run_runtime(valid(role=role), stop)
    else:
        runner.run_runtime(valid(role=role), stop)
    assert runner.create_engine.call_args.kwargs["pool_size"] == (
        2 if role == "maintenance" else 1
    )
    assert runner.create_engine.call_args.kwargs["max_overflow"] == 0
    (publisher if role == "dispatcher" else client).close.assert_called_once()
    engine.dispose.assert_called_once()
    if role == "dispatcher":
        assert (
            runner.DispatcherSettings.model_validate(
                runner.OutboxDispatcher.call_args.args[2]
            ).batch_size
            == 10
        )


def test_runner_no_resources_when_disabled_stopped_or_worker(runtime_resources):
    with pytest.raises(ValueError):
        runner.run_runtime(RuntimeSettings(role="dispatcher"), StopToken())
    with pytest.raises(ValueError):
        runner.run_runtime(RuntimeSettings(role="worker"), StopToken())
    stop = StopToken()
    stop.request()
    runner.run_runtime(valid(role="dispatcher"), stop)
    runner.create_engine.assert_not_called()
    runner.validate_resources.assert_not_called()


def test_preflight_failure_prevents_writable_resources(runtime_resources):
    runner.validate_resources.side_effect = RuntimeError("private")
    with pytest.raises(RuntimeError):
        runner.run_runtime(valid(role="dispatcher"), StopToken())
    runner.create_engine.assert_not_called()


def test_constructor_failure_disposes_engine(runtime_resources):
    runner.RedisStreamPublisher.side_effect = RuntimeError("private")
    with pytest.raises(RuntimeError):
        runner.run_runtime(valid(role="dispatcher"), StopToken())
    runtime_resources[0].dispose.assert_called_once()


def test_identity_change_stops_before_dispatch(runtime_resources, monkeypatch):
    runtime_resources[2].info.return_value = {"run_id": "b" * 40}
    monkeypatch.setattr(
        runner,
        "run_dispatcher",
        lambda settings, checked, stop: checked.dispatch_once(),
    )
    with pytest.raises(runner.RuntimeValidationError):
        runner.run_runtime(valid(role="dispatcher"), StopToken())
    runtime_resources[3].dispatch_once.assert_not_called()
    runtime_resources[0].dispose.assert_called_once()


def test_cli_run_disabled_is_safe(monkeypatch, capsys, runtime_resources):
    assert cli.role_main(RuntimeRole.DISPATCHER, ["--run"]) == 2
    assert "private" not in capsys.readouterr().err
    runner.create_engine.assert_not_called()


@pytest.mark.parametrize("value", ["01", "1.0", "true", "-1", "101", True])
def test_invalid_batch_environment_values_rejected(value):
    with pytest.raises(ValidationError):
        valid(dispatcher_batch_size=value)


def test_all_batch_limits_parse_environment(monkeypatch):
    for field in (
        "dispatcher_batch_size",
        "recovery_batch_size",
        "reconciliation_batch_size",
    ):
        monkeypatch.setenv("LLM_EVAL_RUNTIME_" + field.upper(), "7")
    settings = valid()
    assert (
        settings.dispatcher_batch_size
        == settings.recovery_batch_size
        == settings.reconciliation_batch_size
        == 7
    )


@pytest.mark.parametrize("error_type", ["AuthenticationError", "AuthorizationError"])
def test_redis_credentials_and_permissions_are_not_temporary(error_type):
    from redis import exceptions

    assert not loops.transient(getattr(exceptions, error_type)("private"))


def test_worker_run_mode_requires_explicit_authorization(monkeypatch):
    assert cli.role_main(RuntimeRole.WORKER, ["--run"]) == 2


def test_shutdown_requested_before_resources_opens_nothing(runtime_resources):
    stop = StopToken()
    stop.request()
    runner.run_runtime(valid(role="dispatcher"), stop)
    runner.validate_resources.assert_not_called()
    runner.create_engine.assert_not_called()


def test_resource_validation_failure_does_not_build_processing_resources(
    runtime_resources,
):
    runner.validate_resources.side_effect = RuntimeError("private-secret")
    with pytest.raises(loops.RuntimeLoopError) as caught:
        runner.run_runtime(valid(role="dispatcher"), StopToken())
    assert "private" not in str(caught.value)
    runner.create_engine.assert_not_called()


def test_transport_construction_failure_disposes_engine(runtime_resources):
    engine, _, _, _, _, _ = runtime_resources
    runner.RedisStreamPublisher.side_effect = RuntimeError("private")
    with pytest.raises(loops.RuntimeLoopError):
        runner.run_runtime(valid(role="dispatcher"), StopToken())
    engine.dispose.assert_called_once()


def test_runtime_checks_identity_before_publication(runtime_resources, monkeypatch):
    engine, publisher, client, dispatch, _, _ = runtime_resources
    client.info.return_value = {"run_id": "b" * 40}

    def first(settings, operation, stop):
        operation.dispatch_once()

    monkeypatch.setattr(runner, "run_dispatcher", first)
    with pytest.raises(runner.RuntimeValidationError, match="identity mismatch"):
        runner.run_runtime(valid(role="dispatcher"), StopToken())
    dispatch.dispatch_once.assert_not_called()
    publisher.close.assert_called_once()
    engine.dispose.assert_called_once()


def test_runner_batch_limits_and_pool_sizes(runtime_resources, monkeypatch):
    monkeypatch.setattr(runner, "run_dispatcher", Mock())
    monkeypatch.setattr(runner, "run_maintenance", Mock())
    runner.run_runtime(valid(role="dispatcher", dispatcher_batch_size=7), StopToken())
    assert runner.create_engine.call_args.kwargs["pool_size"] == 1
    assert runner.OutboxDispatcher.call_args.args[2].batch_size == 7
    runner.run_runtime(
        valid(role="maintenance", recovery_batch_size=8, reconciliation_batch_size=9),
        StopToken(),
    )
    assert runner.create_engine.call_args.kwargs["pool_size"] == 2
    assert runner.RecoveryService.call_args.args[1].batch_size == 8
    assert runner.OutboxReconciler.call_args.args[0].settings.batch_size == 9
    first_identity = runner.OutboxDispatcher.call_args.args[2].dispatcher_id
    second_identity = runner.OutboxReconciler.call_args.args[0].settings.reconciler_id
    assert first_identity != second_identity


def test_cleanup_failure_remains_safe_and_disposes_engine(
    runtime_resources, monkeypatch
):
    engine, publisher, _, _, _, _ = runtime_resources
    monkeypatch.setattr(runner, "run_dispatcher", Mock())
    publisher.close.side_effect = RuntimeError("private")
    with pytest.raises(loops.RuntimeLoopError, match="cleanup failed") as caught:
        runner.run_runtime(valid(role="dispatcher"), StopToken())
    assert "private" not in str(caught.value)
    engine.dispose.assert_called_once()


def test_shutdown_before_maintenance_does_not_invoke_services():
    stop = StopToken()
    stop.request()
    recovery, reconciliation = Mock(), Mock()
    loops.run_maintenance(valid(role="maintenance"), recovery, reconciliation, stop)
    recovery.recover_once.assert_not_called()
    reconciliation.reconcile_once.assert_not_called()


def test_loop_wait_occurs_after_real_dispatcher_session_closes(monkeypatch):
    from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
    from llm_eval.persistence import outbox
    from tests.test_dispatcher import Sessions

    sessions = Sessions()
    monkeypatch.setattr(outbox, "claim_due", Mock(return_value=[]))

    class CheckedWait(CountedStop):
        def wait(self, seconds):
            assert not sessions.active
            assert sessions.events[-2:] == ["commit", "close"]
            return super().wait(seconds)

    stop = CheckedWait(2)
    dispatcher = OutboxDispatcher(
        sessions, Mock(), DispatcherSettings(dispatcher_id="unit")
    )
    loops.run_dispatcher(valid(role="dispatcher"), dispatcher, stop)
    assert sessions.events == ["begin", "commit", "close"] * 2
    assert stop.waits == [0.5, 0.5]

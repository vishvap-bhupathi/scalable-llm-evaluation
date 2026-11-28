"""Isolated bounded runtime checks; gated separately from ordinary test runs."""

import os
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from llm_eval.db.models import EvaluationJob, EvaluationOutbox
from llm_eval.dispatch.inspection import RedisStreamInspector
from llm_eval.dispatch.publisher import RedisSettings, RedisStreamPublisher
from llm_eval.dispatch.reconciliation import OutboxReconciler
from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
from llm_eval.runtime import runner
from llm_eval.runtime.config import RuntimeRole, RuntimeSettings
from llm_eval.runtime.control import StopToken
from llm_eval.runtime.loops import run_dispatcher, run_maintenance
from llm_eval.services.reconciliation import (
    ReconciliationService,
    ReconciliationSettings,
)
from llm_eval.services.recovery import RecoveryService
from llm_eval.worker.consumer import WorkerSettings
from tests.integration.test_reconciliation import (
    reconciliation_harness,  # noqa: F401 -- shared fixture
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_RUNTIME_LOOPS_INTEGRATION") != "1",
        reason="Runtime loop integration needs separate isolated-resource approval",
    ),
]


@pytest.fixture
def runtime_harness(reconciliation_harness):  # noqa: F811 -- pytest fixture
    engine, sessions, _, _, create = reconciliation_harness
    password = os.environ.get("LLM_EVAL_REDIS_INTEGRATION_PASSWORD")
    if not password:
        pytest.skip("Isolated Redis test credentials absent")
    stream = "llm-eval:test:runtime:" + uuid4().hex
    group = "runtime-test-" + uuid4().hex
    publisher = RedisStreamPublisher(
        RedisSettings(port=56380, password=password), stream
    )
    client = publisher.client
    owned = False
    try:
        assert client.ping() and not client.exists(stream)
        assert client.xgroup_create(stream, group, id="0", mkstream=True)
        owned = True
        settings = RuntimeSettings(
            role="dispatcher",
            enabled=True,
            environment="isolated_test",
            authorization="isolated-test-only",
            database_url=os.environ["LLM_EVAL_INTEGRATION_DATABASE_URL"],
            redis_port=56380,
            redis_password=password,
            expected_redis_run_id=client.info("server")["run_id"],
            stream=stream,
            group=group,
        )
        yield engine, sessions, create, publisher, settings
    finally:
        from threading import enumerate as active_threads

        try:
            assert not any(
                thread.name
                in {"llm-eval-lease-recovery", "llm-eval-outbox-reconciliation"}
                for thread in active_threads()
            ), "Test-owned maintenance thread remains"
        finally:
            try:
                if owned:
                    client.delete(stream)
            finally:
                publisher.close()


def test_bounded_dispatcher_loop_publishes_once(runtime_harness):
    engine, sessions, create, publisher, settings = runtime_harness
    job = create(published_at=None)
    stop = StopToken()
    dispatcher = OutboxDispatcher(
        sessions,
        publisher,
        DispatcherSettings(dispatcher_id="test-runtime", batch_size=1),
    )

    class Once:
        def dispatch_once(self):
            report = dispatcher.dispatch_once()
            assert engine.pool.checkedout() == 0
            stop.request()
            return report

    run_dispatcher(settings, Once(), stop)
    assert publisher.client.xlen(settings.stream) == 1
    with engine.connect() as c:
        assert c.scalar(
            select(EvaluationOutbox.redis_message_id).where(
                EvaluationOutbox.job_id == job.job_id
            )
        )
        assert (
            c.scalar(
                select(EvaluationJob.attempt_count).where(
                    EvaluationJob.id == job.job_id
                )
            )
            == 0
        )


def test_bounded_maintenance_threads_leave_consistent_state(runtime_harness):
    from threading import Barrier

    engine, sessions, _, publisher, settings = runtime_harness
    settings = settings.model_copy(update={"role": RuntimeRole.MAINTENANCE})
    stop = StopToken()
    barrier = Barrier(2)
    recovery = RecoveryService(sessions)
    reconciler = OutboxReconciler(
        ReconciliationService(
            sessions, ReconciliationSettings(reconciler_id="test-runtime")
        ),
        RedisStreamInspector(
            publisher.client,
            WorkerSettings(
                worker_id="test-runtime", stream=settings.stream, group=settings.group
            ),
        ),
    )

    class RecoveryOnce:
        def recover_once(self):
            result = recovery.recover_once()
            barrier.wait(timeout=5)
            stop.request()
            return result

    class ReconcileOnce:
        def reconcile_once(self):
            result = reconciler.reconcile_once()
            barrier.wait(timeout=5)
            stop.request()
            return result

    run_maintenance(settings, RecoveryOnce(), ReconcileOnce(), stop)
    assert engine.pool.checkedout() == 0
    with engine.connect() as c:
        assert c.scalar(select(func.count()).select_from(EvaluationJob)) == 0
    assert publisher.client.xlen(settings.stream) == 0


def test_runtime_entrypoint_closes_resources_after_one_cycle(
    runtime_harness, monkeypatch
):
    engine, _, _, publisher, settings = runtime_harness
    stop = StopToken()

    def bounded(settings, dispatcher, token):
        report = dispatcher.dispatch_once()
        assert report.claimed == 0
        token.request()

    monkeypatch.setattr(runner, "run_dispatcher", bounded)
    runner.run_runtime(settings, stop)
    assert stop.requested and engine.pool.checkedout() == 0
    assert publisher.client.xlen(settings.stream) == 0


def test_multiple_bounded_dispatch_iterations(runtime_harness):
    engine, sessions, create, publisher, settings = runtime_harness
    jobs = [create(published_at=None) for _ in range(3)]
    stop = StopToken()
    operation = OutboxDispatcher(
        sessions,
        publisher,
        DispatcherSettings(dispatcher_id="test-iterations", batch_size=1),
    )
    calls = []

    class Repeated:
        def dispatch_once(self):
            report = operation.dispatch_once()
            calls.append(report)
            assert engine.pool.checkedout() == 0
            if len(calls) == 3:
                stop.request()
            return report

    class NoWallClockWait(StopToken):
        @property
        def requested(self):
            return stop.requested

        def wait(self, seconds):
            assert 0.05 <= seconds <= 30 and engine.pool.checkedout() == 0
            return stop.requested

    run_dispatcher(settings, Repeated(), NoWallClockWait())
    assert [report.published for report in calls] == [1, 1, 1]
    assert publisher.client.xlen(settings.stream) == 3
    with engine.connect() as c:
        assert (
            c.scalar(
                select(func.count())
                .select_from(EvaluationJob)
                .where(
                    EvaluationJob.id.in_([job.job_id for job in jobs]),
                    EvaluationJob.attempt_count == 0,
                )
            )
            == 3
        )


@pytest.mark.parametrize("failure", [False, True])
def test_shutdown_interrupts_idle_or_outage_wait(runtime_harness, failure):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from redis.exceptions import ConnectionError as RedisConnectionError

    engine, sessions, _, publisher, settings = runtime_harness
    settings = settings.model_copy(
        update={"wait_seconds": 30, "outage_backoff_base_seconds": 30}
    )
    entered = Event()
    calls = []

    class WaitingStop(StopToken):
        def wait(self, seconds):
            assert seconds == 30 and engine.pool.checkedout() == 0
            entered.set()
            return super().wait(seconds)

    stop = WaitingStop()
    operation = OutboxDispatcher(
        sessions, publisher, DispatcherSettings(dispatcher_id="test-shutdown")
    )

    class Checked:
        def dispatch_once(self):
            calls.append(True)
            if failure:
                assert publisher.client.ping()
                raise RedisConnectionError("test-only unavailable transport")
            return operation.dispatch_once()

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(
            run_dispatcher, settings, Checked(), stop, jitter=lambda low, high: high
        )
        try:
            assert entered.wait(timeout=5)
        finally:
            stop.request()
        pending.result(timeout=5)
    assert calls == [True]
    assert publisher.client.xlen(settings.stream) == 0


@pytest.mark.parametrize("backend", ["database", "redis"])
def test_outage_backoff_resets_after_real_publication(runtime_harness, backend):
    import psycopg
    from redis.exceptions import ConnectionError as RedisConnectionError
    from sqlalchemy.exc import OperationalError

    engine, sessions, create, publisher, settings = runtime_harness
    create(published_at=None)
    create(published_at=None)
    stop = StopToken()
    delays, calls = [], []
    operation = OutboxDispatcher(
        sessions,
        publisher,
        DispatcherSettings(dispatcher_id="test-outage", batch_size=1),
    )

    class RecordedWait(StopToken):
        @property
        def requested(self):
            return stop.requested

        def wait(self, seconds):
            assert engine.pool.checkedout() == 0
            delays.append(seconds)
            return stop.requested

    class FaultBoundary:
        def dispatch_once(self):
            calls.append(True)
            if len(calls) in {1, 2, 4}:
                if backend == "database":
                    raise OperationalError(
                        "test-only disconnected database",
                        {},
                        psycopg.OperationalError("test-only network fault"),
                    )
                raise RedisConnectionError("test-only unavailable transport")
            report = operation.dispatch_once()
            assert report.published == 1
            if len(calls) == 5:
                stop.request()
            return report

    run_dispatcher(
        settings, FaultBoundary(), RecordedWait(), jitter=lambda low, high: high
    )
    assert delays == [1, 2, 0.05, 1]
    assert len(calls) == 5 and publisher.client.xlen(settings.stream) == 2


def test_redis_reconciliation_outage_does_not_stall_real_lease_recovery(
    runtime_harness,
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from redis.exceptions import ConnectionError as RedisConnectionError
    from sqlalchemy import update

    from llm_eval.db.models import EvaluationAttempt
    from llm_eval.dispatch.contracts import EventEnvelope
    from llm_eval.services.worker_jobs import WorkerJobService

    engine, sessions, create, publisher, settings = runtime_harness
    abandoned = create()
    inspection_job = create()
    with engine.connect() as c:
        event = c.execute(
            select(EvaluationOutbox).where(EvaluationOutbox.job_id == abandoned.job_id)
        ).one()
    envelope = EventEnvelope(
        event_id=event.id, job_id=abandoned.job_id, delivery_generation=1
    )
    WorkerJobService(sessions).claim_event(envelope, "test-expired-worker", 60)
    with engine.begin() as c:
        c.execute(
            update(EvaluationJob)
            .where(EvaluationJob.id == abandoned.job_id)
            .values(lease_expires_at=EvaluationJob.started_at)
        )
    entered, release, recovered = Event(), Event(), Event()
    stop = StopToken()
    service = RecoveryService(sessions)
    reconciler = OutboxReconciler(
        ReconciliationService(
            sessions, ReconciliationSettings(reconciler_id="test-blocked-reconcile")
        ),
        None,
    )

    class BlockedInspector:
        def inspect(self, reservation):
            assert reservation.envelope.job_id == inspection_job.job_id
            entered.set()
            assert release.wait(timeout=5)
            raise RedisConnectionError("test-only blocked Redis")

    reconciler.inspector = BlockedInspector()

    class Recovery:
        def recover_once(self):
            assert entered.wait(timeout=5)
            outcomes = service.recover_once()
            assert len(outcomes) == 1 and outcomes[0].outcome == "retry_scheduled"
            recovered.set()
            return outcomes

    settings = settings.model_copy(
        update={"role": RuntimeRole.MAINTENANCE, "recovery_interval_seconds": 30}
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(run_maintenance, settings, Recovery(), reconciler, stop)
        try:
            assert entered.wait(timeout=5) and recovered.wait(timeout=5)
            # Redis is still blocked, but recovery committed; inspection holds no
            # locks on its job/event. All locks below must succeed immediately.
            with engine.begin() as c:
                c.execute(
                    select(EvaluationJob.id)
                    .where(EvaluationJob.id == inspection_job.job_id)
                    .with_for_update(nowait=True)
                ).one()
                c.execute(
                    select(EvaluationOutbox.id)
                    .where(EvaluationOutbox.job_id == inspection_job.job_id)
                    .with_for_update(nowait=True)
                ).one()
                row = c.execute(
                    select(EvaluationJob).where(EvaluationJob.id == abandoned.job_id)
                ).one()
                assert (
                    row.status == "queued"
                    and row.delivery_generation == 2
                    and row.attempt_count == 1
                )
                assert (
                    c.scalar(
                        select(func.count())
                        .select_from(EvaluationOutbox)
                        .where(EvaluationOutbox.job_id == abandoned.job_id)
                    )
                    == 2
                )
                assert (
                    c.scalar(
                        select(EvaluationAttempt.status).where(
                            EvaluationAttempt.job_id == abandoned.job_id
                        )
                    )
                    == "abandoned"
                )
        finally:
            stop.request()
            release.set()
        pending.result(timeout=5)
    assert engine.pool.checkedout() == 0
    assert publisher.client.xlen(settings.stream) == 0


def test_shutdown_drains_claimed_batch_and_closes_process_resources(
    runtime_harness, monkeypatch
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    engine, _, create, publisher, settings = runtime_harness
    create(published_at=None)
    create(published_at=None)
    settings = settings.model_copy(update={"dispatcher_batch_size": 1})
    accepted, resume = Event(), Event()
    stop = StopToken()
    captured_engines = []
    actual_engine = runner.create_engine
    actual_publisher = runner.RedisStreamPublisher
    tag = "llm-eval-runtime-owned-" + uuid4().hex

    def build_engine(*args, **kwargs):
        kwargs["connect_args"]["application_name"] = tag
        owned = actual_engine(*args, **kwargs)
        captured_engines.append(owned)
        return owned

    def build_publisher(*args, **kwargs):
        owned = actual_publisher(*args, **kwargs)
        owned.client.client_setname(tag)
        original = owned.publish

        def blocked(envelope):
            accepted.set()
            assert resume.wait(timeout=5)
            return original(envelope)

        owned.publish = blocked
        return owned

    monkeypatch.setattr(runner, "create_engine", build_engine)
    monkeypatch.setattr(runner, "RedisStreamPublisher", build_publisher)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(runner.run_runtime, settings, stop)
        try:
            assert accepted.wait(timeout=5)
        finally:
            stop.request()
            resume.set()
        pending.result(timeout=5)
    assert publisher.client.xlen(settings.stream) == 1
    assert all(item.pool.checkedout() == 0 for item in captured_engines)
    assert not any(row.get("name") == tag for row in publisher.client.client_list())
    from sqlalchemy import text

    with engine.connect() as c:
        assert (
            c.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name=:tag"
                ),
                {"tag": tag},
            )
            == 0
        )
        assert (
            c.scalar(
                select(func.count())
                .select_from(EvaluationOutbox)
                .where(EvaluationOutbox.published_at.is_(None))
            )
            == 1
        )

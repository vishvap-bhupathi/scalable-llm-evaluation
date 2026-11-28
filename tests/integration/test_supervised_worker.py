"""Isolated parent/child worker tests; require explicit gated live approval."""

import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import func, select

from llm_eval.db.models import (
    EvaluationAttempt,
    EvaluationJob,
    EvaluationOutbox,
    EvaluationResult,
)
from llm_eval.dispatch.contracts import EventEnvelope
from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
from llm_eval.runtime import runner
from llm_eval.runtime.config import RuntimeRole
from llm_eval.runtime.control import StopToken
from llm_eval.services.worker_jobs import WorkerJobService
from llm_eval.worker import supervision
from llm_eval.worker.errors import ScoringCancelled
from tests.integration import test_runtime_loops as runtime_fixtures

runtime_harness = runtime_fixtures.runtime_harness
reconciliation_harness = runtime_fixtures.reconciliation_harness

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_SUPERVISED_WORKER_INTEGRATION") != "1",
        reason="Supervised worker requires separately approved isolated infrastructure",
    ),
]


@pytest.mark.parametrize("duplicate", [False, True])
def test_real_supervised_worker_persists_one_result(
    runtime_harness, monkeypatch, duplicate
):  # noqa: F811
    engine, sessions, create, publisher, settings = runtime_harness
    job = create(published_at=None)
    assert (
        OutboxDispatcher(
            sessions, publisher, DispatcherSettings(dispatcher_id="supervised-test")
        )
        .dispatch_once()
        .published
        == 1
    )
    if duplicate:
        with engine.connect() as c:
            row = c.execute(
                select(EvaluationOutbox).where(EvaluationOutbox.job_id == job.job_id)
            ).one()
        publisher.publish(
            EventEnvelope(event_id=row.id, job_id=job.job_id, delivery_generation=1)
        )
    stop = StopToken()

    def bounded(settings, worker, pending, token, check):
        try:
            check()
            assert worker.run_once().outcome == "completed"
            if duplicate:
                assert worker.run_once().outcome == "terminal"
        finally:
            token.request()

    monkeypatch.setattr(runner, "run_worker", bounded)
    runner.run_runtime(settings.model_copy(update={"role": RuntimeRole.WORKER}), stop)
    with engine.connect() as c:
        assert (
            c.scalar(select(EvaluationJob.status).where(EvaluationJob.id == job.job_id))
            == "completed"
        )
        assert (
            c.scalar(
                select(EvaluationResult.relevance_score).where(
                    EvaluationResult.job_id == job.job_id
                )
            )
            == 0
        )
        assert (
            c.scalar(
                select(func.count())
                .select_from(EvaluationAttempt)
                .where(EvaluationAttempt.job_id == job.job_id)
            )
            == 1
        )
    assert publisher.client.xpending(settings.stream, settings.group)["pending"] == 0


def test_committed_postgresql_heartbeat_releases_child_gate(
    runtime_harness, monkeypatch, spawn_probe
):  # noqa: F811
    from tests.support.scoring_faults import waits_for_heartbeat

    engine, sessions, create, publisher, settings = runtime_harness
    job = create(published_at=None)
    OutboxDispatcher(
        sessions, publisher, DispatcherSettings(dispatcher_id="supervised-heartbeat")
    ).dispatch_once()
    outputs = []
    renewed = []
    unlocked_checks = []
    real_context = supervision.multiprocessing.get_context("spawn")

    def process(**kwargs):
        outputs.append(kwargs["args"][1])
        return real_context.Process(**kwargs)

    monkeypatch.setattr(
        supervision.multiprocessing,
        "get_context",
        lambda method: SimpleNamespace(Process=process),
    )
    monkeypatch.setattr(supervision, "score_child", waits_for_heartbeat)
    heartbeat = WorkerJobService.heartbeat

    def renew(self, claim, seconds):
        with engine.connect() as c:
            before = c.execute(
                select(EvaluationJob).where(EvaluationJob.id == job.job_id)
            ).one()
        result = heartbeat(self, claim, seconds)
        with engine.connect() as c:
            after = c.execute(
                select(EvaluationJob).where(EvaluationJob.id == job.job_id)
            ).one()
        assert after.lease_expires_at > before.lease_expires_at
        assert after.lease_expires_at == result <= claim.execution_deadline
        assert after.state_version == before.state_version
        renewed.append(result)
        if Path(outputs[0] + ".ready").exists():
            Path(outputs[0] + ".release").touch(mode=0o600)
        return result

    monkeypatch.setattr(WorkerJobService, "heartbeat", renew)
    stop = StopToken()

    def bounded(settings, worker, pending, token, check):
        try:
            assert worker.run_once().outcome == "completed"
        finally:
            token.request()

    monkeypatch.setattr(runner, "run_worker", bounded)

    def unlocked(record):
        unlocked_checks.append(True)
        assert all(resource.pool.checkedout() == 0 for resource in spawn_probe.engines)
        with engine.begin() as c:
            c.execute(
                select(EvaluationJob.id)
                .where(EvaluationJob.id == job.job_id)
                .with_for_update(nowait=True)
            ).one()
            c.execute(
                select(EvaluationOutbox.id)
                .where(EvaluationOutbox.job_id == job.job_id)
                .with_for_update(nowait=True)
            ).one()
            assert c.scalar(select(func.count()).select_from(EvaluationResult)) == 0

    spawn_probe.on_ready = unlocked
    settings = settings.model_copy(
        update={"role": RuntimeRole.WORKER, "worker_heartbeat_seconds": 1}
    )
    runner.run_runtime(settings, stop)
    assert renewed and unlocked_checks
    with engine.connect() as c:
        row = c.execute(
            select(EvaluationAttempt).where(EvaluationAttempt.job_id == job.job_id)
        ).one()
        assert row.status == "completed" and row.heartbeat_at > row.started_at
    assert not Path(outputs[0]).exists()


def test_supervision_cancel_preserves_processing_and_pending(
    runtime_harness, monkeypatch
):  # noqa: F811
    engine, sessions, create, publisher, settings = runtime_harness
    job = create(published_at=None)
    OutboxDispatcher(
        sessions, publisher, DispatcherSettings(dispatcher_id="supervised-cancel")
    ).dispatch_once()
    stop = StopToken()

    def cancel(claim):
        raise ScoringCancelled("test cancellation boundary")

    def bounded(settings, worker, pending, token, check):
        worker.scoring = cancel
        try:
            assert worker.run_once().outcome == "abandoned"
        finally:
            token.request()

    monkeypatch.setattr(runner, "run_worker", bounded)
    runner.run_runtime(settings.model_copy(update={"role": RuntimeRole.WORKER}), stop)
    with engine.connect() as c:
        assert (
            c.scalar(select(EvaluationJob.status).where(EvaluationJob.id == job.job_id))
            == "processing"
        )
        assert c.scalar(select(func.count()).select_from(EvaluationResult)) == 0
    assert publisher.client.xpending(settings.stream, settings.group)["pending"] == 1


@pytest.fixture
def spawn_probe(monkeypatch):
    """Observe real children without adding unpicklable attributes before spawn."""
    import multiprocessing
    import stat
    from uuid import uuid4

    root = Path(__file__).resolve().parents[2]
    context = supervision.multiprocessing.get_context("spawn")
    real_wait = supervision.wait
    real_engine = runner.create_engine
    before = {child.pid for child in multiprocessing.active_children()}
    probe = SimpleNamespace(
        target=None,
        on_ready=None,
        on_join=None,
        on_engine=None,
        records=[],
        engines=[],
        tag="supervised-probe-" + uuid4().hex,
    )

    def create_engine(*args, **kwargs):
        kwargs["connect_args"] = {
            **kwargs.get("connect_args", {}),
            "application_name": probe.tag,
        }
        engine = real_engine(*args, **kwargs)
        probe.engines.append(engine)
        if probe.on_engine:
            probe.on_engine(engine)
        return engine

    def process(**kwargs):
        if probe.target:
            kwargs["target"] = probe.target
        assert kwargs["daemon"] is False
        assert len(kwargs["args"]) == 2 and all(
            isinstance(item, str) for item in kwargs["args"]
        )
        input_path, output_path = map(Path, kwargs["args"])
        assert not input_path.is_relative_to(root)
        assert stat.S_IMODE(input_path.stat().st_mode) == 0o600
        assert stat.S_IMODE(input_path.parent.stat().st_mode) == 0o700
        real = context.Process(**kwargs)
        record = SimpleNamespace(
            process=real,
            input=input_path,
            output=output_path,
            ready=False,
            closed=False,
            events=[],
            exitcode=None,
        )
        probe.records.append(record)

        class Proxy:
            def start(self):
                real.start()
                record.events.append("start")

            @property
            def sentinel(self):
                return real.sentinel

            @property
            def exitcode(self):
                return real.exitcode

            def is_alive(self):
                return real.is_alive()

            def terminate(self):
                record.events.append("terminate")
                real.terminate()

            def kill(self):
                record.events.append("kill")
                real.kill()

            def join(self, timeout):
                real.join(timeout)
                if not real.is_alive() and probe.on_join:
                    probe.on_join(record)

            def close(self):
                assert not real.is_alive()
                record.exitcode = real.exitcode
                for path in input_path.parent.iterdir():
                    if path.is_file():
                        assert stat.S_IMODE(path.stat().st_mode) == 0o600
                record.result_existed = output_path.exists()
                real.close()
                record.closed = True

        return Proxy()

    def observe(handles, timeout):
        if probe.records:
            record = probe.records[-1]
            if Path(str(record.output) + ".ready").exists() and not record.ready:
                record.ready = True
                if probe.on_ready:
                    probe.on_ready(record)
        return real_wait(handles, timeout)

    monkeypatch.setattr(
        supervision.multiprocessing,
        "get_context",
        lambda method: SimpleNamespace(Process=process),
    )
    monkeypatch.setattr(supervision, "wait", observe)
    monkeypatch.setattr(runner, "create_engine", create_engine)
    try:
        yield probe
    finally:
        for record in probe.records:
            if not record.closed:
                if record.process.is_alive():
                    record.process.kill()
                record.process.join(timeout=5)
                assert not record.process.is_alive()
                record.process.close()
        assert {child.pid for child in multiprocessing.active_children()} == before
        assert all(not record.input.parent.exists() for record in probe.records)
        assert all(engine.pool.checkedout() == 0 for engine in probe.engines)


def execute_once(monkeypatch, settings, stop, *, accept=None):
    reports = []

    def bounded(settings, worker, pending, token, check):
        try:
            check()
            if accept:
                accept(worker, reports)
            else:
                reports.append(worker.run_once())
        finally:
            token.request()

    monkeypatch.setattr(runner, "run_worker", bounded)
    runner.run_runtime(settings.model_copy(update={"role": RuntimeRole.WORKER}), stop)
    return reports


def publish_job(runtime_harness):
    engine, sessions, create, publisher, settings = runtime_harness
    job = create(published_at=None)
    assert (
        OutboxDispatcher(
            sessions, publisher, DispatcherSettings(dispatcher_id="supervision-probe")
        )
        .dispatch_once()
        .published
        == 1
    )
    return job


def assert_pending_without_result(runtime_harness, job):
    engine, _, _, publisher, settings = runtime_harness
    with engine.connect() as c:
        assert (
            c.scalar(select(EvaluationJob.status).where(EvaluationJob.id == job.job_id))
            == "processing"
        )
        assert (
            c.scalar(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == job.job_id)
            )
            == 0
        )
    assert publisher.client.xpending(settings.stream, settings.group)["pending"] == 1


@pytest.mark.parametrize("termination", ["forced", "late_result"])
def test_deadline_terminates_real_child_without_persisting_late_output(
    runtime_harness, monkeypatch, spawn_probe, termination
):
    import signal

    from tests.support.scoring_faults import ignores_termination, result_on_termination

    job = publish_job(runtime_harness)
    settings = runtime_harness[-1].model_copy(
        update={
            "worker_execution_seconds": 5,
            "worker_heartbeat_seconds": 1,
            "worker_termination_seconds": 0.5,
        }
    )
    spawn_probe.target = (
        ignores_termination if termination == "forced" else result_on_termination
    )
    reports = execute_once(monkeypatch, settings, StopToken())
    assert reports[0].outcome == "abandoned" and not reports[0].acknowledged
    record = spawn_probe.records[0]
    assert record.ready and record.closed and "terminate" in record.events
    if termination == "forced":
        assert "kill" in record.events and record.exitcode == -signal.SIGKILL
    else:
        assert record.result_existed
    assert_pending_without_result(runtime_harness, job)


def test_ownership_loss_rejects_heartbeat_and_reaps_child(
    runtime_harness, monkeypatch, spawn_probe
):
    from llm_eval.services.jobs import FailureReason, LifecycleConflict
    from tests.support.scoring_faults import ignores_termination

    engine, sessions, _, _, settings = runtime_harness
    job = publish_job(runtime_harness)
    claim_holder = []
    rejected = []
    original_claim = WorkerJobService.claim_event
    original_heartbeat = WorkerJobService.heartbeat

    def claim(self, *args):
        result = original_claim(self, *args)
        claim_holder.append(result)
        return result

    def heartbeat(self, *args):
        try:
            return original_heartbeat(self, *args)
        except LifecycleConflict:
            rejected.append(True)
            raise

    monkeypatch.setattr(WorkerJobService, "claim_event", claim)
    monkeypatch.setattr(WorkerJobService, "heartbeat", heartbeat)
    spawn_probe.target = ignores_termination
    spawn_probe.on_ready = lambda record: WorkerJobService(sessions).fail(
        claim_holder[0], FailureReason.EVALUATION_FAILED
    )
    reports = execute_once(
        monkeypatch,
        settings.model_copy(
            update={"worker_heartbeat_seconds": 1, "worker_termination_seconds": 0.05}
        ),
        StopToken(),
    )
    assert reports[0].outcome == "abandoned" and rejected
    with engine.connect() as c:
        assert (
            c.scalar(select(EvaluationJob.status).where(EvaluationJob.id == job.job_id))
            == "failed"
        )
        assert c.scalar(select(func.count()).select_from(EvaluationResult)) == 0


@pytest.mark.parametrize("drain", ["finish", "expire"])
def test_shutdown_drains_or_cancels_only_current_job(
    runtime_harness, monkeypatch, spawn_probe, drain
):
    from llm_eval.worker.service import JaccardWorker
    from tests.support.scoring_faults import ignores_termination, waits_for_release

    engine, sessions, create, publisher, settings = runtime_harness
    job = publish_job(runtime_harness)
    second = create(published_at=None)
    assert (
        OutboxDispatcher(
            sessions,
            publisher,
            DispatcherSettings(dispatcher_id="shutdown-second-notification"),
        )
        .dispatch_once()
        .published
        == 1
    )
    assert publisher.client.xlen(settings.stream) == 2
    stop = StopToken()
    reports = []
    original_run = JaccardWorker.run_once

    def recorded(worker):
        report = original_run(worker)
        reports.append(report)
        return report

    monkeypatch.setattr(JaccardWorker, "run_once", recorded)
    spawn_probe.target = waits_for_release if drain == "finish" else ignores_termination

    def ready(record):
        stop.request()
        if drain == "finish":
            Path(str(record.output) + ".release").touch(mode=0o600)

    spawn_probe.on_ready = ready
    runner.run_runtime(
        settings.model_copy(
            update={
                "role": RuntimeRole.WORKER,
                "worker_drain_seconds": 2 if drain == "finish" else 0.05,
                "worker_termination_seconds": 0.05,
            }
        ),
        stop,
    )
    assert len(reports) == 1
    assert reports[0].outcome == ("completed" if drain == "finish" else "abandoned")
    with engine.connect() as c:
        assert (
            c.scalar(
                select(EvaluationJob.status).where(EvaluationJob.id == second.job_id)
            )
            == "queued"
        )
        assert (
            c.scalar(
                select(EvaluationJob.attempt_count).where(
                    EvaluationJob.id == second.job_id
                )
            )
            == 0
        )
    if drain == "expire":
        assert_pending_without_result(runtime_harness, job)
    else:
        assert (
            publisher.client.xpending(settings.stream, settings.group)["pending"] == 0
        )


def test_finalization_failure_keeps_message_and_rolls_back(
    runtime_harness, monkeypatch, spawn_probe
):
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError

    from llm_eval.worker.errors import WorkerDatabaseError

    job = publish_job(runtime_harness)
    faults = []

    def engine_ready(engine):
        def fail(conn, cursor, statement, parameters, context, many):
            if statement.startswith("INSERT INTO evaluation_results"):
                faults.append(True)
                raise OperationalError("test-only confirmation fault", {}, Exception())

        event.listen(engine, "after_cursor_execute", fail)

    spawn_probe.on_engine = engine_ready

    def accept(worker, reports):
        with pytest.raises(WorkerDatabaseError) as caught:
            worker.run_once()
        assert "test-only" not in str(caught.value)

    execute_once(monkeypatch, runtime_harness[-1], StopToken(), accept=accept)
    assert faults == [True]
    assert_pending_without_result(runtime_harness, job)


def test_heartbeat_database_outage_cancels_without_finalization(
    runtime_harness, monkeypatch, spawn_probe
):
    from sqlalchemy.exc import OperationalError

    from llm_eval.worker.errors import WorkerDatabaseError
    from tests.support.scoring_faults import ignores_termination

    job = publish_job(runtime_harness)
    spawn_probe.target = ignores_termination

    def unavailable(*args):
        raise OperationalError("test-only heartbeat outage", {}, Exception())

    monkeypatch.setattr(WorkerJobService, "heartbeat", unavailable)

    def accept(worker, reports):
        with pytest.raises(WorkerDatabaseError):
            worker.run_once()

    execute_once(
        monkeypatch,
        runtime_harness[-1].model_copy(
            update={"worker_heartbeat_seconds": 1, "worker_termination_seconds": 0.05}
        ),
        StopToken(),
        accept=accept,
    )
    assert_pending_without_result(runtime_harness, job)


def test_acknowledgement_outage_preserves_committed_result(
    runtime_harness, monkeypatch, spawn_probe
):
    from redis.exceptions import TimeoutError

    from llm_eval.worker.consumer import (
        ConsumerError,
        RedisStreamConsumer,
        StreamMessage,
        WorkerSettings,
    )
    from llm_eval.worker.service import JaccardWorker

    engine, sessions, _, publisher, settings = runtime_harness
    job = publish_job(runtime_harness)
    original = RedisStreamConsumer.acknowledge

    def unavailable(self, message):
        raise ConsumerError(
            "Redis acknowledgement failed.", source=TimeoutError("test-only")
        )

    with monkeypatch.context() as scoped:
        scoped.setattr(RedisStreamConsumer, "acknowledge", unavailable)
        reports = execute_once(scoped, settings, StopToken())
    assert reports[0].outcome == "acknowledgement_failed"
    with engine.connect() as c:
        assert (
            c.scalar(select(EvaluationJob.status).where(EvaluationJob.id == job.job_id))
            == "completed"
        )
        assert c.scalar(select(func.count()).select_from(EvaluationResult)) == 1
    message_id, fields = publisher.client.xrange(settings.stream, count=1)[0]
    consumer = RedisStreamConsumer(
        publisher.client,
        WorkerSettings(
            worker_id="terminal-rescue", stream=settings.stream, group=settings.group
        ),
    )
    worker = JaccardWorker(consumer, WorkerJobService(sessions))

    def no_reevaluation(*args):
        pytest.fail("Committed outcome must not be evaluated again")

    worker.engine.evaluate = no_reevaluation
    report = worker.process_message(StreamMessage(message_id, fields))
    assert report.outcome == "terminal" and report.acknowledged
    assert RedisStreamConsumer.acknowledge is original


def test_child_error_cleans_ipc_and_returns_sanitized_failure(
    runtime_harness, monkeypatch, spawn_probe, capfd
):
    from tests.support.scoring_faults import invalid_input

    job = publish_job(runtime_harness)
    spawn_probe.target = invalid_input
    reports = execute_once(monkeypatch, runtime_harness[-1], StopToken())
    assert reports[0].outcome == "failed" and reports[0].acknowledged
    assert spawn_probe.records[0].closed
    assert capfd.readouterr().err == ""
    with runtime_harness[0].connect() as c:
        assert (
            c.scalar(
                select(EvaluationJob.error_message).where(
                    EvaluationJob.id == job.job_id
                )
            )
            == "Evaluation could not be completed."
        )


def test_supervised_http_result_and_parent_only_commit(
    runtime_harness, monkeypatch, spawn_probe, capfd
):
    from uuid import UUID, uuid4

    from fastapi.testclient import TestClient
    from sqlalchemy import delete

    from llm_eval.api.dependencies import get_job_service
    from llm_eval.main import create_app
    from llm_eval.services.jobs import JobService
    from llm_eval.worker.consumer import RedisStreamConsumer

    engine, sessions, _, publisher, settings = runtime_harness
    key = "supervised-http-" + uuid4().hex
    private_marker = "private-context-" + uuid4().hex
    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)
    app = create_app()
    app.dependency_overrides[get_job_service] = lambda: JobService(sessions)
    stop = StopToken()
    parent_checks, ack_checks = [], []
    job_id = None
    original_ack = RedisStreamConsumer.acknowledge

    def not_persisted_by_child(record):
        assert record.output.exists()
        assert all(resource.pool.checkedout() == 0 for resource in spawn_probe.engines)
        with engine.connect() as c:
            assert (
                c.scalar(select(EvaluationJob.status).where(EvaluationJob.id == job_id))
                == "processing"
            )
            assert c.scalar(select(func.count()).select_from(EvaluationResult)) == 0
        parent_checks.append(True)

    def after_commit(self, message):
        with engine.connect() as c:
            assert (
                c.scalar(select(EvaluationJob.status).where(EvaluationJob.id == job_id))
                == "completed"
            )
            assert c.scalar(select(func.count()).select_from(EvaluationResult)) == 1
        ack_checks.append(True)
        return original_ack(self, message)

    spawn_probe.on_join = not_persisted_by_child
    monkeypatch.setattr(RedisStreamConsumer, "acknowledge", after_commit)
    try:
        with TestClient(app) as http:
            submitted = http.post(
                "/evaluations",
                headers={"Idempotency-Key": key},
                json={
                    "prompt": "red blue",
                    "response": "blue green",
                    "reference_context": private_marker,
                    "metrics": ["relevance"],
                },
            )
            assert submitted.status_code == 202
            job_id = UUID(submitted.json()["job_id"])
            assert (
                OutboxDispatcher(
                    sessions,
                    publisher,
                    DispatcherSettings(dispatcher_id="supervised-http"),
                )
                .dispatch_once()
                .published
                == 1
            )
            assert private_marker not in str(publisher.client.xrange(settings.stream))
            report = execute_once(monkeypatch, settings, stop)[0]
            assert report.outcome == "completed" and report.acknowledged
            response = http.get(f"/evaluations/{job_id}")
            assert response.status_code == 200
            result = response.json()
            assert result["status"] == "completed" and result[
                "relevance_score"
            ] == pytest.approx(1 / 3)
            assert (
                result["faithfulness_score"] is None and result["token_usage"] is None
            )
            assert result["estimated_cost_usd"] is None
            assert (
                private_marker not in response.text and "red blue" not in response.text
            )
            assert parent_checks and ack_checks == [True]
            assert all(record.closed for record in spawn_probe.records)
        captured = capfd.readouterr()
        assert private_marker not in captured.out + captured.err
        assert "red blue" not in captured.out + captured.err
    finally:
        stop.request()
        with engine.begin() as c:
            c.execute(delete(EvaluationJob).where(EvaluationJob.idempotency_key == key))

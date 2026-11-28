"""Bounded scoring-child and parent runtime tests; never access PostgreSQL/Redis."""

import json
import multiprocessing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy.exc import OperationalError

from llm_eval.evaluation.engine import EvaluationEngine
from llm_eval.runtime import runner
from llm_eval.runtime.control import StopToken
from llm_eval.runtime.loops import RuntimeLoopError
from llm_eval.runtime.worker import run_worker
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import LifecycleConflict, job_record
from llm_eval.services.worker_jobs import WorkerClaim, WorkerJobService
from llm_eval.worker import supervision
from llm_eval.worker.consumer import ConsumerError
from llm_eval.worker.errors import (
    ScoringCancelled,
    ScoringChildError,
    WorkerDatabaseError,
)
from llm_eval.worker.heartbeat import HeartbeatController, HeartbeatSettings
from llm_eval.worker.pending import PendingRecovery
from llm_eval.worker.scoring_child import OUTPUT_LIMIT, score_child
from llm_eval.worker.supervision import ScoringSupervisor
from tests.test_runtime import valid
from tests.test_worker import Sessions, orm_job, rig  # noqa: F401 -- shared fixture


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


def setup_scorer(*, fake_clock=None, drain=0):
    claim = WorkerClaim(
        job_record(orm_job()), uuid4(), datetime.now(UTC) + timedelta(seconds=120)
    )
    jobs = Mock()
    jobs.remaining_budget.return_value = (60, 30)
    stop = StopToken(clock=fake_clock) if fake_clock else StopToken()
    heartbeat = HeartbeatController(
        jobs,
        HeartbeatSettings(interval_seconds=1, lease_seconds=5),
        **({"clock": fake_clock} if fake_clock else {}),
    )
    heartbeat.activate(claim)
    scorer = ScoringSupervisor(
        jobs,
        heartbeat,
        stop,
        poll_seconds=0.01,
        drain_seconds=drain,
        termination_seconds=0.05,
        **({"clock": fake_clock} if fake_clock else {}),
    )
    return claim, jobs, heartbeat, stop, scorer


class FakeProcess:
    def __init__(self):
        self.alive = True
        self.exitcode = 0
        self.sentinel = object()
        self.events = []
        self.ignore_terminate = False

    def start(self):
        self.events.append("start")

    def is_alive(self):
        return self.alive

    def terminate(self):
        self.events.append("terminate")
        if not self.ignore_terminate:
            self.alive = False

    def kill(self):
        self.events.append("kill")
        self.alive = False

    def join(self, timeout):
        self.events.append("join")

    def close(self):
        self.events.append("close")


@pytest.fixture
def simulated(monkeypatch):
    clock = Clock()
    claim, jobs, heartbeat, stop, scorer = setup_scorer(fake_clock=clock)
    process = FakeProcess()
    context = Mock()
    context.Process.return_value = process
    scorer.context = context
    output = EvaluationEngine().evaluate(claim.job.request).model_dump_json()
    paths = []

    def start():
        process.events.append("start")
        args = context.Process.call_args.kwargs["args"]
        assert all(isinstance(value, str) for value in args) and len(args) == 2
        paths.extend(map(Path, args))
        assert paths[0].stat().st_mode & 0o777 == 0o600
        assert paths[0].parent.stat().st_mode & 0o777 == 0o700
        assert json.loads(paths[0].read_text()) == claim.job.request.model_dump(
            mode="json"
        )
        paths[1].write_text(output)

    process.start = start

    def done(handles, timeout):
        clock.now += timeout
        process.alive = False
        return handles

    monkeypatch.setattr(supervision, "wait", done)
    return SimpleNamespace(
        clock=clock,
        claim=claim,
        jobs=jobs,
        heartbeat=heartbeat,
        stop=stop,
        scorer=scorer,
        process=process,
        context=context,
        paths=paths,
    )


def test_actual_spawned_jaccard_child_returns_valid_result():
    claim, _, _, _, scorer = setup_scorer()
    before = {p.pid for p in multiprocessing.active_children()}
    assert scorer.context.get_start_method() == "spawn"
    result = scorer.evaluate(claim)
    assert result.relevance_score == pytest.approx(1 / 3)
    assert result.metadata.evaluator_name == "token_overlap_jaccard"
    assert result.metadata.evaluator_version == "1.0.0"
    assert result.metadata.model is None and result.processing_latency_ms >= 0
    assert {p.pid for p in multiprocessing.active_children()} == before


def test_child_only_fixed_inputs_and_private_bounded_files(simulated):
    item = simulated
    assert item.scorer.evaluate(item.claim).relevance_score == pytest.approx(1 / 3)
    assert item.context.Process.call_args.kwargs["target"] is score_child
    assert item.context.Process.call_args.kwargs["daemon"] is False
    assert all(not path.exists() for path in item.paths)
    assert item.process.events[-2:] == ["join", "close"]


@pytest.mark.parametrize(
    "payload",
    [
        "not-json",
        "{}",
        '{"error":"private"}',
        "x" * (OUTPUT_LIMIT + 1),
        '{"relevance_score":2,"processing_latency_ms":1,"metadata":{}}',
    ],
)
def test_invalid_or_error_child_output_rejected(simulated, payload):
    item = simulated
    original = item.process.start

    def start():
        original()
        item.paths[1].write_text(payload)

    item.process.start = start
    with pytest.raises(ScoringChildError, match="output is invalid"):
        item.scorer.evaluate(item.claim)
    assert item.process.events[-1] == "close"
    assert all(not path.exists() for path in item.paths)


@pytest.mark.parametrize(
    "field,value",
    [
        ("evaluator_name", "semantic"),
        ("evaluator_version", "2.0.0"),
        ("model", "arbitrary"),
        ("pricing_version", "invented"),
    ],
)
def test_unapproved_child_metadata_rejected(simulated, field, value):
    item = simulated
    original = item.process.start

    def start():
        original()
        result = json.loads(item.paths[1].read_text())
        result["metadata"][field] = value
        item.paths[1].write_text(json.dumps(result))

    item.process.start = start
    with pytest.raises(ScoringChildError):
        item.scorer.evaluate(item.claim)


def test_nonzero_child_exit_rejected(simulated):
    simulated.process.exitcode = 1
    with pytest.raises(ScoringChildError, match="child failed"):
        simulated.scorer.evaluate(simulated.claim)


@pytest.mark.parametrize(
    "reason", ["deadline", "lease", "shutdown", "ownership", "database"]
)
def test_hung_child_cancelled_and_reaped(simulated, monkeypatch, reason):
    item = simulated
    budgets = {"deadline": (0.02, 30), "lease": (60, 0.02)}
    item.jobs.remaining_budget.return_value = budgets.get(reason, (60, 30))
    if reason == "ownership":
        item.heartbeat.tick = Mock(side_effect=["not_due", "lost_claim"])
    if reason == "database":
        item.heartbeat.tick = Mock(side_effect=["not_due", "database_error"])
        item.heartbeat.last_database_error = OperationalError(
            "private", {}, Exception()
        )

    def hung(handles, timeout):
        item.clock.now += timeout
        if reason == "shutdown":
            item.stop.request()
        return []

    monkeypatch.setattr(supervision, "wait", hung)
    item.process.ignore_terminate = True
    exception = WorkerDatabaseError if reason == "database" else ScoringCancelled
    with pytest.raises(exception):
        item.scorer.evaluate(item.claim)
    assert "terminate" in item.process.events and "kill" in item.process.events
    assert item.process.events[-1] == "close"
    assert all(not path.exists() for path in item.paths)


def test_parent_renews_heartbeats_during_scoring(simulated, monkeypatch):
    item = simulated
    count = []

    def slow(handles, timeout):
        item.clock.now += 0.6
        count.append(True)
        if len(count) == 5:
            item.process.alive = False
            return handles
        return []

    monkeypatch.setattr(supervision, "wait", slow)
    assert item.scorer.evaluate(item.claim).relevance_score == pytest.approx(1 / 3)
    assert item.jobs.heartbeat.call_count >= 2
    assert item.jobs.remaining_budget.call_count >= 4


def test_late_result_after_deadline_is_discarded(simulated, monkeypatch):
    item = simulated
    item.jobs.remaining_budget.return_value = (0.1, 10)

    def late(handles, timeout):
        item.clock.now += 1
        item.process.alive = False
        return handles

    monkeypatch.setattr(supervision, "wait", late)
    with pytest.raises(ScoringCancelled):
        item.scorer.evaluate(item.claim)


@pytest.mark.parametrize(
    "exception",
    [LifecycleConflict("private"), OperationalError("private", {}, Exception())],
)
def test_db_budget_failure_starts_no_child(simulated, exception):
    item = simulated
    item.jobs.remaining_budget.side_effect = exception
    with pytest.raises((ScoringCancelled, WorkerDatabaseError)):
        item.scorer.evaluate(item.claim)
    item.context.Process.assert_not_called()


def test_shutdown_before_scoring_starts_no_child(simulated):
    simulated.stop.request()
    with pytest.raises(ScoringCancelled):
        simulated.scorer.evaluate(simulated.claim)
    simulated.context.Process.assert_not_called()


def test_stop_drain_is_bounded(simulated, monkeypatch):
    item = simulated
    item.scorer.drain_seconds = 0.03
    count = []

    def waiting(handles, timeout):
        count.append(True)
        item.stop.request()
        item.clock.now += 0.01
        return []

    monkeypatch.setattr(supervision, "wait", waiting)
    with pytest.raises(ScoringCancelled):
        item.scorer.evaluate(item.claim)
    assert len(count) == 3 and "terminate" in item.process.events


def test_cancelled_worker_never_finalizes_or_acknowledges(rig):  # noqa: F811
    worker, consumer, jobs, _, _ = rig
    worker.scoring = Mock(side_effect=ScoringCancelled("deadline"))
    assert worker.run_once().outcome == "abandoned"
    jobs.complete.assert_not_called()
    jobs.fail.assert_not_called()
    consumer.acknowledge.assert_not_called()


def test_child_error_uses_existing_sanitized_failure_path(rig):  # noqa: F811
    worker, consumer, jobs, _, _ = rig
    worker.scoring = Mock(side_effect=ScoringChildError("private"))
    report = worker.run_once()
    assert report.outcome == "failed" and report.acknowledged
    jobs.complete.assert_not_called()
    assert jobs.fail.call_args.args[1].value == "evaluation_failed"


def test_parent_scoring_persists_before_ack_and_duplicate_skips_child(rig):  # noqa: F811
    from llm_eval.services.worker_jobs import ClaimDecision

    worker, consumer, jobs, claim, _ = rig
    order = []
    worker.scoring = Mock(return_value=EvaluationEngine().evaluate(claim.job.request))
    jobs.complete.side_effect = lambda *args: order.append("commit")
    consumer.acknowledge.side_effect = lambda *args: order.append("ack") or True
    assert worker.run_once().outcome == "completed"
    jobs.claim_event.return_value = ClaimDecision("terminal")
    assert worker.run_once().outcome == "terminal"
    assert order == ["commit", "ack", "ack"] and worker.scoring.call_count == 1


def test_worker_shutdown_after_blocking_read_does_not_claim(rig):  # noqa: F811
    worker, consumer, jobs, _, _ = rig
    worker.stop = StopToken()
    message = consumer.read_one.return_value
    consumer.read_one.side_effect = lambda: (worker.stop.request(), message)[1]
    assert worker.run_once().outcome == "shutdown"
    jobs.claim_event.assert_not_called()
    consumer.acknowledge.assert_not_called()


def test_remaining_budget_uses_db_clock_and_closes_session():
    sessions = Sessions()
    now = datetime.now(UTC)
    claim = WorkerClaim(job_record(orm_job()), uuid4(), now + timedelta(seconds=120))
    sessions.session.execute.return_value.one_or_none.return_value = (
        now,
        now + timedelta(seconds=30),
        now + timedelta(seconds=5),
    )
    assert WorkerJobService(sessions).remaining_budget(claim) == (115, 25)
    sql = str(sessions.session.execute.call_args.args[0])
    assert "clock_timestamp()" in sql and "FOR UPDATE" not in sql
    assert "claim_token" in sql and "state_version" in sql
    assert not sessions.active and sessions.events[-1] == "close"


def test_worker_loop_fairness_and_shutdown():
    stop = StopToken()
    order = []
    worker, pending = Mock(), Mock()
    worker.run_once.side_effect = lambda: (
        order.append("new") or SimpleNamespace(outcome="idle")
    )

    def recover():
        order.append("pending")
        if len(order) == 4:
            stop.request()
        return SimpleNamespace(outcomes=[])

    pending.recover_once.side_effect = recover

    class FastStop(StopToken):
        @property
        def requested(self):
            return stop.requested

        def wait(self, seconds):
            return stop.requested

    run_worker(valid(role="worker"), worker, pending, FastStop(), lambda: None)
    assert order == ["new", "pending", "new", "pending"]


def test_worker_loop_disabled_never_reads():
    from llm_eval.runtime.config import RuntimeSettings

    worker, pending = Mock(), Mock()
    with pytest.raises(ValueError):
        run_worker(
            RuntimeSettings(role="worker"), worker, pending, StopToken(), lambda: None
        )
    worker.run_once.assert_not_called()


def test_pending_shutdown_does_not_read_or_reclaim(rig):  # noqa: F811
    worker, consumer, _, _, _ = rig
    stop = StopToken()
    stop.request()
    assert PendingRecovery(worker, stop=stop).recover_once().state == "stopped"
    consumer.pending_entries.assert_not_called()


def test_actual_hung_spawn_is_force_killed_and_reaped(monkeypatch):
    from tests.support.scoring_faults import ignores_termination

    claim, _, _, stop, scorer = setup_scorer()
    original_wait = supervision.wait
    original_context = scorer.context
    observed = {"kill": False, "ready": False}
    children_before = {p.pid for p in multiprocessing.active_children()}

    def process(**kwargs):
        child = original_context.Process(**kwargs)
        output = kwargs["args"][1]

        class Proxy:
            def start(self):
                child.start()

            @property
            def sentinel(self):
                return child.sentinel

            @property
            def exitcode(self):
                return child.exitcode

            def is_alive(self):
                return child.is_alive()

            def terminate(self):
                child.terminate()

            def join(self, timeout):
                child.join(timeout)

            def close(self):
                child.close()

            def kill(self):
                observed["kill"] = True
                child.kill()

        def observe(handles, timeout):
            if Path(output + ".ready").exists():
                observed["ready"] = True
                stop.request()
            return original_wait(handles, timeout)

        monkeypatch.setattr(supervision, "wait", observe)
        return Proxy()

    monkeypatch.setattr(supervision, "score_child", ignores_termination)
    scorer.context = SimpleNamespace(Process=process)
    with pytest.raises(ScoringCancelled):
        scorer.evaluate(claim)
    assert observed == {"kill": True, "ready": True}
    assert {p.pid for p in multiprocessing.active_children()} == children_before


def test_actual_child_evaluation_error_is_sanitized():
    claim, _, _, _, scorer = setup_scorer()
    request = EvaluationRequest(
        prompt="q", response="r", reference_context="c", metrics=["faithfulness"]
    )
    claim = WorkerClaim(
        claim.job.model_copy(update={"request": request}),
        claim.token,
        claim.execution_deadline,
    )
    with pytest.raises(ScoringChildError, match="output is invalid"):
        scorer.evaluate(claim)


@pytest.mark.parametrize("backend", ["database", "redis"])
def test_worker_transient_outage_backoff_and_success_reset(backend):
    import psycopg
    from redis.exceptions import ConnectionError as RedisConnectionError

    stop = StopToken()
    waits = []
    calls = []
    worker, pending = Mock(), Mock()
    pending.recover_once.return_value = SimpleNamespace(outcomes=[])

    def new():
        calls.append(True)
        if len(calls) in {1, 2, 4}:
            if backend == "database":
                raise WorkerDatabaseError(
                    "safe",
                    source=OperationalError(
                        "private", {}, psycopg.OperationalError("private")
                    ),
                )
            raise ConsumerError("safe", source=RedisConnectionError("private"))
        if len(calls) == 5:
            stop.request()
        return SimpleNamespace(outcome="idle")

    worker.run_once.side_effect = new

    class FastStop(StopToken):
        @property
        def requested(self):
            return stop.requested

        def wait(self, seconds):
            waits.append(seconds)
            return stop.requested

    run_worker(
        valid(role="worker"),
        worker,
        pending,
        FastStop(),
        lambda: None,
        jitter=lambda low, high: high,
    )
    assert waits == [1, 2, 0.5, 1]


def test_worker_permanent_error_stops_without_ack():
    worker, pending = Mock(), Mock()
    worker.run_once.side_effect = ConsumerError("safe")
    with pytest.raises(RuntimeLoopError):
        run_worker(valid(role="worker"), worker, pending, StopToken(), lambda: None)
    pending.recover_once.assert_not_called()


def test_worker_runtime_factory_only_constructs_parent_resources(monkeypatch):
    engine = Mock()
    client = Mock()
    monkeypatch.setattr(runner, "validate_resources", Mock())
    monkeypatch.setattr(runner, "create_engine", Mock(return_value=engine))
    monkeypatch.setattr(runner, "build_session_factory", Mock(return_value=Mock()))
    monkeypatch.setattr(runner, "build_redis_client", Mock(return_value=client))
    called = []

    def bounded(settings, worker, pending, stop, identity):
        assert worker.heartbeats.jobs is worker.jobs
        assert worker.scoring is not None and pending.worker is worker
        assert pending.settings.batch_size == 1
        assert worker.consumer.settings.worker_id.startswith("worker-")
        assert worker.consumer.settings.group == settings.group
        called.append(True)
        stop.request()

    monkeypatch.setattr(runner, "run_worker", bounded)
    monkeypatch.setattr(
        supervision.multiprocessing.context.SpawnProcess,
        "start",
        Mock(side_effect=AssertionError("unexpected child")),
    )
    runner.run_runtime(valid(role="worker"), StopToken())
    assert called == [True]
    client.close.assert_called_once()
    engine.dispose.assert_called_once()


@pytest.mark.parametrize(
    "changes",
    [
        {"worker_heartbeat_seconds": 60},
        {"worker_poll_seconds": 0},
        {"worker_drain_seconds": 31},
        {"worker_execution_seconds": 4},
        {"worker_termination_seconds": float("nan")},
    ],
)
def test_supervised_worker_limits(changes):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        valid(**changes)


def test_final_ownership_check_discards_valid_child_result(simulated):
    item = simulated
    item.jobs.remaining_budget.side_effect = [(60, 30), LifecycleConflict("lost")]
    with pytest.raises(ScoringCancelled):
        item.scorer.evaluate(item.claim)
    assert item.process.events[-1] == "close"


def test_budget_caps_untrusted_deadline_to_persisted_start():
    sessions = Sessions()
    now = datetime.now(UTC)
    claim = WorkerClaim(job_record(orm_job()), uuid4(), now + timedelta(days=1))
    sessions.session.execute.return_value.one_or_none.return_value = (
        now,
        now + timedelta(seconds=30),
        now + timedelta(seconds=5),
    )
    assert WorkerJobService(sessions).remaining_budget(claim) == (115, 25)


@pytest.mark.parametrize(
    "row",
    [
        None,
        (None, None, datetime.now(UTC)),
        (
            datetime.now(UTC) - timedelta(seconds=180),
            datetime.now(UTC) - timedelta(seconds=1),
            datetime.now(UTC),
        ),
    ],
)
def test_invalid_or_expired_database_budget_rejected(row):
    sessions = Sessions()
    claim = WorkerClaim(
        job_record(orm_job()), uuid4(), datetime.now(UTC) + timedelta(seconds=120)
    )
    sessions.session.execute.return_value.one_or_none.return_value = row
    with pytest.raises(LifecycleConflict):
        WorkerJobService(sessions).remaining_budget(claim)
    assert not sessions.active


def test_valid_result_within_shutdown_drain_can_finish(simulated, monkeypatch):
    item = simulated
    item.scorer.drain_seconds = 1

    def finish(handles, timeout):
        item.clock.now += 0.01
        item.stop.request()
        item.process.alive = False
        return handles

    monkeypatch.setattr(supervision, "wait", finish)
    assert item.scorer.evaluate(item.claim).relevance_score == pytest.approx(1 / 3)


def test_scorer_refuses_two_active_children(simulated):
    from llm_eval.worker.errors import ScoringSupervisorError

    assert simulated.scorer._active.acquire(blocking=False)
    try:
        with pytest.raises(ScoringSupervisorError):
            simulated.scorer.evaluate(simulated.claim)
    finally:
        simulated.scorer._active.release()
    simulated.context.Process.assert_not_called()

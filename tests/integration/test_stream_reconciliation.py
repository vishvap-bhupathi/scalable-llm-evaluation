"""Prepared real Redis/PG inspection cases; explicit opt-in, test resources only."""

import os
from uuid import uuid4

import pytest
from sqlalchemy import select, update

from llm_eval.db.models import EvaluationAttempt, EvaluationOutbox
from llm_eval.dispatch.inspection import Observation, RedisStreamInspector
from llm_eval.dispatch.publisher import RedisSettings, build_redis_client
from llm_eval.dispatch.reconciliation import OutboxReconciler
from llm_eval.services.worker_jobs import WorkerJobService
from llm_eval.worker.consumer import WorkerSettings
from tests.integration.test_reconciliation import (
    reconciliation_harness,  # noqa: F401 -- shared isolated fixture
    rows,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_STREAM_RECONCILIATION_INTEGRATION") != "1",
        reason="Stream reconciliation requires separate PostgreSQL/Redis approval",
    ),
]


@pytest.fixture
def stream_reconciliation(reconciliation_harness):  # noqa: F811 -- pytest fixture injection
    password = os.environ.get("LLM_EVAL_REDIS_INTEGRATION_PASSWORD")
    if not password:
        pytest.skip("Isolated Redis test credentials not supplied")
    engine, sessions, jobs, service, create = reconciliation_harness
    client = build_redis_client(RedisSettings(port=56380, password=password))
    stream = f"llm-eval:test:reconciliation:{uuid4()}"
    group = "test-workers"
    owned = False
    try:
        assert client.ping() and not client.exists(stream)
        client.xgroup_create(stream, group, id="0", mkstream=True)
        owned = True
        settings = WorkerSettings(worker_id="test-worker", stream=stream, group=group)
        inspector = RedisStreamInspector(client, settings)
        yield engine, sessions, jobs, service, create, client, settings, inspector
    finally:
        if owned:
            client.delete(stream)  # Only this randomly named, test-owned stream.
        client.close()


@pytest.mark.parametrize(
    "state", ["pending", "undelivered", "acknowledged", "missing", "unknown", "group"]
)
def test_real_inspection_and_conditional_reconciliation(stream_reconciliation, state):
    engine, _, _, service, create, client, settings, inspector = stream_reconciliation
    job = create()
    # Observe the existing event without reserving it ahead of reconcile_once().
    with engine.connect() as c:
        event = c.execute(
            select(EvaluationOutbox).where(EvaluationOutbox.job_id == job.job_id)
        ).one()
    fields = {
        "event_id": str(event.id),
        "job_id": str(job.job_id),
        "delivery_generation": str(event.delivery_generation),
        "schema_version": "1",
    }
    message_id = client.xadd(settings.stream, fields)
    if state in {"pending", "acknowledged"}:
        client.xreadgroup(settings.group, "original", {settings.stream: ">"}, count=1)
    if state == "acknowledged":
        assert client.xack(settings.stream, settings.group, message_id) == 1
    elif state == "missing":
        client.xdel(settings.stream, message_id)
    elif state == "group":
        client.xgroup_destroy(settings.stream, settings.group)
    with engine.begin() as c:
        c.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == job.job_id)
            .values(redis_message_id=None if state == "unknown" else message_id)
        )
    before, _ = rows(engine, job.job_id)
    report = OutboxReconciler(service, inspector).reconcile_once()
    after, stored = rows(engine, job.job_id)
    assert after == before and after.attempt_count == 0
    assert (
        stored.id == event.id
        and stored.delivery_generation == event.delivery_generation
    )
    if state in {"missing", "unknown", "acknowledged"}:
        assert report.rearmed == 1 and stored.published_at is None
        assert stored.redelivery_count == 1
    elif state == "group":
        assert report.deferred == 1 and stored.reconciliation_failures == 1
    else:
        assert report.cooled_down == 1 and stored.published_at is not None
        assert stored.redelivery_count == 0
    with engine.connect() as c:
        assert c.execute(select(EvaluationAttempt)).all() == []


def test_worker_claim_between_inspection_and_rearm_is_fenced(stream_reconciliation):
    engine, sessions, _, service, create, _, _, _ = stream_reconciliation
    job = create()
    workers = WorkerJobService(sessions)

    class RacingInspector:
        def inspect(self, reservation):
            assert engine.pool.checkedout() == 0
            workers.claim_event(reservation.envelope, "competing-worker", 60)
            return Observation.MISSING

    report = OutboxReconciler(service, RacingInspector()).reconcile_once()
    stored_job, stored_event = rows(engine, job.job_id)
    assert report.lost_reservations == 1 and report.rearmed == 0
    assert stored_job.status == "processing" and stored_job.attempt_count == 1
    assert stored_event.published_at is not None and stored_event.redelivery_count == 0


@pytest.mark.parametrize("fault", ["outage", "malformed"])
def test_uncertain_redis_defers_without_rearming(
    stream_reconciliation, monkeypatch, fault
):
    from redis.exceptions import TimeoutError

    engine, _, _, service, create, client, _, inspector = stream_reconciliation
    job = create()
    if fault == "outage":

        def unavailable(*args, **kwargs):
            raise TimeoutError("test-only failure")

        monkeypatch.setattr(client, "xinfo_groups", unavailable)
    else:
        monkeypatch.setattr(client, "xinfo_groups", lambda *args: [{"bad": True}])
    report = OutboxReconciler(service, inspector).reconcile_once()
    current, stored = rows(engine, job.job_id)
    assert report.deferred == 1 and report.rearmed == 0
    assert stored.reconciliation_failures == 1 and stored.redelivery_count == 0
    assert stored.published_at is not None and current.attempt_count == 0
    assert stored.dispatch_token is None


@pytest.mark.parametrize("change", ["completion", "generation", "ownership"])
def test_state_change_during_inspection_fences_old_reservation(
    stream_reconciliation, change
):
    from llm_eval.services.jobs import ResultData

    engine, sessions, _, service, create, _, _, _ = stream_reconciliation
    job = create()
    workers = WorkerJobService(sessions)
    replacements = []

    class ChangingInspector:
        def inspect(self, reservation):
            assert engine.pool.checkedout() == 0
            if change == "completion":
                claimed = workers.claim_event(reservation.envelope, "worker", 60)
                workers.complete(claimed, ResultData(metadata=job.evaluator_config))
            else:
                with engine.begin() as c:
                    if change == "generation":
                        from llm_eval.db.models import EvaluationJob

                        c.execute(
                            update(EvaluationJob)
                            .where(EvaluationJob.id == job.job_id)
                            .values(delivery_generation=2)
                        )
                    else:
                        c.execute(
                            update(EvaluationOutbox)
                            .where(EvaluationOutbox.job_id == job.job_id)
                            .values(
                                dispatch_lease_expires_at=EvaluationOutbox.created_at
                            )
                        )
                if change == "ownership":
                    replacements.extend(service.reserve_batch())
            return Observation.MISSING

    report = OutboxReconciler(service, ChangingInspector()).reconcile_once()
    current, stored = rows(engine, job.job_id)
    assert report.lost_reservations == 1 and report.rearmed == 0
    assert stored.published_at is not None and stored.redelivery_count == 0
    if change == "ownership":
        assert len(replacements) == 1
        assert stored.dispatch_token == replacements[0].token
        assert service.revalidate(replacements[0])
    elif change == "completion":
        assert current.status == "completed" and current.attempt_count == 1
    else:
        assert current.delivery_generation == 2 and current.attempt_count == 0


def test_competing_cycles_reserve_only_once(stream_reconciliation):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    engine, _, _, service, create, _, _, _ = stream_reconciliation
    job = create()
    entered, resume = Event(), Event()

    class PausedInspector:
        def inspect(self, reservation):
            assert engine.pool.checkedout() == 0
            entered.set()
            assert resume.wait(timeout=5)
            return Observation.UNKNOWN_ID

    reconciler = OutboxReconciler(service, PausedInspector())
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(reconciler.reconcile_once)
        try:
            assert entered.wait(timeout=5)
            second = reconciler.reconcile_once()
            assert second.reserved == second.rearmed == 0
        finally:
            resume.set()
        assert first.result(timeout=5).rearmed == 1
    current, stored = rows(engine, job.job_id)
    assert stored.redelivery_count == 1 and current.attempt_count == 0
    assert service.reserve_batch() == []


def test_database_failure_after_inspection_rolls_back_finalization(
    stream_reconciliation,
):
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError

    engine, _, _, service, create, _, _, _ = stream_reconciliation
    job = create()
    observed = []

    class Inspector:
        def inspect(self, reservation):
            observed.append(rows(engine, job.job_id))
            return Observation.MISSING

    def fail_after_update(conn, cursor, statement, parameters, context, many):
        if (
            statement.startswith("UPDATE evaluation_outbox")
            and "redelivery_count" in statement
        ):
            raise OperationalError("test-only finalization fault", {}, Exception())

    event.listen(engine, "after_cursor_execute", fail_after_update)
    try:
        with pytest.raises(OperationalError):
            OutboxReconciler(service, Inspector()).reconcile_once()
    finally:
        event.remove(engine, "after_cursor_execute", fail_after_update)
    assert len(observed) == 1 and rows(engine, job.job_id) == observed[0]
    assert engine.pool.checkedout() == 0


@pytest.mark.parametrize(
    "transport",
    [
        "missing_known_id",
        "missing_unknown_id",
        "duplicate_unknown_id",
        "actionable_known_id",
    ],
)
def test_http_missing_message_reconciliation_dispatch_worker_completion(
    stream_reconciliation, monkeypatch, transport
):
    from datetime import timedelta
    from uuid import UUID

    from fastapi.testclient import TestClient
    from sqlalchemy import delete, func

    from llm_eval.api.dependencies import get_job_service
    from llm_eval.db.models import EvaluationJob, EvaluationResult
    from llm_eval.dispatch.publisher import RedisStreamPublisher
    from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
    from llm_eval.evaluation.relevance import TokenOverlapEvaluator
    from llm_eval.main import create_app
    from llm_eval.worker.consumer import RedisStreamConsumer
    from llm_eval.worker.service import JaccardWorker

    engine, sessions, jobs, service, _, client, settings, inspector = (
        stream_reconciliation
    )
    key = f"reconciliation-http-{uuid4()}"
    publisher = RedisStreamPublisher(
        RedisSettings(
            port=56380, password=os.environ["LLM_EVAL_REDIS_INTEGRATION_PASSWORD"]
        ),
        settings.stream,
    )
    dispatcher = OutboxDispatcher(
        sessions,
        publisher,
        DispatcherSettings(dispatcher_id="test-reconcile-dispatcher"),
    )
    worker = JaccardWorker(
        RedisStreamConsumer(client, settings), WorkerJobService(sessions)
    )
    phase = {"worker": False, "calls": 0}
    original = TokenOverlapEvaluator.score

    def score(self, prompt, response):
        assert phase["worker"], (
            "Inference must not run in the API/dispatcher/reconciler"
        )
        assert engine.pool.checkedout() == 0
        phase["calls"] += 1
        return original(self, prompt, response)

    monkeypatch.setattr(TokenOverlapEvaluator, "score", score)
    monkeypatch.delenv("LLM_EVAL_DATABASE_URL", raising=False)
    app = create_app()
    app.dependency_overrides[get_job_service] = lambda: jobs
    try:
        with TestClient(app) as http:
            response = http.post(
                "/evaluations",
                headers={"Idempotency-Key": key},
                json={
                    "prompt": "red blue",
                    "response": "blue green",
                    "metrics": ["relevance"],
                },
            )
            assert response.status_code == 202 and response.json()["status"] == "queued"
            job_id = UUID(response.json()["job_id"])
            assert dispatcher.dispatch_once().published == 1
            first = client.xrange(settings.stream, count=1)[0]
            assert set(first[1]) == {
                "event_id",
                "job_id",
                "delivery_generation",
                "schema_version",
            }
            if transport not in {"duplicate_unknown_id", "actionable_known_id"}:
                assert client.xdel(settings.stream, first[0]) == 1
            before, event_before = rows(engine, job_id)
            assert (
                event_before.redis_message_id == first[0]
            )  # Actual XADD ID is now recorded atomically.
            with engine.begin() as c:
                now = c.scalar(select(func.clock_timestamp()))
                c.execute(
                    update(EvaluationOutbox)
                    .where(EvaluationOutbox.job_id == job_id)
                    .values(
                        created_at=now - timedelta(minutes=10),
                        available_at=now - timedelta(minutes=10),
                        published_at=now - timedelta(minutes=10),
                        # Explicit NULL simulates a legacy publication with unknown ID.
                        redis_message_id=first[0]
                        if transport in {"missing_known_id", "actionable_known_id"}
                        else None,
                    )
                )
            if transport == "actionable_known_id":
                actionable = OutboxReconciler(service, inspector).reconcile_once()
                assert actionable.cooled_down == 1 and actionable.rearmed == 0
                assert rows(engine, job_id)[0].attempt_count == 0
                assert client.xdel(settings.stream, first[0]) == 1
                with engine.begin() as c:
                    c.execute(
                        update(EvaluationOutbox)
                        .where(EvaluationOutbox.job_id == job_id)
                        .values(next_reconciliation_at=EvaluationOutbox.published_at)
                    )
            report = OutboxReconciler(service, inspector).reconcile_once()
            assert report.rearmed == 1
            after, event_after = rows(engine, job_id)
            assert after == before and after.attempt_count == 0
            assert event_after.id == event_before.id
            assert event_after.delivery_generation == event_before.delivery_generation
            assert (
                event_after.dispatch_token is None and event_after.published_at is None
            )
            assert event_after.redelivery_count == 1
            assert dispatcher.dispatch_once().published == 1
            newest = client.xrevrange(settings.stream, count=1)[0][0]
            assert newest != first[0]
            assert rows(engine, job_id)[1].redis_message_id == newest
            assert service.reserve_batch() == []
            phase["worker"] = True
            result = worker.run_once()
            assert result.outcome == "completed" and result.acknowledged
            if transport == "duplicate_unknown_id":
                duplicate = worker.run_once()
                assert duplicate.outcome == "terminal" and duplicate.acknowledged
            phase["worker"] = False
            response = http.get(f"/evaluations/{job_id}")
            assert (
                response.status_code == 200 and response.json()["status"] == "completed"
            )
            assert response.json()["relevance_score"] == pytest.approx(1 / 3)
            assert phase["calls"] == 1
            with engine.connect() as c:
                assert (
                    c.scalar(
                        select(func.count())
                        .select_from(EvaluationResult)
                        .where(EvaluationResult.job_id == job_id)
                    )
                    == 1
                )
                assert (
                    c.scalar(
                        select(func.count())
                        .select_from(EvaluationAttempt)
                        .where(EvaluationAttempt.job_id == job_id)
                    )
                    == 1
                )
            assert rows(engine, job_id)[0].attempt_count == 1
            assert client.xpending(settings.stream, settings.group)["pending"] == 0
    finally:
        publisher.close()
        with engine.begin() as c:
            c.execute(delete(EvaluationJob).where(EvaluationJob.idempotency_key == key))


def test_inspection_uses_actual_confirmed_id(stream_reconciliation):
    from datetime import timedelta

    from sqlalchemy import func

    from llm_eval.dispatch.publisher import RedisStreamPublisher
    from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher

    engine, sessions, _, service, create, client, settings, inspector = (
        stream_reconciliation
    )
    job = create(published_at=None)
    publisher = RedisStreamPublisher(
        RedisSettings(
            port=56380, password=os.environ["LLM_EVAL_REDIS_INTEGRATION_PASSWORD"]
        ),
        settings.stream,
    )
    try:
        assert (
            OutboxDispatcher(
                sessions,
                publisher,
                DispatcherSettings(dispatcher_id="id-inspection-test"),
            )
            .dispatch_once()
            .published
            == 1
        )
        message_id = rows(engine, job.job_id)[1].redis_message_id
        assert message_id == client.xrange(settings.stream, count=1)[0][0]
        with engine.begin() as c:
            c.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.job_id == job.job_id)
                .values(
                    published_at=func.clock_timestamp()
                    - timedelta(minutes=5, seconds=1)
                )
            )
        claim = service.reserve_batch()[0]
        assert inspector.inspect(claim) is Observation.UNDELIVERED
        assert client.xreadgroup(
            settings.group, "original", {settings.stream: ">"}, count=1
        )
        assert inspector.inspect(claim) is Observation.PENDING
        assert client.xdel(settings.stream, message_id) == 1
        assert inspector.inspect(claim) is Observation.MISSING
        assert service.rearm(claim)
        assert rows(engine, job.job_id)[0].attempt_count == 0
    finally:
        publisher.close()

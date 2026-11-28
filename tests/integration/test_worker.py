"""Isolated Jaccard worker integration; explicitly opted in, never continuous."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import OperationalError

from llm_eval.db.models import (
    EvaluationAttempt,
    EvaluationJob,
    EvaluationOutbox,
    EvaluationResult,
)
from llm_eval.db.session import build_session_factory
from llm_eval.dispatch.publisher import RedisSettings, RedisStreamPublisher
from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
from llm_eval.main import create_app
from llm_eval.services.jobs import (
    EvaluatorSpec,
    JobService,
    LifecycleConflict,
    ResultData,
)
from llm_eval.services.worker_jobs import ClaimDecision, WorkerClaim, WorkerJobService
from llm_eval.worker.consumer import RedisStreamConsumer, WorkerSettings
from llm_eval.worker.service import JaccardWorker, WorkerDatabaseError

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_WORKER_INTEGRATION") != "1",
        reason="Worker integration requires separate approval and explicit opt-in",
    ),
]


@pytest.fixture
def worker_harness(database, monkeypatch):
    from llm_eval.evaluation import semantic

    def no_semantic(*args, **kwargs):
        pytest.fail("Semantic model loading/inference is not approved here")

    monkeypatch.setattr(semantic, "get_model", no_semantic)
    monkeypatch.setattr(semantic, "_load_model", no_semantic)
    monkeypatch.setattr(semantic.SentenceEmbeddingEvaluator, "score", no_semantic)
    password = os.environ.get("LLM_EVAL_REDIS_INTEGRATION_PASSWORD")
    if not password:
        pytest.skip("Isolated test Redis password not supplied")
    engine, _ = database
    sessions = build_session_factory(engine)
    stream = f"llm-eval:test:worker:{uuid4()}"
    publisher = RedisStreamPublisher(
        RedisSettings(port=56380, password=password), stream
    )
    consumer = RedisStreamConsumer(
        publisher.client,
        WorkerSettings(
            worker_id=f"worker-{uuid4()}",
            stream=stream,
            group=f"group-{uuid4()}",
            block_ms=1,
        ),
    )
    jobs = JobService(sessions)
    execution = WorkerJobService(sessions)
    worker = JaccardWorker(consumer, execution)
    keys = []
    owned = False

    def create(spec=None):
        from llm_eval.schemas.evaluation import EvaluationRequest

        key = f"worker-test-{uuid4()}"
        keys.append(key)
        return jobs.create(
            EvaluationRequest(
                prompt="red blue", response="blue green", metrics=["relevance"]
            ),
            spec
            or EvaluatorSpec(
                evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0"
            ),
            key,
        )

    def publish():
        return OutboxDispatcher(
            sessions,
            publisher,
            DispatcherSettings(dispatcher_id="test-worker-dispatcher"),
        ).dispatch_once()

    try:
        assert publisher.client.ping() and not publisher.client.exists(stream)
        owned = True
        consumer.ensure_group()
        yield engine, jobs, execution, worker, publisher, create, publish
    finally:
        try:
            if owned:
                publisher.client.delete(stream)
                assert publisher.client.exists(stream) == 0
        finally:
            publisher.close()
            if keys:
                with engine.begin() as connection:
                    connection.execute(
                        delete(EvaluationJob).where(
                            EvaluationJob.idempotency_key.in_(keys)
                        )
                    )


def test_real_jaccard_completion_is_durable_before_ack(worker_harness, monkeypatch):
    engine, jobs, _, worker, publisher, create, publish = worker_harness
    job = create()
    assert publish().published == 1
    original = worker.engine.evaluate

    def evaluate(request):
        assert engine.pool.checkedout() == 0
        with engine.begin() as connection:
            connection.execute(
                select(EvaluationJob.id)
                .where(EvaluationJob.id == job.job_id)
                .with_for_update(nowait=True)
            ).scalar_one()
            attempt = connection.execute(
                select(EvaluationAttempt.status).where(
                    EvaluationAttempt.job_id == job.job_id
                )
            ).scalar_one()
            assert attempt == "processing"
        assert jobs.get(job.job_id).status == "processing"
        return original(request)

    monkeypatch.setattr(worker.engine, "evaluate", evaluate)
    original_ack = worker.consumer.acknowledge

    def acknowledge_after_commit(message):
        # A fresh session must observe both committed job and result before XACK.
        assert jobs.get(job.job_id).status == "completed"
        assert jobs.get_result(job.job_id).relevance_score == pytest.approx(1 / 3)
        with engine.connect() as connection:
            assert (
                connection.execute(
                    select(EvaluationAttempt.status).where(
                        EvaluationAttempt.job_id == job.job_id
                    )
                ).scalar_one()
                == "completed"
            )
        return original_ack(message)

    monkeypatch.setattr(worker.consumer, "acknowledge", acknowledge_after_commit)
    assert worker.run_once().acknowledged
    result = jobs.get_result(job.job_id)
    assert result.relevance_score == pytest.approx(1 / 3)
    assert result.metadata.evaluator_name == "token_overlap_jaccard"
    assert result.metadata.evaluator_version == "1.0.0"
    assert (
        result.faithfulness_score
        is result.token_usage
        is result.estimated_cost_usd
        is None
    )
    assert (
        publisher.client.xpending(publisher.stream, worker.consumer.settings.group)[
            "pending"
        ]
        == 0
    )
    with engine.connect() as connection:
        attempt = connection.execute(
            select(EvaluationAttempt.status).where(
                EvaluationAttempt.job_id == job.job_id
            )
        ).scalar_one()
        assert attempt == "completed"


def test_duplicate_notification_does_not_evaluate_twice(worker_harness, monkeypatch):
    engine, jobs, _, worker, publisher, create, publish = worker_harness
    job = create()
    publish()
    assert worker.run_once().outcome == "completed"
    fields = publisher.client.xrange(publisher.stream)[0][1]
    publisher.client.xadd(publisher.stream, fields)
    monkeypatch.setattr(
        worker.engine, "evaluate", lambda request: pytest.fail("duplicate inference")
    )
    assert worker.run_once().outcome == "terminal"
    assert jobs.get(job.job_id).status == "completed"
    with engine.connect() as connection:
        for model in (EvaluationResult, EvaluationAttempt):
            assert (
                connection.execute(
                    select(func.count())
                    .select_from(model)
                    .where(model.job_id == job.job_id)
                ).scalar_one()
                == 1
            )


def test_competing_database_claims_have_one_owner(worker_harness):
    engine, jobs, execution, worker, _, create, publish = worker_harness
    create()
    publish()
    envelope = worker.consumer.read_one().envelope()
    barrier = Barrier(2)

    def claim(name):
        barrier.wait(timeout=10)
        return execution.claim_event(envelope, name, 60)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(claim, name) for name in ("first", "second")]
        outcomes = [future.result(timeout=20) for future in futures]
    assert sum(isinstance(value, WorkerClaim) for value in outcomes) == 1
    assert ClaimDecision("busy") in outcomes
    owner = next(value for value in outcomes if isinstance(value, WorkerClaim))
    finish_barrier = Barrier(2)

    def finish():
        finish_barrier.wait(timeout=10)
        try:
            execution.complete(
                owner,
                ResultData(
                    relevance_score=1 / 3,
                    metadata=owner.job.evaluator_config,
                ),
            )
            return True
        except LifecycleConflict:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(finish) for _ in range(2)]
        assert sorted(f.result(timeout=20) for f in futures) == [False, True]
    assert jobs.get(owner.job.job_id).status == "completed"
    with engine.connect() as connection:
        for model in (EvaluationResult, EvaluationAttempt):
            assert (
                connection.execute(
                    select(func.count())
                    .select_from(model)
                    .where(model.job_id == owner.job.job_id)
                ).scalar_one()
                == 1
            )


def test_semantic_snapshot_is_failed_without_semantic_execution(worker_harness):
    engine, jobs, _, worker, _, create, publish = worker_harness
    job = create(
        EvaluatorSpec(
            evaluator_name="sentence_embedding_cosine_clipped",
            evaluator_version="1.0.0",
            model="pinned-model",
        )
    )
    publish()
    report = worker.run_once()
    assert report.outcome == "failed" and report.acknowledged
    assert jobs.get(job.job_id).error.code == "unsupported_evaluator"
    with engine.connect() as connection:
        assert (
            connection.execute(
                select(func.count())
                .select_from(EvaluationResult)
                .where(EvaluationResult.job_id == job.job_id)
            ).scalar_one()
            == 0
        )


def test_expired_token_cannot_complete_or_be_bypassed(worker_harness):
    engine, jobs, execution, worker, _, create, publish = worker_harness
    job = create()
    publish()
    claim = execution.claim_event(worker.consumer.read_one().envelope(), "owner", 60)
    data = ResultData(metadata=claim.job.evaluator_config)
    with pytest.raises(LifecycleConflict):
        jobs.complete(job.job_id, claim.job.state_version, data)
    with pytest.raises(LifecycleConflict):
        execution.complete(WorkerClaim(claim.job, uuid4()), data)
    with engine.begin() as connection:
        connection.execute(
            update(EvaluationJob)
            .where(EvaluationJob.id == job.job_id)
            .values(lease_expires_at=EvaluationJob.started_at)
        )
    with pytest.raises(LifecycleConflict):
        execution.complete(claim, data)
    assert jobs.get(job.job_id).status == "processing"
    assert jobs.get_result(job.job_id) is None


def test_result_insert_failure_rolls_back_job_and_attempt(worker_harness, monkeypatch):
    engine, jobs, _, worker, publisher, create, publish = worker_harness
    from llm_eval.persistence import jobs as repository

    job = create()
    publish()

    def fail(*args):
        raise OperationalError("injected result write failure", {}, Exception())

    monkeypatch.setattr(repository, "insert_result", fail)
    with pytest.raises(WorkerDatabaseError):
        worker.run_once()
    assert jobs.get(job.job_id).status == "processing"
    assert jobs.get_result(job.job_id) is None
    assert (
        publisher.client.xpending(publisher.stream, worker.consumer.settings.group)[
            "pending"
        ]
        == 1
    )
    with engine.connect() as connection:
        assert (
            connection.execute(
                select(EvaluationAttempt.status).where(
                    EvaluationAttempt.job_id == job.job_id
                )
            ).scalar_one()
            == "processing"
        )


def test_ack_failure_leaves_completed_result_and_pending_delivery(
    worker_harness, monkeypatch
):
    _, jobs, _, worker, publisher, create, publish = worker_harness
    job = create()
    publish()

    def fail(*args):
        raise RedisTimeoutError("injected acknowledgement failure")

    monkeypatch.setattr(publisher.client, "xack", fail)
    assert worker.run_once().outcome == "acknowledgement_failed"
    assert jobs.get_result(job.job_id).status == "completed"
    assert (
        publisher.client.xpending(publisher.stream, worker.consumer.settings.group)[
            "pending"
        ]
        == 1
    )


def test_unmatched_event_is_not_claimed_or_acknowledged(worker_harness):
    engine, jobs, _, worker, publisher, create, _ = worker_harness
    job = create()
    publisher.client.xadd(
        publisher.stream,
        {
            "event_id": str(uuid4()),
            "job_id": str(job.job_id),
            "delivery_generation": "1",
            "schema_version": "1",
        },
    )
    assert worker.run_once().outcome == "invalid_event"
    with engine.connect() as connection:
        event_id = connection.execute(
            select(EvaluationOutbox.id).where(EvaluationOutbox.job_id == job.job_id)
        ).scalar_one()
    publisher.client.xadd(
        publisher.stream,
        {
            "event_id": str(event_id),
            "job_id": str(job.job_id),
            "delivery_generation": "2",
            "schema_version": "1",
        },
    )
    assert worker.run_once().outcome == "invalid_event"
    assert jobs.get(job.job_id).status == "queued"
    assert (
        publisher.client.xpending(publisher.stream, worker.consumer.settings.group)[
            "pending"
        ]
        == 2
    )


def test_http_dispatch_worker_result_end_to_end(
    worker_harness, database, monkeypatch, request
):
    from llm_eval.evaluation.relevance import TokenOverlapEvaluator

    engine, jobs, _, worker, publisher, _, publish = worker_harness
    monkeypatch.setenv(
        "LLM_EVAL_DATABASE_URL", database[1].database_url.get_secret_value()
    )
    monkeypatch.setenv("LLM_EVAL_SEMANTIC_ENABLED", "false")
    key = f"worker-e2e-{uuid4()}"
    phase = {"name": "http", "scores": 0}
    original_score = TokenOverlapEvaluator.score

    def score_only_in_worker(self, prompt, response):
        assert phase["name"] == "worker", "Scoring occurred outside the worker"
        phase["scores"] += 1
        return original_score(self, prompt, response)

    monkeypatch.setattr(TokenOverlapEvaluator, "score", score_only_in_worker)
    try:
        with TestClient(create_app()) as client:
            submitted = client.post(
                "/evaluations",
                json={
                    "prompt": "red blue",
                    "response": "blue green",
                    "metrics": ["relevance"],
                },
                headers={"Idempotency-Key": key},
            )
            assert submitted.status_code == 202
            data = submitted.json()
            job_id = UUID(data["job_id"])
            assert data["status"] == "queued" and phase["scores"] == 0
            assert (
                client.get(submitted.headers["location"]).json()["status"] == "queued"
            )
            assert client.get(f"/evaluations/{job_id}").status_code == 202
            phase["name"] = "dispatcher"
            assert publish().published == 1
            fields = publisher.client.xrange(publisher.stream)[0][1]
            assert set(fields) == {
                "event_id",
                "job_id",
                "delivery_generation",
                "schema_version",
            }
            assert fields["job_id"] == str(job_id)
            UUID(fields["event_id"])
            assert fields["delivery_generation"] == fields["schema_version"] == "1"
            assert "red blue" not in str(fields) and "blue green" not in str(fields)
            phase["name"] = "worker"
            report = worker.run_once()
            assert report.outcome == "completed" and report.acknowledged
            phase["name"] = "http"
            retrieved = client.get(f"/evaluations/{job_id}")
            assert retrieved.status_code == 200
            result = retrieved.json()
            assert result["status"] == "completed"
            expected = 1 / 3
            assert result["relevance_score"] == pytest.approx(expected)
            assert jobs.get_result(job_id).relevance_score == result["relevance_score"]
            assert result["metadata"]["evaluator_name"] == "token_overlap_jaccard"
            assert result["metadata"]["evaluator_version"] == "1.0.0"
            assert result["faithfulness_score"] is None
            assert phase["scores"] == 1
            request.node.user_properties.extend(
                [
                    ("expected_jaccard", expected),
                    ("persisted_jaccard", result["relevance_score"]),
                ]
            )
    finally:
        with engine.begin() as connection:
            connection.execute(
                delete(EvaluationJob).where(EvaluationJob.idempotency_key == key)
            )

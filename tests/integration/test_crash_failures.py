"""Opt-in real SIGKILL boundaries and one controlled stale-worker resumption."""

import json
import os
import selectors
import signal
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from threading import Event
from time import monotonic
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update

from llm_eval.db.models import (
    EvaluationAttempt,
    EvaluationJob,
    EvaluationOutbox,
    EvaluationResult,
)
from llm_eval.services.recovery import RecoveryService
from tests.integration import test_pending as pending_tests

pending_harness = pending_tests.pending_harness

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("LLM_EVAL_RUN_CRASH_INTEGRATION") != "1",
        reason="Crash tests require approval and isolated PostgreSQL/Redis",
    ),
]
ACTOR = Path(__file__).resolve().parents[1] / "support" / "crash_actor.py"


def line_with_timeout(process):
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=10), "one-shot actor readiness timed out"
        return process.stdout.readline().strip()


@contextmanager
def actor_at(engine, publisher, worker, boundary):
    tag = "llm-eval-crash-test-" + uuid4().hex
    env = os.environ.copy()
    env.pop("LLM_EVAL_DATABASE_URL", None)
    env["PGAPPNAME"] = tag
    process = subprocess.Popen(
        [sys.executable, "-u", str(ACTOR)],
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        process.stdin.write(
            json.dumps(
                {
                    "boundary": boundary,
                    "stream": publisher.stream,
                    "group": worker.consumer.settings.group,
                }
            )
            + "\n"
        )
        process.stdin.flush()
        assert line_with_timeout(process) == "READY " + boundary, (
            "actor did not reach fault hook"
        )
        yield process
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        for pipe in (process.stdin, process.stdout, process.stderr):
            pipe.close()
        # SIGKILL closes sockets; observe PostgreSQL's actual disconnect/rollback.
        deadline = monotonic() + 5
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
            while c.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE "
                    "datname=current_database() AND application_name=:tag"
                ),
                {"tag": tag},
            ):
                assert monotonic() < deadline, (
                    "terminated actor database sessions linger"
                )
                Event().wait(0.01)


def kill(process):
    process.kill()
    assert process.wait(timeout=5) == -signal.SIGKILL


def durable(engine, job_id):
    with engine.connect() as connection:
        job = connection.execute(
            select(EvaluationJob.__table__).where(EvaluationJob.id == job_id)
        ).one()
        attempts = connection.execute(
            select(EvaluationAttempt.__table__)
            .where(EvaluationAttempt.job_id == job_id)
            .order_by(EvaluationAttempt.attempt_number)
        ).all()
        results = connection.execute(
            select(EvaluationResult.__table__).where(EvaluationResult.job_id == job_id)
        ).all()
        events = connection.execute(
            select(EvaluationOutbox.__table__)
            .where(EvaluationOutbox.job_id == job_id)
            .order_by(EvaluationOutbox.delivery_generation)
        ).all()
        return job, attempts, results, events


def expire_job(engine, job_id):
    with engine.begin() as connection:
        connection.execute(
            update(EvaluationJob)
            .where(EvaluationJob.id == job_id)
            .values(lease_expires_at=EvaluationJob.started_at)
        )


def expire_dispatch(engine, job_id):
    with engine.begin() as connection:
        connection.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.job_id == job_id)
            .values(dispatch_lease_expires_at=EvaluationOutbox.created_at)
        )


@pytest.mark.parametrize(
    "boundary",
    [
        "before_claim",
        "after_claim",
        "during_evaluation",
        "before_result_commit",
        "after_commit_before_ack",
    ],
)
def test_worker_sigkill_boundaries_recover_durably(
    pending_harness, boundary, monkeypatch
):
    (
        engine,
        sessions,
        jobs,
        _,
        old,
        new,
        pending,
        publisher,
        dispatcher,
        create,
        age,
        _,
    ) = pending_harness
    scoring = Mock(wraps=new.engine.evaluate)
    monkeypatch.setattr(new.engine, "evaluate", scoring)
    item = create()
    dispatcher.dispatch_once()
    with actor_at(engine, publisher, old, boundary) as process:
        before, attempts, results, _ = durable(engine, item.job_id)
        expected = (
            "queued"
            if boundary == "before_claim"
            else (
                "completed" if boundary == "after_commit_before_ack" else "processing"
            )
        )
        assert before.status == expected
        assert len(attempts) == (0 if expected == "queued" else 1)
        assert len(results) == (1 if expected == "completed" else 0)
        kill(process)
    job, attempts, results, events = durable(engine, item.job_id)
    assert job == before  # Including token/version and lifecycle timestamps.
    message_id = publisher.client.xrange(publisher.stream)[0][0]
    if expected == "processing":
        expire_job(engine, item.job_id)
        report = RecoveryService(sessions, jitter=lambda a, b: 0).recover_once()
        assert report[0].outcome == "retry_scheduled"
        assert RecoveryService(sessions).recover_once() == []
        retried, history, stored, next_events = durable(engine, item.job_id)
        assert retried.state_version == before.state_version + 1
        assert (
            retried.delivery_generation == 2
            and retried.submitted_at == before.submitted_at
        )
        assert history[0].status == "abandoned" and stored == []
        assert len(next_events) == 2
        assert next_events[1].available_at == retried.next_attempt_at
        age(message_id)
        reconciled = pending.recover_once().outcomes[0]
        assert reconciled.outcome == "obsolete" and reconciled.acknowledged
        assert jobs.get(item.job_id).status == "queued"
        assert dispatcher.dispatch_once().published == 1
        assert new.run_once().outcome == "completed"
    else:
        age(message_id)
        report = pending.recover_once().outcomes[0]
        assert report.acknowledged
        assert report.outcome == (
            "terminal" if expected == "completed" else "completed"
        )
    final, history, stored, _ = durable(engine, item.job_id)
    assert final.status == "completed" and len(stored) == 1
    assert stored[0].relevance_score == pytest.approx(1 / 3)
    assert history[-1].status == "completed"
    assert len(history) == (2 if expected == "processing" else 1)
    assert scoring.call_count == (0 if expected == "completed" else 1)
    # Duplicate notification following termination cannot create another result.
    fields = publisher.client.xrange(publisher.stream)[-1][1]
    publisher.client.xadd(publisher.stream, fields)
    assert new.run_once().outcome == "terminal"
    assert durable(engine, item.job_id)[2] == stored
    assert scoring.call_count == (0 if expected == "completed" else 1)


@pytest.mark.parametrize(
    "boundary", ["dispatcher_before_publish", "dispatcher_after_publish"]
)
def test_dispatcher_sigkill_leaves_recoverable_event(
    pending_harness, boundary, monkeypatch
):
    engine, _, _, _, old, new, _, publisher, dispatcher, create, _, _ = pending_harness
    scoring = Mock(wraps=new.engine.evaluate)
    monkeypatch.setattr(new.engine, "evaluate", scoring)
    item = create()
    with actor_at(engine, publisher, old, boundary) as process:
        job, attempts, results, events = durable(engine, item.job_id)
        assert job.status == "queued" and not attempts and not results
        assert events[0].published_at is None and events[0].dispatch_token is not None
        expected_messages = int(boundary == "dispatcher_after_publish")
        assert publisher.client.xlen(publisher.stream) == expected_messages
        kill(process)
    assert dispatcher.dispatch_once().claimed == 0  # Live dispatcher lease fenced.
    expire_dispatch(engine, item.job_id)
    assert dispatcher.dispatch_once().published == 1
    entries = publisher.client.xrange(publisher.stream)
    assert len(entries) == expected_messages + 1
    assert all(row[1] == entries[0][1] for row in entries)
    assert new.run_once().outcome == "completed"
    if expected_messages:
        assert new.run_once().outcome == "terminal"
    final, attempts, results, events = durable(engine, item.job_id)
    assert final.status == "completed" and len(attempts) == len(results) == 1
    assert events[0].publication_attempts == 2 and events[0].published_at is not None
    scoring.assert_called_once()


def test_paused_old_worker_cannot_finalize_after_recovery(pending_harness):
    engine, sessions, _, _, old, new, pending, publisher, dispatcher, create, age, _ = (
        pending_harness
    )
    item = create()
    dispatcher.dispatch_once()
    with actor_at(engine, publisher, old, "during_evaluation") as process:
        expire_job(engine, item.job_id)
        RecoveryService(sessions, jitter=lambda a, b: 0).recover_once()
        message = publisher.client.xrange(publisher.stream)[0][0]
        age(message)
        assert pending.recover_once().outcomes[0].outcome == "obsolete"
        dispatcher.dispatch_once()
        assert new.run_once().outcome == "completed"
        before_resume = durable(engine, item.job_id)
        process.stdin.write("CONTINUE\n")
        process.stdin.flush()
        assert line_with_timeout(process) == "DONE state_conflict"
        assert process.wait(timeout=5) == 0
    assert durable(engine, item.job_id) == before_resume
    assert [a.status for a in before_resume[1]] == ["abandoned", "completed"]


def test_three_killed_attempts_exhaust_without_result(pending_harness, monkeypatch):
    (
        engine,
        sessions,
        _,
        _,
        old,
        _,
        pending,
        publisher,
        dispatcher,
        create,
        age,
        clock,
    ) = pending_harness
    monkeypatch.setattr(
        pending.worker.engine,
        "evaluate",
        Mock(side_effect=AssertionError("superseded/failed job reevaluated")),
    )
    item = create()
    for number in range(1, 4):
        assert dispatcher.dispatch_once().published == 1
        with actor_at(engine, publisher, old, "after_claim") as process:
            kill(process)
        expire_job(engine, item.job_id)
        outcomes = RecoveryService(sessions, jitter=lambda a, b: 0).recover_once()
        assert outcomes[0].outcome == (
            "retry_scheduled" if number < 3 else "attempts_exhausted"
        )
        message = publisher.client.xrange(publisher.stream)[-1][0]
        age(message)
        clock.return_value = number * 10
        reconciled = pending.recover_once().outcomes[0]
        assert reconciled.outcome == ("obsolete" if number < 3 else "terminal")
        assert reconciled.acknowledged
    before = durable(engine, item.job_id)
    assert (
        before[0].status == "failed"
        and before[0].error_code == "execution_attempts_exhausted"
    )
    assert len(before[1]) == len(before[3]) == 3 and before[2] == []
    assert all(a.status == "abandoned" for a in before[1])
    assert RecoveryService(sessions).recover_once() == []
    assert dispatcher.dispatch_once().claimed == 0
    assert durable(engine, item.job_id) == before

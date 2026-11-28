"""Atomic submission and schema checks without a database or broker."""

import hashlib
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy import CheckConstraint, UniqueConstraint

from llm_eval.db.models import EvaluationAttempt, EvaluationJob, EvaluationOutbox
from llm_eval.persistence import jobs as repository
from llm_eval.schemas.evaluation import EvaluationRequest
from llm_eval.services.jobs import EvaluatorSpec, JobService, fingerprint

SPEC = EvaluatorSpec(evaluator_name="token_overlap_jaccard", evaluator_version="1.0.0")
REQUEST = EvaluationRequest(prompt="question", response="answer", metrics=["relevance"])


class Sessions:
    def __init__(self):
        self.session = Mock()
        self.events = []

    @contextmanager
    def begin(self):
        self.events.append("begin")
        try:
            yield self.session
        except Exception:
            self.events.append("rollback")
            raise
        else:
            self.events.append("commit")
        finally:
            self.events.append("close")


def stored_job():
    return EvaluationJob(
        id=uuid4(),
        prompt="question",
        response="answer",
        requested_metrics=["relevance"],
        evaluator_config=SPEC.model_dump(mode="json"),
        status="queued",
        state_version=0,
        submitted_at=datetime.now(UTC),
    )


def test_creation_flushes_outbox_in_same_transaction(monkeypatch):
    sessions = Sessions()
    stored = stored_job()
    insert = Mock(return_value=stored.id)
    monkeypatch.setattr(repository, "insert_job", insert)
    monkeypatch.setattr(repository, "get_job", Mock(return_value=stored))
    record = JobService(sessions).create(REQUEST, SPEC)
    assert insert.call_args.args[0] is sessions.session
    event = sessions.session.add.call_args.args[0]
    assert isinstance(event, EvaluationOutbox)
    assert event.job_id == record.job_id and event.delivery_generation == 1
    sessions.session.flush.assert_called_once()
    assert sessions.events == ["begin", "commit", "close"]
    assert record.status == "queued" and record.state_version == 0


def test_outbox_failure_rolls_back_creation(monkeypatch):
    sessions = Sessions()
    monkeypatch.setattr(repository, "insert_job", Mock(return_value=uuid4()))
    sessions.session.flush.side_effect = RuntimeError("injected outbox write failure")
    with pytest.raises(RuntimeError, match="outbox write"):
        JobService(sessions).create(REQUEST, SPEC)
    assert sessions.events == ["begin", "rollback", "close"]


def test_matching_replay_does_not_insert_event(monkeypatch):
    sessions = Sessions()
    stored = stored_job()
    stored.request_fingerprint = fingerprint(REQUEST, SPEC)
    monkeypatch.setattr(repository, "insert_job", Mock(return_value=None))
    monkeypatch.setattr(repository, "get_by_key", Mock(return_value=stored))
    event_insert = Mock()
    monkeypatch.setattr(repository, "insert_initial_outbox", event_insert)
    assert JobService(sessions).create(REQUEST, SPEC, "key").job_id == stored.id
    event_insert.assert_not_called()
    assert sessions.events == ["begin", "commit", "close"]


@pytest.mark.parametrize("model", [EvaluationOutbox, EvaluationAttempt])
def test_delivery_records_have_cascading_job_foreign_keys(model):
    fk = next(iter(model.__table__.c.job_id.foreign_keys))
    assert fk.target_fullname == "evaluation_jobs.id" and fk.ondelete == "CASCADE"
    assert not {"prompt", "response", "reference_context", "payload", "result"} & set(
        model.__table__.c.keys()
    )


def test_outbox_generation_and_attempt_uniqueness():
    for model, columns in [
        (EvaluationOutbox, {"job_id", "delivery_generation"}),
        (EvaluationAttempt, {"job_id", "attempt_number"}),
        (EvaluationAttempt, {"claim_token"}),
    ]:
        assert any(
            isinstance(c, UniqueConstraint) and set(c.columns.keys()) == columns
            for c in model.__table__.constraints
        )
    assert "evaluation_results" not in {
        fk.target_fullname.split(".")[0]
        for fk in EvaluationAttempt.__table__.foreign_keys
    }


def test_execution_defaults_are_neutral_and_nullable():
    table = EvaluationJob.__table__
    assert str(table.c.attempt_count.server_default.arg) == "0"
    assert str(table.c.delivery_generation.server_default.arg) == "1"
    for name in ("next_attempt_at", "claim_token", "worker_id", "lease_expires_at"):
        assert table.c[name].nullable and table.c[name].server_default is None
    checks = {
        c.name: str(c.sqltext)
        for c in table.constraints
        if isinstance(c, CheckConstraint)
    }
    assert "status = 'processing'" in checks["ck_evaluation_jobs_lease"]
    assert "status = 'queued'" in checks["ck_evaluation_jobs_next_attempt"]


def test_initial_migration_remains_unchanged():
    initial = Path(__file__).parents[1] / "alembic/versions/0001_evaluation_schema.py"
    assert (
        hashlib.sha256(initial.read_bytes()).hexdigest()
        == "6efea01c98a111941704abfd37a400d76c953680fe8def4e4e8460c05bf4c692"
    )


def test_new_migration_only_adds_schema_without_backfill():
    import ast
    from io import StringIO

    from alembic.config import Config

    from alembic import command

    path = Path(__file__).parents[1] / "alembic/versions/0002_outbox_execution.py"
    tree = ast.parse(path.read_text())
    upgrade = next(
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "upgrade"
    )
    calls = [
        n
        for n in ast.walk(upgrade)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and isinstance(n.func.value, ast.Name)
        and n.func.value.id == "op"
        and n.func.attr != "f"
    ]
    assert {n.func.attr for n in calls} == {
        "add_column",
        "create_check_constraint",
        "create_index",
        "create_table",
    }
    assert {
        ast.literal_eval(n.args[0]) for n in calls if n.func.attr == "create_table"
    } == {"evaluation_outbox", "evaluation_attempts"}
    buffer = StringIO()
    config = Config(str(path.parents[2] / "alembic.ini"), output_buffer=buffer)
    command.upgrade(config, "0001_evaluation_schema:0002_outbox_execution", sql=True)
    sql = buffer.getvalue()
    assert "INSERT INTO evaluation_outbox" not in sql
    assert "INSERT INTO evaluation_attempts" not in sql
    assert "UPDATE evaluation_jobs" not in sql
    assert "ALTER TABLE evaluation_results" not in sql
    assert "DROP " not in sql

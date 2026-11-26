"""Database-independent schema/DDL checks; no migration is applied to a server."""

import re
import subprocess
import sys
from io import StringIO
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
import sqlalchemy
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import CheckConstraint, insert, inspect
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex, CreateTable

from alembic import command
from llm_eval.db.models import Base, EvaluationJob, EvaluationResult
from llm_eval.schemas.evaluation import JobStatus

ROOT = Path(__file__).parents[1]
REVISION = "0001_evaluation_schema"
MEASUREMENTS = [
    "relevance_score",
    "faithfulness_score",
    "processing_latency_ms",
    "input_tokens",
    "output_tokens",
    "estimated_cost_usd",
]


def render_migration(operation: str, revision: str) -> str:
    buffer = StringIO()
    config = Config(str(ROOT / "alembic.ini"), output_buffer=buffer)
    getattr(command, operation)(config, revision, sql=True)
    return buffer.getvalue()


@pytest.fixture
def offline_sql(monkeypatch: pytest.MonkeyPatch) -> str:
    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("offline migration must not create an engine or connect")

    monkeypatch.setattr(sqlalchemy, "create_engine", forbidden)
    monkeypatch.setattr(psycopg, "connect", forbidden)
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "invalid-and-must-not-be-read")
    return render_migration("upgrade", "head")


def check_sql(table_name: str) -> dict[str, str]:
    return {
        constraint.name: str(constraint.sqltext)
        for constraint in Base.metadata.tables[table_name].constraints
        if isinstance(constraint, CheckConstraint)
    }


def normalize(sql: str) -> str:
    return " ".join(sql.split())


def table_definition(sql: str, name: str) -> tuple[list[str], list[str]]:
    match = re.search(rf"CREATE TABLE {name} \((.*?)\n\)\s*;", sql, re.S)
    assert match is not None
    lines = [
        normalize(line.strip().rstrip(","))
        for line in match[1].splitlines()
        if line.strip()
    ]
    columns = [line for line in lines if not line.startswith("CONSTRAINT ")]
    constraints = sorted(line for line in lines if line.startswith("CONSTRAINT "))
    columns.extend(
        normalize(value)
        for value in re.findall(rf"ALTER TABLE {name} ADD COLUMN (.*?);", sql, re.S)
    )
    constraints.extend(
        "CONSTRAINT " + normalize(value)
        for value in re.findall(rf"ALTER TABLE {name} ADD CONSTRAINT (.*?);", sql, re.S)
    )
    return columns, sorted(constraints)


def test_schema_and_types() -> None:
    assert set(Base.metadata.tables) == {
        "evaluation_jobs",
        "evaluation_results",
        "evaluation_outbox",
        "evaluation_attempts",
    }
    jobs = EvaluationJob.__table__
    results = EvaluationResult.__table__
    assert isinstance(jobs.c.id.type, postgresql.UUID)
    assert isinstance(jobs.c.requested_metrics.type, postgresql.ARRAY)
    assert isinstance(jobs.c.evaluator_config.type, postgresql.JSONB)
    assert jobs.c.evaluator_config.type.none_as_null
    assert isinstance(results.c.additional_metadata.type, postgresql.JSONB)
    assert results.c.additional_metadata.type.none_as_null
    assert (
        results.c.estimated_cost_usd.type.precision,
        results.c.estimated_cost_usd.type.scale,
    ) == (20, 10)
    assert results.c.input_tokens.type.__class__ is sqlalchemy.BigInteger


@pytest.mark.parametrize("field", MEASUREMENTS)
def test_measurements_remain_nullable_without_zero_defaults(field: str) -> None:
    column = EvaluationResult.__table__.c[field]
    assert column.nullable
    assert column.default is None and column.server_default is None
    compiled = (
        insert(EvaluationResult)
        .values(**{"job_id": uuid4(), field: None})
        .compile(dialect=postgresql.dialect())
    )
    assert compiled.params[field] is None


def test_one_to_one_foreign_key_and_cascade() -> None:
    results = EvaluationResult.__table__
    assert [column.name for column in results.primary_key] == ["job_id"]
    foreign_key = next(iter(results.c.job_id.foreign_keys))
    assert foreign_key.target_fullname == "evaluation_jobs.id"
    assert foreign_key.ondelete == "CASCADE"
    relation = inspect(EvaluationJob).relationships["result"]
    assert not relation.uselist
    assert relation.passive_deletes
    assert relation.lazy == "raise"


def test_database_clock_and_timezone_types() -> None:
    jobs = EvaluationJob.__table__
    results = EvaluationResult.__table__
    for column in [
        jobs.c.submitted_at,
        jobs.c.started_at,
        jobs.c.finished_at,
        results.c.created_at,
    ]:
        assert isinstance(column.type, postgresql.TIMESTAMP)
        assert column.type.timezone
    for column in [jobs.c.submitted_at, results.c.created_at]:
        assert str(column.server_default.arg) == "clock_timestamp()"
    assert jobs.c.started_at.server_default is None
    assert jobs.c.finished_at.server_default is None


def test_all_constraints_are_named_and_indexes_are_focused() -> None:
    constraints = [
        constraint
        for table in Base.metadata.tables.values()
        for constraint in table.constraints
    ]
    assert all(constraint.name for constraint in constraints)
    assert len({constraint.name for constraint in constraints}) == len(constraints)
    assert len(check_sql("evaluation_jobs")) == 21
    assert len(check_sql("evaluation_results")) == 8
    indexes = {index.name: index for index in EvaluationJob.__table__.indexes}
    assert set(indexes) == {
        "ix_evaluation_jobs_submitted_at_id",
        "ix_evaluation_jobs_queued_submitted_at_id",
        "ix_evaluation_jobs_expired_leases",
    }
    partial = indexes["ix_evaluation_jobs_queued_submitted_at_id"]
    assert str(partial.dialect_options["postgresql"]["where"]) == "status = 'queued'"
    assert not EvaluationResult.__table__.indexes


def test_status_vocabulary_matches_public_contract() -> None:
    constraint = check_sql("evaluation_jobs")["ck_evaluation_jobs_status"]
    assert set(re.findall(r"'([^']+)'", constraint)) == {
        status.value for status in JobStatus
    }


def test_lifecycle_guards_and_idempotency() -> None:
    checks = check_sql("evaluation_jobs")
    lifecycle = checks["ck_evaluation_jobs_status_timestamps"]
    assert (
        "status = 'queued' AND started_at IS NULL AND finished_at IS NULL" in lifecycle
    )
    assert "status = 'processing' AND started_at IS NOT NULL" in lifecycle
    assert "status = 'completed' AND started_at IS NOT NULL" in lifecycle
    assert "status = 'failed' AND finished_at IS NOT NULL" in lifecycle
    assert "finished_at >= started_at" in checks["ck_evaluation_jobs_timestamp_order"]
    assert "started_at >= submitted_at" in checks["ck_evaluation_jobs_timestamp_order"]
    assert "state_version >= 0" in checks["ck_evaluation_jobs_state_version"]
    assert (
        "request_fingerprint IS NOT NULL"
        in checks["ck_evaluation_jobs_idempotency_pair"]
    )
    unique = [
        c
        for c in EvaluationJob.__table__.constraints
        if isinstance(c, sqlalchemy.UniqueConstraint)
    ]
    assert len(unique) == 1
    assert list(unique[0].columns.keys()) == ["idempotency_key"]


def test_score_and_finite_measurement_guards() -> None:
    checks = check_sql("evaluation_results")
    for metric in ["relevance", "faithfulness"]:
        assert (
            f"{metric}_score BETWEEN 0 AND 1"
            in checks[f"ck_evaluation_results_{metric}_score"]
        )
    assert (
        "processing_latency_ms >= 0"
        in checks["ck_evaluation_results_processing_latency"]
    )
    assert (
        "< 'Infinity'::double precision"
        in checks["ck_evaluation_results_processing_latency"]
    )
    assert "< 'Infinity'::numeric" in checks["ck_evaluation_results_estimated_cost"]


@pytest.mark.parametrize("table_name", list(Base.metadata.tables))
def test_frozen_migration_matches_model_ddl(offline_sql: str, table_name: str) -> None:
    expected = (
        str(
            CreateTable(Base.metadata.tables[table_name]).compile(
                dialect=postgresql.dialect()
            )
        )
        + ";"
    )
    assert table_definition(offline_sql, table_name) == table_definition(
        expected, table_name
    )


def test_offline_migration_includes_indexes_and_version(offline_sql: str) -> None:
    assert offline_sql.startswith("BEGIN;") and offline_sql.rstrip().endswith("COMMIT;")
    assert REVISION in offline_sql
    assert offline_sql.index("CREATE TABLE evaluation_jobs") < offline_sql.index(
        "CREATE TABLE evaluation_results"
    )
    for index in EvaluationJob.__table__.indexes:
        expected = str(CreateIndex(index).compile(dialect=postgresql.dialect()))
        assert normalize(expected) in normalize(offline_sql)


def test_offline_downgrade_order_and_revision_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "invalid-and-must-not-be-read")
    sql = render_migration("downgrade", "head:base")
    assert sql.index("DROP TABLE evaluation_results") < sql.index(
        "DROP TABLE evaluation_jobs"
    )
    config = Config(str(ROOT / "alembic.ini"))
    scripts = ScriptDirectory.from_config(config)
    assert scripts.get_heads() == ["0003_outbox_reconciliation"]
    assert (
        scripts.get_revision("0003_outbox_reconciliation").down_revision
        == "0002_outbox_execution"
    )
    assert scripts.get_revision("0002_outbox_execution").down_revision == REVISION
    assert scripts.get_revision(REVISION).down_revision is None


def test_fresh_application_and_model_imports_never_connect() -> None:
    code = (
        "import sqlalchemy, psycopg; "
        "forbidden=lambda *a, **k: "
        "(_ for _ in ()).throw(AssertionError('connection')); "
        "sqlalchemy.create_engine=forbidden; psycopg.connect=forbidden; "
        "import llm_eval.main; import llm_eval.db.models; "
        "assert llm_eval.main.create_app().title"
    )
    subprocess.run([sys.executable, "-I", "-c", code], check=True, cwd=ROOT)

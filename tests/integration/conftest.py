"""Shared opt-in PostgreSQL fixture: validate an existing empty test schema only."""

import os

import pytest
from sqlalchemy import func, inspect, select, text
from sqlalchemy.engine import make_url

from llm_eval.config import DatabaseSettings
from llm_eval.db.models import (
    EvaluationAttempt,
    EvaluationJob,
    EvaluationOutbox,
    EvaluationResult,
)
from llm_eval.db.session import build_engine


@pytest.fixture(scope="session")
def database():
    raw = os.environ.get("LLM_EVAL_INTEGRATION_DATABASE_URL")
    if not raw:
        pytest.skip(
            "Dedicated integration URL not supplied; no database setup performed"
        )
    settings = DatabaseSettings(database_url=raw)
    url = make_url(settings.database_url.get_secret_value())
    if (
        url.database != "llm_eval_test"
        or url.host not in {"127.0.0.1", "localhost"}
        or url.port != 55432
        or url.query
    ):
        pytest.fail(
            "Integration URL must target local llm_eval_test:55432 only", pytrace=False
        )
    engine = build_engine(settings)
    try:
        with engine.connect() as connection:
            assert (
                connection.exec_driver_sql("SELECT current_database()").scalar_one()
                == "llm_eval_test"
            )
            revisions = (
                connection.execute(text("SELECT version_num FROM alembic_version"))
                .scalars()
                .all()
            )
            if revisions in (["0001_evaluation_schema"], ["0002_outbox_execution"]):
                pytest.skip(
                    "Migration 0003_outbox_reconciliation is not applied; "
                    "no database writes performed"
                )
            assert revisions == ["0003_outbox_reconciliation"], (
                "Unexpected test revision"
            )
            assert set(inspect(connection).get_table_names()) == {
                "evaluation_jobs",
                "evaluation_results",
                "evaluation_outbox",
                "evaluation_attempts",
                "alembic_version",
            }, "Unexpected test schema; no setup or cleanup performed"
            for model in (
                EvaluationJob,
                EvaluationResult,
                EvaluationOutbox,
                EvaluationAttempt,
            ):
                assert (
                    connection.execute(
                        select(func.count()).select_from(model)
                    ).scalar_one()
                    == 0
                ), "Unexpected existing test records; refusing to proceed"
        yield engine, settings
        with engine.connect() as connection:
            for model in (
                EvaluationJob,
                EvaluationResult,
                EvaluationOutbox,
                EvaluationAttempt,
            ):
                assert (
                    connection.execute(
                        select(func.count()).select_from(model)
                    ).scalar_one()
                    == 0
                ), "Integration records were not cleaned up"
    finally:
        engine.dispose()

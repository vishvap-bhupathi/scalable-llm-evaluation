"""Revision-0003 CHECK enforcement; every test uses a rollback-only transaction."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import insert, select, text, update
from sqlalchemy.exc import IntegrityError

from llm_eval.db.models import EvaluationJob, EvaluationOutbox

pytestmark = pytest.mark.integration


@pytest.fixture
def metadata_row(database):
    engine, _ = database
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            job_id = uuid4()
            connection.execute(
                insert(EvaluationJob).values(
                    id=job_id,
                    prompt="metadata verification",
                    response="test response",
                    requested_metrics=["relevance"],
                    evaluator_config={},
                )
            )
            outbox_id = connection.execute(
                insert(EvaluationOutbox)
                .values(job_id=job_id, delivery_generation=1)
                .returning(EvaluationOutbox.id)
            ).scalar_one()
            yield connection, outbox_id
        finally:
            transaction.rollback()


@pytest.mark.parametrize(
    "value",
    [
        None,
        "0-1",
        "1-0",
        "1700000000000-42",
        "18446744073709551615-18446744073709551615",
    ],
)
def test_valid_redis_ids_round_trip(metadata_row, value):
    connection, oid = metadata_row
    connection.execute(
        update(EvaluationOutbox)
        .where(EvaluationOutbox.id == oid)
        .values(redis_message_id=value)
    )
    assert (
        connection.scalar(
            select(EvaluationOutbox.redis_message_id).where(EvaluationOutbox.id == oid)
        )
        == value
    )


@pytest.mark.parametrize(
    "value",
    [
        "",
        "0-0",
        "-1-0",
        "1--1",
        "01-0",
        "1-00",
        "1.0-0",
        "1",
        "1-2-3",
        "*",
        "1-*",
        "１-0",
        "1-0\n",
        "18446744073709551616-0",
        "0-18446744073709551616",
        "184467440737095516150-0",
    ],
)
def test_invalid_redis_ids_rejected_by_named_check(metadata_row, value):
    connection, oid = metadata_row
    with pytest.raises(IntegrityError) as caught:
        with connection.begin_nested():
            connection.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.id == oid)
                .values(redis_message_id=value)
            )
    assert caught.value.orig.sqlstate == "23514"
    assert (
        caught.value.orig.diag.constraint_name
        == "ck_evaluation_outbox_redis_message_id"
    )
    assert (
        connection.scalar(
            select(EvaluationOutbox.redis_message_id).where(EvaluationOutbox.id == oid)
        )
        is None
    )


@pytest.mark.parametrize("name", ["reconciliation_failures", "redelivery_count"])
def test_negative_counters_rejected_by_named_checks(metadata_row, name):
    connection, oid = metadata_row
    with pytest.raises(IntegrityError) as caught:
        with connection.begin_nested():
            connection.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.id == oid)
                .values(**{name: -1})
            )
    assert caught.value.orig.sqlstate == "23514"
    assert caught.value.orig.diag.constraint_name == f"ck_evaluation_outbox_{name}"
    assert (
        connection.scalar(
            select(EvaluationOutbox.__table__.c[name]).where(EvaluationOutbox.id == oid)
        )
        == 0
    )


@pytest.mark.parametrize("value", ["infinity", "-infinity"])
def test_nonfinite_reconciliation_time_rejected(metadata_row, value):
    connection, oid = metadata_row
    with pytest.raises(IntegrityError) as caught:
        with connection.begin_nested():
            connection.execute(
                update(EvaluationOutbox)
                .where(EvaluationOutbox.id == oid)
                .values(next_reconciliation_at=text(f"'{value}'::timestamptz"))
            )
    assert (
        caught.value.orig.diag.constraint_name
        == "ck_evaluation_outbox_next_reconciliation_finite"
    )


@pytest.mark.parametrize("published", [False, True])
def test_neutral_defaults_and_unknown_id_are_valid_in_both_states(
    metadata_row, published
):
    connection, oid = metadata_row
    if published:
        connection.execute(
            update(EvaluationOutbox)
            .where(EvaluationOutbox.id == oid)
            .values(published_at=EvaluationOutbox.created_at)
        )
    row = connection.execute(
        select(EvaluationOutbox.__table__).where(EvaluationOutbox.id == oid)
    ).one()
    assert row.redis_message_id is row.next_reconciliation_at is None
    assert row.reconciliation_failures == row.redelivery_count == 0
    assert (row.published_at is not None) == published


def test_finite_aware_timestamp_and_positive_counters_round_trip(metadata_row):
    connection, oid = metadata_row
    stamp = datetime(2030, 1, 1, tzinfo=UTC)
    connection.execute(
        update(EvaluationOutbox)
        .where(EvaluationOutbox.id == oid)
        .values(
            next_reconciliation_at=stamp, reconciliation_failures=2, redelivery_count=3
        )
    )
    row = connection.execute(
        select(EvaluationOutbox.__table__).where(EvaluationOutbox.id == oid)
    ).one()
    assert (
        row.next_reconciliation_at == stamp
        and row.next_reconciliation_at.utcoffset().total_seconds() == 0
    )
    assert row.reconciliation_failures == 2 and row.redelivery_count == 3

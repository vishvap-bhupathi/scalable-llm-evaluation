"""Offline metadata/migration contracts; no live PostgreSQL constraint execution."""

import ast
import hashlib
import re
from datetime import UTC, datetime
from io import StringIO
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
import sqlalchemy as sa
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex

from alembic import command
from llm_eval.db.models import EvaluationOutbox

ROOT = Path(__file__).parents[1]
REVISION = "0003_outbox_reconciliation"
PREVIOUS = "0002_outbox_execution"
NEW_FIELDS = {
    "redis_message_id",
    "next_reconciliation_at",
    "reconciliation_failures",
    "redelivery_count",
}
NEW_CHECKS = {
    "ck_evaluation_outbox_redis_message_id",
    "ck_evaluation_outbox_next_reconciliation_finite",
    "ck_evaluation_outbox_reconciliation_failures",
    "ck_evaluation_outbox_redelivery_count",
}
INDEX = "ix_evaluation_outbox_reconciliation_due"


def checks():
    return {
        c.name: str(c.sqltext)
        for c in EvaluationOutbox.__table__.constraints
        if isinstance(c, sa.CheckConstraint)
    }


@pytest.fixture
def migration_sql(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("offline SQL must not construct an engine or connect")

    monkeypatch.setattr(sa, "create_engine", forbidden)
    monkeypatch.setattr(psycopg, "connect", forbidden)
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "invalid-and-must-not-be-read")
    results = []
    for operation, target in [
        (command.upgrade, f"{PREVIOUS}:{REVISION}"),
        (command.downgrade, f"{REVISION}:{PREVIOUS}"),
    ]:
        output = StringIO()
        operation(
            Config(str(ROOT / "alembic.ini"), output_buffer=output), target, sql=True
        )
        results.append(output.getvalue())
    return results


def test_neutral_nullable_reconciliation_fields():
    table = EvaluationOutbox.__table__
    for name in ("redis_message_id", "next_reconciliation_at"):
        assert table.c[name].nullable
        assert table.c[name].default is table.c[name].server_default is None
    assert isinstance(table.c.redis_message_id.type, sa.String)
    assert table.c.redis_message_id.type.length == 41
    assert isinstance(table.c.next_reconciliation_at.type, postgresql.TIMESTAMP)
    assert table.c.next_reconciliation_at.type.timezone


@pytest.mark.parametrize("name", ["reconciliation_failures", "redelivery_count"])
def test_counters_are_nonnullable_integers_with_database_zero_default(name):
    column = EvaluationOutbox.__table__.c[name]
    assert isinstance(column.type, sa.Integer) and not column.nullable
    assert str(column.server_default.arg) == "0"
    assert checks()[f"ck_evaluation_outbox_{name}"] == f"{name} >= 0"


def test_timestamp_constraint_allows_null_and_rejects_infinity():
    assert checks()["ck_evaluation_outbox_next_reconciliation_finite"] == (
        "next_reconciliation_at IS NULL OR isfinite(next_reconciliation_at)"
    )


@pytest.mark.parametrize(
    "value,pattern_matches",
    [
        ("0-1", True),
        ("1-0", True),
        ("1700000000000-42", True),
        ("18446744073709551615-18446744073709551615", True),
        ("", False),
        ("-", False),
        ("1", False),
        ("1-2-3", False),
        ("01-0", False),
        ("1-00", False),
        ("-1-0", False),
        ("1.0-0", False),
        ("+1-0", False),
        ("1-a", False),
        ("１-0", False),
        ("1-0\n", False),
        ("184467440737095516150-0", False),
    ],
)
def test_canonical_message_id_constraint_pattern(value, pattern_matches):
    # Exercise the regexp extracted from the actual CHECK; numeric SQL guards below
    # cover the unsigned-64 boundary. Server enforcement awaits migration approval.
    sql = checks()["ck_evaluation_outbox_redis_message_id"]
    pattern = re.search(r"~ '([^']+)'", sql).group(1)
    assert bool(re.fullmatch(pattern, value)) is pattern_matches


def test_id_constraint_guards_casts_sentinel_and_unsigned_bounds():
    sql = checks()["ck_evaluation_outbox_redis_message_id"]
    assert sql.startswith("redis_message_id IS NULL OR CASE WHEN")
    assert "redis_message_id <> '0-0'" in sql
    for part in (1, 2):
        assert (
            f"split_part(redis_message_id, '-', {part})::numeric <= "
            "18446744073709551615" in sql
        )
    assert sql.endswith("ELSE FALSE END")
    # Never cast malformed identifiers outside the guarded CASE expression.
    assert sql.index("THEN") < sql.index("::numeric")


def test_partial_due_index_preserves_legacy_published_fallback():
    indexes = {i.name: i for i in EvaluationOutbox.__table__.indexes}
    assert set(indexes) == {
        INDEX,
        "ix_evaluation_outbox_due",
        "ix_evaluation_outbox_published",
    }
    assert list(indexes[INDEX].columns.keys()) == ["next_reconciliation_at", "id"]
    assert not indexes[INDEX].unique
    assert str(indexes[INDEX].dialect_options["postgresql"]["where"]) == (
        "published_at IS NOT NULL AND next_reconciliation_at IS NOT NULL"
    )
    assert (
        str(indexes["ix_evaluation_outbox_due"].dialect_options["postgresql"]["where"])
        == "published_at IS NULL"
    )
    assert (
        str(
            indexes["ix_evaluation_outbox_published"].dialect_options["postgresql"][
                "where"
            ]
        )
        == "published_at IS NOT NULL"
    )


@pytest.mark.parametrize("published", [False, True])
def test_legacy_insert_does_not_require_new_metadata(published):
    values = {"job_id": uuid4(), "delivery_generation": 1}
    if published:
        values["published_at"] = datetime.now(UTC)
    statement = (
        sa.insert(EvaluationOutbox)
        .values(**values)
        .compile(dialect=postgresql.dialect())
    )
    assert NEW_FIELDS.isdisjoint(statement.params)
    # Existing published entries need no inferred or fabricated Redis ID.
    assert (
        "redis_message_id IS NULL" in checks()["ck_evaluation_outbox_redis_message_id"]
    )


def operations(function):
    tree = ast.parse((ROOT / "alembic/versions" / f"{REVISION}.py").read_text())
    method = next(
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == function
    )
    return [
        n
        for n in ast.walk(method)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and isinstance(n.func.value, ast.Name)
        and n.func.value.id == "op"
        and n.func.attr != "f"
    ]


def test_upgrade_only_adds_the_approved_columns_checks_and_index():
    calls = operations("upgrade")
    assert [c.func.attr for c in calls].count("add_column") == 4
    assert [c.func.attr for c in calls].count("create_check_constraint") == 4
    assert [c.func.attr for c in calls].count("create_index") == 1
    assert len(calls) == 9
    assert all(
        ast.literal_eval(c.args[0]) == "evaluation_outbox"
        for c in calls
        if c.func.attr == "add_column"
    )
    assert {
        ast.literal_eval(c.args[1].args[0])
        for c in calls
        if c.func.attr == "add_column"
    } == NEW_FIELDS
    assert {
        ast.literal_eval(c.args[0])
        for c in calls
        if c.func.attr == "create_check_constraint"
    } == NEW_CHECKS


def test_offline_upgrade_matches_models_without_backfill(migration_sql):
    up, _ = migration_sql
    table = EvaluationOutbox.__table__

    def normalize(s):
        return " ".join(s.split())

    for name in NEW_FIELDS:
        expected = str(
            sa.schema.CreateColumn(table.c[name]).compile(dialect=postgresql.dialect())
        )
        assert (
            f"ALTER TABLE evaluation_outbox ADD COLUMN {normalize(expected)};"
            in normalize(up)
        )
    for name in NEW_CHECKS:
        assert f"ADD CONSTRAINT {name} CHECK ({checks()[name]})" in normalize(up)
    index = next(i for i in table.indexes if i.name == INDEX)
    assert normalize(
        str(CreateIndex(index).compile(dialect=postgresql.dialect()))
    ) in normalize(up)
    assert (
        "UPDATE evaluation_outbox" not in up
        and "INSERT INTO evaluation_outbox" not in up
    )
    assert "DELETE " not in up and "DROP " not in up
    assert "ALTER TABLE evaluation_jobs" not in up


def test_downgrade_only_removes_new_metadata_in_safe_order(migration_sql):
    _, down = migration_sql
    calls = operations("downgrade")
    assert len(calls) == 9
    assert {c.func.attr for c in calls} == {
        "drop_index",
        "drop_constraint",
        "drop_column",
    }
    assert {
        ast.literal_eval(c.args[1]) for c in calls if c.func.attr == "drop_column"
    } == NEW_FIELDS
    assert {
        ast.literal_eval(c.args[0]) for c in calls if c.func.attr == "drop_constraint"
    } == NEW_CHECKS
    assert (
        down.index("DROP INDEX")
        < down.index("DROP CONSTRAINT")
        < down.index("DROP COLUMN")
    )
    assert "DROP TABLE" not in down and "UPDATE evaluation_outbox" not in down


def test_revision_chain_and_prior_migrations_are_unchanged():
    scripts = ScriptDirectory.from_config(Config(str(ROOT / "alembic.ini")))
    assert scripts.get_heads() == [REVISION]
    assert scripts.get_revision(REVISION).down_revision == PREVIOUS
    for name, digest in {
        "0001_evaluation_schema": (
            "6efea01c98a111941704abfd37a400d76c953680fe8def4e4e8460c05bf4c692"
        ),
        PREVIOUS: "eea732b17416c2cab7dbbf5d06cd0c1510a03cfa86706f74931cd430851e19ce",
    }.items():
        assert (
            hashlib.sha256(
                (ROOT / "alembic/versions" / f"{name}.py").read_bytes()
            ).hexdigest()
            == digest
        )


def test_original_lease_shape_allows_both_reservation_states():
    lease = checks()["ck_evaluation_outbox_lease"]
    assert "published_at" not in lease
    for field in ("dispatch_token", "dispatcher_id", "dispatch_lease_expires_at"):
        assert f"{field} IS NULL" in lease and f"{field} IS NOT NULL" in lease
    assert "isfinite(dispatch_lease_expires_at)" in lease
    assert "dispatch_lease_expires_at >= created_at" in lease
    assert "uq_evaluation_outbox_job_generation" in {
        c.name for c in EvaluationOutbox.__table__.constraints
    }

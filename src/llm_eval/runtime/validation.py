"""Explicit read-only checks; never dispatch, consume, or initialize groups."""

from redis.exceptions import RedisError
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from llm_eval.dispatch.inspection import stream_id
from llm_eval.dispatch.publisher import RedisSettings, build_redis_client
from llm_eval.runtime.config import RuntimeSettings


class RuntimeValidationError(RuntimeError):
    """Safe runtime error with no credentials, SQL, or raw dependency diagnostics."""


def validate_resources(settings: RuntimeSettings) -> None:
    settings.require_authorization()
    engine = client = None
    try:
        engine = create_engine(
            settings.database_url.get_secret_value(),
            hide_parameters=True,
            echo=False,
            pool_size=1,
            max_overflow=0,
            connect_args={
                "connect_timeout": 3,
                "options": "-c default_transaction_read_only=on "
                "-c statement_timeout=2000 "
                "-c lock_timeout=1000 -c timezone=UTC",
            },
        )
        with engine.connect() as connection:
            expected_db = (
                "llm_eval_test"
                if settings.environment == "isolated_test"
                else "llm_eval_dev"
            )
            actual = connection.execute(
                text(
                    "SELECT current_database(), inet_server_port(), "
                    "current_setting('server_version_num')::integer"
                )
            ).one()
            if (
                actual[0] != expected_db
                or actual[1] != 5432
                or not 170000 <= actual[2] < 180000
            ):
                raise RuntimeValidationError("PostgreSQL identity mismatch.")
            revisions = (
                connection.execute(text("SELECT version_num FROM alembic_version"))
                .scalars()
                .all()
            )
            if revisions != [settings.expected_revision]:
                raise RuntimeValidationError("PostgreSQL revision mismatch.")
        client = build_redis_client(
            RedisSettings(
                host=settings.redis_host,
                port=settings.redis_port,
                password=settings.redis_password,
            )
        )
        if client.ping() is not True:
            raise RuntimeValidationError("Redis identity check failed.")
        info = client.info("server")
        if (
            not isinstance(info, dict)
            or info.get("run_id") != settings.expected_redis_run_id
        ):
            raise RuntimeValidationError("Redis identity mismatch.")
        groups = client.xinfo_groups(settings.stream)
        if (
            not isinstance(groups, list)
            or len(groups) > 100
            or any(not isinstance(row, dict) for row in groups)
        ):
            raise RuntimeValidationError("Redis group configuration mismatch.")
        matching = [row for row in groups if row.get("name") == settings.group]
        if len(matching) != 1:
            raise RuntimeValidationError("Redis group configuration mismatch.")
        stream_id(matching[0].get("last-delivered-id"))
    except RuntimeValidationError:
        raise
    except (SQLAlchemyError, RedisError, ValueError, TypeError, KeyError, IndexError):
        raise RuntimeValidationError("Runtime resource validation failed.") from None
    finally:
        try:
            if client is not None:
                try:
                    client.close()
                except RedisError:
                    raise RuntimeValidationError(
                        "Runtime resource cleanup failed."
                    ) from None
        finally:
            if engine is not None:
                try:
                    engine.dispose()
                except SQLAlchemyError:
                    raise RuntimeValidationError(
                        "Runtime resource cleanup failed."
                    ) from None

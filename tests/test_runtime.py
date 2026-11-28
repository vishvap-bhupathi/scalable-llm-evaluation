"""Runtime foundation tests never contact PostgreSQL, Redis, or Docker."""

import signal
import subprocess
import sys
import tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.exc import OperationalError

from llm_eval.runtime import cli, validation
from llm_eval.runtime.config import RuntimeRole, RuntimeSettings
from llm_eval.runtime.control import StopToken, process_identity, stop_signals


@pytest.fixture(autouse=True)
def clean_runtime_env(monkeypatch):
    import os

    for key in os.environ:
        if key.startswith("LLM_EVAL_RUNTIME_"):
            monkeypatch.delenv(key)


def valid(**changes):
    return RuntimeSettings(
        **(
            {
                "role": "worker",
                "enabled": True,
                "environment": "isolated_test",
                "authorization": "isolated-test-only",
                "database_url": "postgresql+psycopg://user:private-password@127.0.0.1:55432/llm_eval_test",
                "redis_port": 56380,
                "redis_password": "private-redis",
                "expected_redis_run_id": "a" * 40,
                "stream": "llm-eval:test:runtime:unit",
                "group": "runtime-test-unit",
            }
            | changes
        )
    )


def test_default_disabled_and_separate_from_api_environment(monkeypatch):
    monkeypatch.setenv("LLM_EVAL_DATABASE_URL", "private-invalid-url")
    monkeypatch.setenv("LLM_EVAL_SEMANTIC_ENABLED", "true")
    settings = RuntimeSettings(role="dispatcher")
    assert not settings.enabled and not settings.semantic_enabled
    assert settings.database_url is None and settings.authorization == "none"
    with pytest.raises(ValueError, match="disabled"):
        settings.require_authorization()


@pytest.mark.parametrize("role", list(RuntimeRole))
def test_valid_isolated_settings(role):
    settings = valid(role=role)
    settings.require_authorization()
    assert (
        settings.role == role
        and settings.expected_revision == "0003_outbox_reconciliation"
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"authorization": "none"},
        {"authorization": "development-explicitly-approved"},
        {"environment": None},
        {"environment": "production"},
        {"database_url": None},
        {"redis_password": None},
        {"database_url": "postgresql+psycopg://u:private@127.0.0.1:55432/llm_eval_dev"},
        {
            "database_url": "postgresql+psycopg://u:private@localhost:55432/llm_eval_test"
        },
        {"database_url": "postgresql+psycopg://u:private@127.0.0.1:5432/llm_eval_test"},
        {
            "database_url": "postgresql+psycopg://u:private@127.0.0.1:55432/llm_eval_test?host=remote"
        },
        {"database_url": "private://bad"},
        {"redis_port": 56379},
        {"redis_host": "remote"},
        {"expected_redis_run_id": None},
        {"expected_redis_run_id": "bad"},
        {"stream": "llm-eval:evaluations:v1"},
        {"group": "llm-eval-jaccard-v1"},
        {"expected_revision": "0002_outbox_execution"},
        {"semantic_enabled": True},
        {"wait_seconds": float("nan")},
        {"wait_seconds": 0},
        {"wait_seconds": 31},
    ],
)
def test_unsafe_settings_rejected_before_connections(changes):
    with (
        patch.object(validation, "create_engine") as engine,
        patch.object(validation, "build_redis_client") as redis,
    ):
        with pytest.raises(ValidationError):
            valid(**changes)
        engine.assert_not_called()
        redis.assert_not_called()


def test_development_requires_matching_explicit_authorization():
    development = {
        "environment": "development",
        "redis_port": 56379,
        "database_url": "postgresql+psycopg://user:private@127.0.0.1:55432/llm_eval_dev",
        "stream": "llm-eval:evaluations:v1",
        "group": "llm-eval-jaccard-v1",
    }
    with pytest.raises(ValidationError):
        valid(**development)
    assert (
        valid(
            **development, authorization="development-explicitly-approved"
        ).environment
        == "development"
    )
    with pytest.raises(ValidationError):
        RuntimeSettings(role="worker", authorization="development-explicitly-approved")


@pytest.fixture
def resources(monkeypatch):
    engine, connection, redis = Mock(), Mock(), Mock()
    engine.connect.return_value.__enter__ = Mock(return_value=connection)
    engine.connect.return_value.__exit__ = Mock(return_value=False)
    # Read-only identity query then revision query.
    connection.execute.return_value.one.return_value = ("llm_eval_test", 5432, 170012)
    connection.execute.return_value.scalars.return_value.all.return_value = [
        "0003_outbox_reconciliation"
    ]
    redis.ping.return_value = True
    redis.info.return_value = {"run_id": "a" * 40}
    redis.xinfo_groups.return_value = [
        {"name": "runtime-test-unit", "last-delivered-id": "0-0"}
    ]
    constructor = Mock(return_value=engine)
    monkeypatch.setattr(validation, "create_engine", constructor)
    monkeypatch.setattr(validation, "build_redis_client", Mock(return_value=redis))
    return engine, connection, redis, constructor


def test_read_only_validation_and_cleanup(resources):
    engine, connection, redis, constructor = resources
    validation.validate_resources(valid())
    options = constructor.call_args.kwargs
    assert options["hide_parameters"] and options["pool_size"] == 1
    assert "default_transaction_read_only=on" in options["connect_args"]["options"]
    assert all(
        str(call.args[0]).startswith("SELECT ")
        for call in connection.execute.call_args_list
    )
    assert [call[0] for call in redis.mock_calls] == [
        "ping",
        "info",
        "xinfo_groups",
        "close",
    ]
    engine.dispose.assert_called_once()


@pytest.mark.parametrize(
    "actual",
    [
        ("llm_eval_dev", 5432, 170012),
        ("llm_eval_test", 55432, 170012),
        ("llm_eval_test", 5432, 160000),
    ],
)
def test_actual_database_identity_rejected(resources, actual):
    engine, connection, redis, _ = resources
    connection.execute.return_value.one.return_value = actual
    with pytest.raises(validation.RuntimeValidationError, match="identity mismatch"):
        validation.validate_resources(valid())
    redis.ping.assert_not_called()
    engine.dispose.assert_called_once()


def test_actual_revision_rejected(resources):
    engine, connection, redis, _ = resources
    connection.execute.return_value.scalars.return_value.all.return_value = [
        "0002_outbox_execution"
    ]
    with pytest.raises(validation.RuntimeValidationError, match="revision mismatch"):
        validation.validate_resources(valid())
    redis.ping.assert_not_called()
    engine.dispose.assert_called_once()


@pytest.mark.parametrize("change", ["run_id", "ping", "group", "cursor", "shape"])
def test_actual_redis_identity_and_group_rejected(resources, change):
    engine, _, redis, _ = resources
    if change == "run_id":
        redis.info.return_value = {"run_id": "b" * 40}
    elif change == "ping":
        redis.ping.return_value = False
    elif change == "group":
        redis.xinfo_groups.return_value = []
    elif change == "cursor":
        redis.xinfo_groups.return_value[0]["last-delivered-id"] = "bad"
    else:
        redis.xinfo_groups.return_value = [None]
    with pytest.raises(validation.RuntimeValidationError):
        validation.validate_resources(valid())
    redis.close.assert_called_once()
    engine.dispose.assert_called_once()


@pytest.mark.parametrize("backend", ["database", "redis"])
def test_errors_are_secret_safe_and_resources_closed(resources, backend):
    engine, connection, redis, _ = resources
    if backend == "database":
        connection.execute.side_effect = OperationalError(
            "private-password private-url", {}, Exception()
        )
    else:
        redis.info.side_effect = RedisConnectionError("private-redis")
    with pytest.raises(validation.RuntimeValidationError) as caught:
        validation.validate_resources(valid())
    assert str(caught.value) == "Runtime resource validation failed."
    assert caught.value.__suppress_context__
    engine.dispose.assert_called_once()


def test_disabled_validation_opens_nothing(resources):
    _, _, redis, constructor = resources
    with pytest.raises(ValueError, match="disabled"):
        validation.validate_resources(RuntimeSettings(role="worker"))
    constructor.assert_not_called()
    redis.ping.assert_not_called()


@pytest.mark.parametrize("role", list(RuntimeRole))
def test_cli_help_is_connection_free(role, resources, capsys):
    with pytest.raises(SystemExit) as caught:
        cli.role_main(role, ["--help"])
    assert caught.value.code == 0
    assert "--validate-only" in capsys.readouterr().out
    resources[3].assert_not_called()


def test_console_entry_points_are_declared():
    metadata = tomllib.loads(Path("pyproject.toml").read_text())
    for role in RuntimeRole:
        assert (
            metadata["project"]["scripts"][f"llm-eval-{role}"]
            == f"llm_eval.runtime.cli:{role}_main"
        )


def test_signal_handlers_request_stop_and_restore():
    token = StopToken()
    old = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    with stop_signals(token):
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
        assert token.requested and token.wait(30)
    assert all(signal.getsignal(sig) == handler for sig, handler in old.items())


def test_stop_signal_restoration_on_error():
    old = signal.getsignal(signal.SIGINT)
    with pytest.raises(RuntimeError), stop_signals(StopToken()):
        raise RuntimeError("test")
    assert signal.getsignal(signal.SIGINT) == old


def test_signal_handlers_reject_background_thread():
    def install():
        with stop_signals(StopToken()):
            pass

    with ThreadPoolExecutor(max_workers=1) as pool:
        with pytest.raises(ValueError, match="main thread"):
            pool.submit(install).result(timeout=2)


@pytest.mark.parametrize("duration", [-1, 31, float("nan"), float("inf"), True])
def test_invalid_waits(duration):
    with pytest.raises(ValueError):
        StopToken().wait(duration)


def test_wait_and_identity_uniqueness():
    token = StopToken()
    assert not token.wait(0)
    token.request()
    assert token.wait(30)
    identities = {process_identity(role) for role in RuntimeRole for _ in range(20)}
    assert len(identities) == 60 and all(len(value) <= 128 for value in identities)


def test_imports_and_module_help_outside_repository(tmp_path):
    script = """
from unittest.mock import patch
from importlib import import_module
with (
 patch('sqlalchemy.create_engine', side_effect=AssertionError('engine')),
 patch('socket.socket.connect', side_effect=AssertionError('network')),
):
 for name in (
  'llm_eval.runtime.config','llm_eval.runtime.control',
  'llm_eval.runtime.validation','llm_eval.runtime.cli',
 ):
  import_module(name)
"""
    subprocess.run(
        [sys.executable, "-c", script], cwd=tmp_path, check=True, capture_output=True
    )
    result = subprocess.run(
        [sys.executable, "-m", "llm_eval.runtime.cli", "worker", "--help"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0 and "--validate-only" in result.stdout


def test_cli_missing_config_is_safe(resources, capsys):
    assert cli.role_main(RuntimeRole.WORKER, ["--validate-only"]) == 2
    assert "private" not in capsys.readouterr().err
    resources[3].assert_not_called()


def test_configuration_env_behavior(monkeypatch, resources):
    settings = valid()
    for key, value in settings.model_dump().items():
        if key in {"role", "database_url", "redis_password"}:
            continue
        if value is not None:
            monkeypatch.setenv("LLM_EVAL_RUNTIME_" + key.upper(), str(value))
    monkeypatch.setenv(
        "LLM_EVAL_RUNTIME_DATABASE_URL", settings.database_url.get_secret_value()
    )
    monkeypatch.setenv(
        "LLM_EVAL_RUNTIME_REDIS_PASSWORD", settings.redis_password.get_secret_value()
    )
    assert cli.role_main(RuntimeRole.WORKER, ["--check-config"]) == 0
    resources[3].assert_not_called()
    assert cli.role_main(RuntimeRole.WORKER, ["--validate-only"]) == 0


@pytest.mark.parametrize("role", list(RuntimeRole))
def test_console_wrapper_help_is_safe(monkeypatch, role, resources):
    monkeypatch.setattr(sys, "argv", [f"llm-eval-{role}", "--help"])
    with pytest.raises(SystemExit) as caught:
        getattr(cli, f"{role}_main")()
    assert caught.value.code == 0
    resources[3].assert_not_called()


def test_cli_validation_error_never_exposes_input(monkeypatch, capsys, resources):
    monkeypatch.setenv("LLM_EVAL_RUNTIME_ENABLED", "true")
    monkeypatch.setenv("LLM_EVAL_RUNTIME_ENVIRONMENT", "isolated_test")
    monkeypatch.setenv("LLM_EVAL_RUNTIME_AUTHORIZATION", "isolated-test-only")
    monkeypatch.setenv("LLM_EVAL_RUNTIME_DATABASE_URL", "private://password-leak")
    monkeypatch.setenv("LLM_EVAL_RUNTIME_REDIS_PASSWORD", "secret-redis-value")
    assert cli.role_main(RuntimeRole.WORKER, ["--check-config"]) == 2
    output = capsys.readouterr()
    assert output.out == "" and output.err.startswith("Runtime validation failed;")
    assert "private" not in output.err and "secret" not in output.err
    resources[3].assert_not_called()


def test_settings_repr_hides_credentials():
    settings = valid()
    assert "private-password" not in repr(settings)
    assert "private-redis" not in repr(settings)
    assert "postgresql" not in repr(settings)


def test_wait_delegates_bounded_timeout():
    token = StopToken()
    with patch.object(token._event, "wait", return_value=False) as wait:
        assert token.wait(30) is False
        wait.assert_called_once_with(30)


def test_redis_cleanup_failure_still_disposes_engine(resources):
    engine, _, redis, _ = resources
    redis.close.side_effect = RedisConnectionError("private-password")
    with pytest.raises(
        validation.RuntimeValidationError, match="cleanup failed"
    ) as caught:
        validation.validate_resources(valid())
    assert "private" not in str(caught.value)
    engine.dispose.assert_called_once()


def test_engine_creation_failure_is_sanitized(resources):
    _, _, redis, constructor = resources
    constructor.side_effect = OperationalError("private-url", {}, Exception())
    with pytest.raises(validation.RuntimeValidationError, match="validation failed"):
        validation.validate_resources(valid())
    redis.ping.assert_not_called()


def test_explicit_docker_host_transport_preserves_isolated_target_checks():
    settings = valid(
        network_context="docker_host",
        redis_host="host.docker.internal",
        database_url="postgresql+psycopg://u:private@host.docker.internal:55432/llm_eval_test",
    )
    settings.require_authorization()
    assert settings.environment == "isolated_test"


@pytest.mark.parametrize(
    "changes",
    [
        {"network_context": "docker_host"},
        {"redis_host": "host.docker.internal"},
        {
            "network_context": "docker_host",
            "redis_host": "host.docker.internal",
            "database_url": "postgresql+psycopg://u:private@host.docker.internal:55432/llm_eval_dev",
        },
    ],
)
def test_docker_transport_does_not_relax_identity_or_authorization(changes):
    with pytest.raises(ValidationError):
        valid(**changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"network_context": "docker_host"},
        {"redis_host": "host.docker.internal"},
        {
            "network_context": "docker_host",
            "redis_host": "host.docker.internal",
            "database_url": "postgresql+psycopg://u:p@host.docker.internal:55432/llm_eval_dev",
        },
    ],
)
def test_docker_transport_cannot_bypass_target_or_environment_authorization(changes):
    with pytest.raises(ValidationError):
        valid(**changes)

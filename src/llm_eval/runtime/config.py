"""Explicit environment authorization, separate from ordinary API settings."""

import re
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url

from llm_eval.config import DatabaseSettings

REVISION = "0003_outbox_reconciliation"


class RuntimeRole(StrEnum):
    DISPATCHER = "dispatcher"
    WORKER = "worker"
    MAINTENANCE = "maintenance"


class RuntimeSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="LLM_EVAL_RUNTIME_",
        env_file=None,
        extra="forbid",
        frozen=True,
        hide_input_in_errors=True,
    )
    role: RuntimeRole
    enabled: bool = False
    environment: Literal["isolated_test", "development"] | None = None
    authorization: Literal[
        "none", "isolated-test-only", "development-explicitly-approved"
    ] = "none"
    database_url: SecretStr | None = Field(default=None, repr=False)
    expected_revision: Literal["0003_outbox_reconciliation"] = REVISION
    network_context: Literal["host", "docker_host"] = "host"
    redis_host: Literal["127.0.0.1", "host.docker.internal"] = "127.0.0.1"
    redis_port: Annotated[int, Field(ge=1, le=65535)] | None = None
    redis_password: SecretStr | None = Field(default=None, repr=False, min_length=1)
    expected_redis_run_id: str | None = None
    stream: str | None = None
    group: str | None = None
    semantic_enabled: bool = False
    wait_seconds: Annotated[float, Field(ge=0.05, le=30, allow_inf_nan=False)] = 0.5

    dispatcher_batch_size: Annotated[int, Field(strict=True, ge=1, le=100)] = 10
    recovery_batch_size: Annotated[int, Field(strict=True, ge=1, le=100)] = 20
    reconciliation_batch_size: Annotated[int, Field(strict=True, ge=1, le=100)] = 10
    dispatcher_active_wait_seconds: Annotated[
        float, Field(ge=0.05, le=30, allow_inf_nan=False)
    ] = 0.05
    recovery_interval_seconds: Annotated[
        float, Field(ge=0.05, le=30, allow_inf_nan=False)
    ] = 5
    reconciliation_interval_seconds: Annotated[
        float, Field(ge=0.05, le=30, allow_inf_nan=False)
    ] = 15
    outage_backoff_base_seconds: Annotated[
        float, Field(ge=0.05, le=30, allow_inf_nan=False)
    ] = 1
    outage_backoff_cap_seconds: Annotated[
        float, Field(ge=0.05, le=30, allow_inf_nan=False)
    ] = 30

    worker_lease_seconds: Annotated[
        float, Field(ge=5, le=3600, allow_inf_nan=False)
    ] = 60
    worker_execution_seconds: Annotated[
        float, Field(ge=5, le=3600, allow_inf_nan=False)
    ] = 120
    worker_heartbeat_seconds: Annotated[
        float, Field(ge=1, le=300, allow_inf_nan=False)
    ] = 10
    worker_poll_seconds: Annotated[
        float, Field(ge=0.01, le=0.25, allow_inf_nan=False)
    ] = 0.1
    worker_drain_seconds: Annotated[float, Field(ge=0, le=30, allow_inf_nan=False)] = 20
    worker_termination_seconds: Annotated[
        float, Field(ge=0.05, le=5, allow_inf_nan=False)
    ] = 2

    @model_validator(mode="after")
    def heartbeat_cadence(self) -> Self:
        if self.worker_heartbeat_seconds >= min(
            self.worker_lease_seconds, self.worker_execution_seconds
        ):
            raise ValueError(
                "heartbeat interval must be shorter than lease and execution budget"
            )
        return self

    @model_validator(mode="after")
    def ordered_backoff(self) -> Self:
        if self.outage_backoff_base_seconds > self.outage_backoff_cap_seconds:
            raise ValueError("outage backoff base must not exceed cap")
        return self

    @field_validator(
        "dispatcher_batch_size",
        "recovery_batch_size",
        "reconciliation_batch_size",
        mode="before",
    )
    @classmethod
    def environment_batch_size(cls, value: object) -> object:
        # Environment variables are strings; retain strict integer/bool checks
        # after accepting only a canonical positive decimal spelling.
        if isinstance(value, str):
            if not re.fullmatch(r"[1-9][0-9]{0,2}", value):
                raise ValueError("batch size must be a positive integer")
            return int(value)
        return value

    @field_validator("semantic_enabled")
    @classmethod
    def no_semantic(cls, value: bool) -> bool:
        if value:
            raise ValueError("semantic runtime execution is disabled")
        return value

    @model_validator(mode="after")
    def targets(self) -> Self:
        if not self.enabled:
            if self.authorization != "none":
                raise ValueError("authorization requires explicit runtime enablement")
            return self
        isolated = self.environment == "isolated_test"
        required_auth = (
            "isolated-test-only" if isolated else "development-explicitly-approved"
        )
        if self.environment is None or self.authorization != required_auth:
            raise ValueError(
                "runtime environment and explicit authorization must match"
            )
        if self.database_url is None or self.redis_password is None:
            raise ValueError("private database and Redis credentials are required")
        try:
            DatabaseSettings(database_url=self.database_url)
            url = make_url(self.database_url.get_secret_value())
            expected_host = (
                "host.docker.internal"
                if self.network_context == "docker_host"
                else "127.0.0.1"
            )
            valid = (
                url.host == expected_host
                and url.port == 55432
                and not url.query
                and url.database == ("llm_eval_test" if isolated else "llm_eval_dev")
            )
        except Exception:
            raise ValueError("invalid runtime database configuration") from None
        if not valid:
            raise ValueError("runtime database target does not match the environment")
        if self.redis_host != expected_host or self.redis_port != (
            56380 if isolated else 56379
        ):
            raise ValueError("runtime Redis target does not match the environment")
        if not self.expected_redis_run_id or not re.fullmatch(
            r"[a-f0-9]{40}", self.expected_redis_run_id
        ):
            raise ValueError("explicit Redis instance identity is required")
        if isolated:
            if not self.stream or not re.fullmatch(
                r"llm-eval:test:runtime:[a-zA-Z0-9_-]{1,100}", self.stream
            ):
                raise ValueError("isolated runtime stream namespace is required")
            if not self.group or not re.fullmatch(
                r"runtime-test-[a-zA-Z0-9_-]{1,100}", self.group
            ):
                raise ValueError("isolated runtime group namespace is required")
        elif (self.stream, self.group) != (
            "llm-eval:evaluations:v1",
            "llm-eval-jaccard-v1",
        ):
            raise ValueError(
                "development stream and group must match worker configuration"
            )
        return self

    def require_authorization(self) -> None:
        if not self.enabled:
            raise ValueError("runtime is disabled")

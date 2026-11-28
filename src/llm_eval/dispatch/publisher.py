"""Bounded synchronous Redis Streams publisher with no implicit retry loop."""

import re
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, SecretStr, StringConstraints
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

from llm_eval.dispatch.contracts import EventEnvelope, normalize_message_id


class RedisSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)
    host: Annotated[str, StringConstraints(min_length=1)] = "127.0.0.1"
    port: Annotated[int, Field(strict=True, ge=1, le=65535)] = 56379
    password: SecretStr = Field(repr=False, min_length=1)
    connect_timeout: Annotated[float, Field(gt=0, le=30, allow_inf_nan=False)] = 2.0
    socket_timeout: Annotated[float, Field(gt=0, le=30, allow_inf_nan=False)] = 3.0


class PublicationError(RuntimeError):
    """Acceptance failed or was uncertain; raw Redis errors stay private."""


def build_redis_client(settings: RedisSettings) -> Redis:
    """Explicit lazy client shared by publisher/consumer construction patterns."""
    return Redis(
        host=settings.host,
        port=settings.port,
        password=settings.password.get_secret_value(),
        db=0,
        socket_connect_timeout=settings.connect_timeout,
        socket_timeout=settings.socket_timeout,
        max_connections=1,
        decode_responses=True,
        retry=Retry(NoBackoff(), 0),
    )


class RedisStreamPublisher:
    def __init__(
        self, settings: RedisSettings, stream: str = "llm-eval:evaluations:v1"
    ):
        if (
            not stream
            or len(stream) > 200
            or not re.fullmatch(r"[a-zA-Z0-9:_-]+", stream)
        ):
            raise ValueError("invalid stream name")
        self.stream = stream
        self.client = build_redis_client(settings)

    def publish(self, envelope: EventEnvelope) -> str:
        try:
            message_id = self.client.xadd(self.stream, envelope.stream_fields())
            return normalize_message_id(message_id)
        except (RedisError, ValueError):
            raise PublicationError("Redis acceptance was not confirmed.") from None

    def close(self) -> None:
        self.client.close()

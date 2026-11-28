"""Redis consumer-group transport, with no job inputs in messages."""

import re
from dataclasses import dataclass
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from redis import Redis
from redis.exceptions import RedisError, ResponseError

from llm_eval.dispatch.contracts import EventEnvelope


class WorkerSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    worker_id: Annotated[
        str, StringConstraints(min_length=1, max_length=128, pattern=r"\S")
    ]
    stream: Annotated[str, StringConstraints(min_length=1, max_length=200)] = (
        "llm-eval:evaluations:v1"
    )
    group: Annotated[str, StringConstraints(min_length=1, max_length=128)] = (
        "llm-eval-jaccard-v1"
    )
    block_ms: Annotated[int, Field(strict=True, ge=1, le=1000)] = 500
    lease_seconds: Annotated[float, Field(ge=5, le=3600, allow_inf_nan=False)] = 60.0


@dataclass(frozen=True)
class StreamMessage:
    message_id: str
    fields: dict[str, str]

    def envelope(self) -> EventEnvelope:
        if not isinstance(self.message_id, str) or not re.fullmatch(
            r"\d{1,20}-\d{1,20}", self.message_id
        ):
            raise ValueError("invalid stream entry identifier")
        if not isinstance(self.fields, dict):
            raise ValueError("invalid event mapping")
        if set(self.fields) != {
            "event_id",
            "job_id",
            "delivery_generation",
            "schema_version",
        }:
            raise ValueError("invalid event fields")
        if not all(
            isinstance(value, str) and len(value) <= 64
            for value in self.fields.values()
        ):
            raise ValueError("invalid event values")
        generation = self.fields["delivery_generation"]
        if (
            not generation.isascii()
            or not generation.isdecimal()
            or not 1 <= int(generation) <= 2**31 - 1
        ):
            raise ValueError("invalid delivery generation")
        if self.fields["schema_version"] != "1":
            raise ValueError("unsupported schema version")
        return EventEnvelope(
            event_id=self.fields["event_id"],
            job_id=self.fields["job_id"],
            delivery_generation=int(generation),
            schema_version=1,
        )


class ConsumerError(RuntimeError):
    """Safe transport error, with parent-only diagnostics for retry classification."""

    def __init__(self, message: str, *, source: RedisError | None = None):
        super().__init__(message)
        self.source = source


@dataclass(frozen=True)
class PendingEntry:
    message_id: str
    idle_ms: int


class RedisStreamConsumer:
    """Caller owns the explicitly supplied, bounded Redis client and its cleanup."""

    def __init__(self, client: Redis, settings: WorkerSettings):
        self.client = client
        self.settings = settings

    def ensure_group(self) -> None:
        try:
            self.client.xgroup_create(
                self.settings.stream, self.settings.group, id="0", mkstream=True
            )
        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP "):
                raise ConsumerError("Consumer group initialization failed.") from None
        except RedisError as error:
            raise ConsumerError(
                "Consumer group initialization failed.", source=error
            ) from None

    def read_one(self) -> StreamMessage | None:
        try:
            rows = self.client.xreadgroup(
                groupname=self.settings.group,
                consumername=self.settings.worker_id,
                streams={self.settings.stream: ">"},
                count=1,
                block=self.settings.block_ms,
            )
        except RedisError as error:
            raise ConsumerError("Redis consumption failed.", source=error) from None
        if not rows:
            return None
        if len(rows) != 1 or rows[0][0] != self.settings.stream or len(rows[0][1]) != 1:
            raise ConsumerError("Unexpected Redis delivery shape.")
        message_id, fields = rows[0][1][0]
        return StreamMessage(message_id, fields)

    def acknowledge(self, message: StreamMessage) -> bool:
        try:
            return (
                self.client.xack(
                    self.settings.stream, self.settings.group, message.message_id
                )
                == 1
            )
        except RedisError as error:
            raise ConsumerError("Redis acknowledgement failed.", source=error) from None

    def pending_entries(self, start: str, count: int) -> list[PendingEntry]:
        try:
            # No IDLE filter: inspect at most count PEL entries, even if all recent.
            rows = self.client.xpending_range(
                self.settings.stream, self.settings.group, start, "+", count
            )
        except RedisError as error:
            raise ConsumerError(
                "Redis pending inspection failed.", source=error
            ) from None
        if not isinstance(rows, list) or len(rows) > count:
            raise ConsumerError("Unexpected Redis pending shape.")
        result = []
        for row in rows:
            if not isinstance(row, dict):
                raise ConsumerError("Unexpected Redis pending shape.")
            message_id = row.get("message_id")
            idle = row.get("time_since_delivered")
            if (
                not isinstance(message_id, str)
                or not re.fullmatch(r"\d{1,20}-\d{1,20}", message_id)
                or type(idle) is not int
                or idle < 0
            ):
                raise ConsumerError("Unexpected Redis pending shape.")
            result.append(PendingEntry(message_id, idle))
        return result

    def pending_message(self, message_id: str) -> StreamMessage | None:
        try:
            rows = self.client.xrange(
                self.settings.stream, min=message_id, max=message_id, count=1
            )
        except RedisError as error:
            raise ConsumerError("Redis pending read failed.", source=error) from None
        return self._single_pending(rows, message_id)

    def reclaim(self, message_id: str, min_idle_ms: int) -> StreamMessage | None:
        try:
            rows = self.client.xclaim(
                self.settings.stream,
                self.settings.group,
                self.settings.worker_id,
                min_idle_ms,
                [message_id],
            )
        except RedisError as error:
            raise ConsumerError("Redis pending reclaim failed.", source=error) from None
        return self._single_pending(rows, message_id)

    @staticmethod
    def _single_pending(rows, message_id: str) -> StreamMessage | None:
        if rows == []:
            return None
        if (
            not isinstance(rows, (list, tuple))
            or len(rows) != 1
            or not isinstance(rows[0], (list, tuple))
            or len(rows[0]) != 2
            or rows[0][0] != message_id
        ):
            raise ConsumerError("Unexpected Redis pending message shape.")
        return StreamMessage(*rows[0])

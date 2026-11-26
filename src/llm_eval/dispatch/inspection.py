"""Read-only targeted stream observations; PostgreSQL remains authoritative."""

import re
from enum import StrEnum

from redis import Redis
from redis.exceptions import RedisError, ResponseError

from llm_eval.persistence.reconciliation import ReconciliationReservation
from llm_eval.worker.consumer import StreamMessage, WorkerSettings


class Observation(StrEnum):
    PENDING = "pending"
    UNDELIVERED = "undelivered"
    ACKNOWLEDGED = "acknowledged_or_no_longer_pending"
    MISSING = "missing"
    UNKNOWN_ID = "unknown_id"
    MISSING_GROUP = "missing_group"
    UNAVAILABLE = "unavailable"
    UNCERTAIN = "uncertain"


def stream_id(value: object) -> tuple[int, int]:
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{1,20}-[0-9]{1,20}", value
    ):
        raise ValueError("invalid stream identifier")
    parts = tuple(map(int, value.split("-")))
    if any(part > 2**64 - 1 for part in parts):
        raise ValueError("invalid stream identifier")
    return parts


class RedisStreamInspector:
    """Caller supplies an explicit timeout-bounded, decode_responses=True client.

    XINFO GROUPS reads group metadata, never stream contents. Deployment must bound
    the number of consumer groups; responses above 100 groups are rejected.
    No messages are published, acknowledged, reclaimed, or removed here.
    """

    def __init__(self, client: Redis, settings: WorkerSettings):
        self.client = client
        self.settings = settings

    def inspect(self, reservation: ReconciliationReservation) -> Observation:
        try:
            return self._inspect(reservation)
        except ResponseError as exc:
            # Redis uses these specific errors for a nonexistent stream/group.
            message = str(exc)
            if message.startswith("NOGROUP ") or message == "no such key":
                return Observation.MISSING_GROUP
            return Observation.UNCERTAIN
        except RedisError:
            return Observation.UNAVAILABLE
        except (ValueError, TypeError, KeyError, IndexError):
            return Observation.UNCERTAIN

    def _inspect(self, reservation: ReconciliationReservation) -> Observation:
        groups = self.client.xinfo_groups(self.settings.stream)
        if not isinstance(groups, list) or len(groups) > 100:
            return Observation.UNCERTAIN
        if any(
            not isinstance(row, dict) or not isinstance(row.get("name"), str)
            for row in groups
        ):
            return Observation.UNCERTAIN
        matches = [row for row in groups if row["name"] == self.settings.group]
        if not matches:
            return Observation.MISSING_GROUP
        if len(matches) != 1:
            return Observation.UNCERTAIN
        cursor = stream_id(matches[0].get("last-delivered-id"))
        message_id = reservation.redis_message_id
        if message_id is None:
            # Presence cannot be proven without a scan. Permit duplicate-safe
            # notification redelivery, never a new execution attempt/generation.
            return Observation.UNKNOWN_ID
        identifier = stream_id(message_id)
        rows = self.client.xrange(
            self.settings.stream, min=message_id, max=message_id, count=1
        )
        if rows == []:
            return Observation.MISSING
        if (
            not isinstance(rows, list)
            or len(rows) != 1
            or not isinstance(rows[0], (list, tuple))
            or len(rows[0]) != 2
            or rows[0][0] != message_id
        ):
            return Observation.UNCERTAIN
        if StreamMessage(*rows[0]).envelope() != reservation.envelope:
            return Observation.UNCERTAIN
        pending = self.client.xpending_range(
            self.settings.stream, self.settings.group, message_id, message_id, 1
        )
        if not isinstance(pending, list) or len(pending) > 1:
            return Observation.UNCERTAIN
        if pending:
            row = pending[0]
            if (
                not isinstance(row, dict)
                or row.get("message_id") != message_id
                or type(row.get("time_since_delivered")) is not int
                or row["time_since_delivered"] < 0
                or not isinstance(row.get("consumer"), str)
                or type(row.get("times_delivered")) is not int
                or row["times_delivered"] < 1
            ):
                return Observation.UNCERTAIN
            return Observation.PENDING
        # Empty PEL alone proves nothing: the cursor distinguishes unread entries.
        # Multi-command observations can race; duplicate-safe DB fencing is required.
        return (
            Observation.UNDELIVERED if identifier > cursor else Observation.ACKNOWLEDGED
        )

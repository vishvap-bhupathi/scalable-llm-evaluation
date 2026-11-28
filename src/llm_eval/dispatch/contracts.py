"""Identifier-only transport envelope and detached dispatcher claim."""

import re
from dataclasses import dataclass
from typing import Annotated
from uuid import UUID

from pydantic import ConfigDict, Field

from llm_eval.schemas.evaluation import ContractModel


class EventEnvelope(ContractModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: UUID
    job_id: UUID
    delivery_generation: Annotated[int, Field(strict=True, ge=1)]
    schema_version: Annotated[int, Field(strict=True, ge=1, le=1)] = 1

    def stream_fields(self) -> dict[str, str]:
        return {key: str(value) for key, value in self.model_dump(mode="json").items()}


@dataclass(frozen=True)
class ClaimedEvent:
    envelope: EventEnvelope
    token: UUID
    dispatcher_id: str
    publication_attempt: int


def normalize_message_id(value: object) -> str:
    """Validate Redis's actual response against migration 0003; never invent an ID."""
    if isinstance(value, bytes):
        try:
            value = value.decode("ascii")
        except UnicodeDecodeError:
            raise ValueError("Invalid Redis message ID.") from None
    if (
        not isinstance(value, str)
        or not re.fullmatch(r"(0|[1-9][0-9]{0,19})-(0|[1-9][0-9]{0,19})", value)
        or value == "0-0"
        or any(int(part) > 2**64 - 1 for part in value.split("-"))
    ):
        raise ValueError("Invalid Redis message ID.")
    return value

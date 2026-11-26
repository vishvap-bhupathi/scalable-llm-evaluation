"""One bounded dispatch cycle, independent of HTTP and worker execution."""

import random
from dataclasses import dataclass
from typing import Annotated, Protocol

from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from sqlalchemy.orm import Session, sessionmaker

from llm_eval.dispatch.contracts import EventEnvelope, normalize_message_id
from llm_eval.dispatch.publisher import PublicationError
from llm_eval.persistence import outbox


class DispatcherSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    dispatcher_id: Annotated[
        str, StringConstraints(min_length=1, max_length=128, pattern=r"\S")
    ]
    batch_size: Annotated[int, Field(strict=True, ge=1, le=100)] = 10
    lease_seconds: Annotated[float, Field(ge=5, le=300, allow_inf_nan=False)] = 30.0
    retry_base_seconds: Annotated[float, Field(ge=0.1, le=60, allow_inf_nan=False)] = (
        2.0
    )
    retry_cap_seconds: Annotated[float, Field(ge=60, le=3600, allow_inf_nan=False)] = (
        60.0
    )


class Publisher(Protocol):
    def publish(self, envelope: EventEnvelope) -> str: ...


def retry_delay(attempt: int, base: float, cap: float) -> float:
    """Full jitter; bound exponent before calculation even after many outages."""
    return random.uniform(0.0, min(cap, base * 2 ** min(max(attempt - 1, 0), 31)))


@dataclass(frozen=True)
class DispatchReport:
    claimed: int
    published: int
    deferred: int
    lost_claims: int


class OutboxDispatcher:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        publisher: Publisher,
        settings: DispatcherSettings,
    ):
        self.sessions = sessions
        self.publisher = publisher
        self.settings = settings

    def dispatch_once(self) -> DispatchReport:
        settings = self.settings
        with self.sessions.begin() as session:
            claims = outbox.claim_due(
                session,
                settings.dispatcher_id,
                settings.batch_size,
                settings.lease_seconds,
            )
        published = deferred = lost = 0
        for claim in claims:
            # Later rows in a slow batch may have expired; do not blindly publish them.
            with self.sessions.begin() as session:
                valid = outbox.refresh_lease(session, claim, settings.lease_seconds)
            if not valid:
                lost += 1
                continue
            try:
                message_id = normalize_message_id(
                    self.publisher.publish(claim.envelope)
                )
            except (PublicationError, ValueError):
                delay = retry_delay(
                    claim.publication_attempt,
                    settings.retry_base_seconds,
                    settings.retry_cap_seconds,
                )
                with self.sessions.begin() as session:
                    recorded = outbox.defer_publication(session, claim, delay)
                if recorded:
                    deferred += 1
                else:
                    lost += 1
            else:
                with self.sessions.begin() as session:
                    recorded = outbox.mark_published(session, claim, message_id)
                if recorded:
                    published += 1
                else:
                    lost += 1
        return DispatchReport(len(claims), published, deferred, lost)

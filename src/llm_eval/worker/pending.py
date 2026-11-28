"""Bounded PEL reconciliation; Redis ownership never grants execution rights."""

from dataclasses import dataclass
from threading import Lock
from time import monotonic
from typing import Annotated, Callable, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy.exc import SQLAlchemyError

from llm_eval.runtime.control import StopToken
from llm_eval.services.jobs import LifecycleConflict
from llm_eval.worker.service import JaccardWorker, WorkerDatabaseError


class PendingSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    batch_size: Annotated[int, Field(strict=True, ge=1, le=100)] = 20
    min_idle_ms: Annotated[int, Field(strict=True, ge=1000, le=3600000)] = 60000
    scan_interval_seconds: Annotated[
        float, Field(ge=1, le=3600, allow_inf_nan=False)
    ] = 5


@dataclass(frozen=True)
class PendingOutcome:
    message_id: str
    outcome: str
    acknowledged: bool = False


@dataclass(frozen=True)
class PendingReport:
    outcomes: tuple[PendingOutcome, ...] = ()
    state: Literal["scanned", "cooldown", "busy", "stopped"] = "scanned"


class PendingRecovery:
    def __init__(
        self,
        worker: JaccardWorker,
        settings: PendingSettings | None = None,
        *,
        clock: Callable[[], float] = monotonic,
        stop: StopToken | None = None,
    ) -> None:
        self.stop = stop
        self.worker = worker
        self.settings = settings or PendingSettings()
        self.clock = clock
        self._next_scan = 0.0
        self._cursor = "-"
        self._lock = Lock()

    def recover_once(self) -> PendingReport:
        if self.stop is not None and self.stop.requested:
            return PendingReport(state="stopped")
        if not self._lock.acquire(blocking=False):
            return PendingReport(state="busy")
        scanned = False
        try:
            if self.clock() < self._next_scan:
                return PendingReport(state="cooldown")
            self._next_scan = self.clock() + self.settings.scan_interval_seconds
            scanned = True
            consumer = self.worker.consumer
            entries = consumer.pending_entries(self._cursor, self.settings.batch_size)
            self._cursor = "(" + entries[-1].message_id if entries else "-"
            outcomes = []
            for entry in entries:
                if self.stop is not None and self.stop.requested:
                    break
                if entry.idle_ms < self.settings.min_idle_ms:
                    outcomes.append(PendingOutcome(entry.message_id, "recent"))
                    continue
                message = consumer.pending_message(entry.message_id)
                if message is None:
                    outcomes.append(PendingOutcome(entry.message_id, "missing_entry"))
                    continue
                try:
                    envelope = message.envelope()
                except (ValueError, ValidationError, TypeError):
                    outcomes.append(PendingOutcome(entry.message_id, "invalid_message"))
                    continue
                try:
                    # This transaction ends BEFORE any reclaim or acknowledgement.
                    decision = self.worker.jobs.pending_disposition(envelope)
                except LifecycleConflict:
                    outcomes.append(PendingOutcome(entry.message_id, "state_conflict"))
                    continue
                except SQLAlchemyError as error:
                    raise WorkerDatabaseError(
                        "Pending database inspection failed.", source=error
                    ) from None
                if decision not in {"ready", "terminal", "obsolete"}:
                    outcomes.append(PendingOutcome(entry.message_id, decision))
                    continue
                reclaimed = consumer.reclaim(
                    entry.message_id, self.settings.min_idle_ms
                )
                if reclaimed is None:
                    outcomes.append(PendingOutcome(entry.message_id, "claim_raced"))
                    continue
                # Recheck PostgreSQL: precheck and Redis cannot be atomic.
                report = self.worker.process_message(reclaimed)
                outcomes.append(
                    PendingOutcome(
                        entry.message_id, report.outcome, report.acknowledged
                    )
                )
            return PendingReport(tuple(outcomes))
        finally:
            # Even a slow/failed scan is followed by a cooldown; no internal loop.
            if scanned:
                self._next_scan = self.clock() + self.settings.scan_interval_seconds
            self._lock.release()

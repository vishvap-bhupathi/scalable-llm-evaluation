"""Explicit bounded reconciliation cycle; no publishing or evaluation execution."""

from dataclasses import dataclass
from typing import Protocol

from llm_eval.dispatch.inspection import Observation
from llm_eval.persistence.reconciliation import ReconciliationReservation
from llm_eval.services.reconciliation import ReconciliationService


class Inspector(Protocol):
    def inspect(self, reservation: ReconciliationReservation) -> Observation: ...


@dataclass(frozen=True)
class ReconciliationReport:
    reserved: int
    rearmed: int
    cooled_down: int
    deferred: int
    lost_reservations: int


class OutboxReconciler:
    def __init__(self, service: ReconciliationService, inspector: Inspector):
        self.service = service
        self.inspector = inspector

    def reconcile_once(self) -> ReconciliationReport:
        # Every service operation commits/closes its own transaction. Exceptions
        # from PostgreSQL propagate: stop this cycle, leaving leases to expire.
        reservations = self.service.reserve_batch()
        rearmed = cooled = deferred = lost = 0
        for reservation in reservations:
            if not self.service.revalidate(reservation):
                lost += 1
                continue
            observation = self.inspector.inspect(reservation)
            # Redis is contacted only between completed service operations. Each
            # final operation rechecks job/version/generation/token/lease in PG.
            if observation in {
                Observation.MISSING,
                Observation.UNKNOWN_ID,
                Observation.ACKNOWLEDGED,
            }:
                recorded = self.service.rearm(reservation)
                rearmed += int(recorded)
            elif observation in {Observation.PENDING, Observation.UNDELIVERED}:
                recorded = self.service.release(reservation)
                cooled += int(recorded)
            else:
                recorded = self.service.defer(reservation)
                deferred += int(recorded)
            lost += int(not recorded)
        return ReconciliationReport(len(reservations), rearmed, cooled, deferred, lost)

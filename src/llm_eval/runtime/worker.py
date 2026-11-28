"""One-at-a-time worker cycle with fair new/PEL turns and safe outage retry."""

from random import uniform
from typing import Callable

from llm_eval.runtime.config import RuntimeRole, RuntimeSettings
from llm_eval.runtime.control import StopToken
from llm_eval.runtime.loops import (
    RuntimeLoopError,
    RuntimeOutage,
    _repeat,
    authorize,
    transient,
)
from llm_eval.worker.consumer import ConsumerError
from llm_eval.worker.errors import WorkerDatabaseError
from llm_eval.worker.pending import PendingRecovery
from llm_eval.worker.service import JaccardWorker


def run_worker(
    settings: RuntimeSettings,
    worker: JaccardWorker,
    pending: PendingRecovery,
    stop: StopToken,
    check_redis: Callable[[], None],
    *,
    jitter: Callable[[float, float], float] = uniform,
) -> None:
    settings = authorize(settings, RuntimeRole.WORKER)

    def cycle():
        try:
            check_redis()
            if stop.requested:
                return None
            report = worker.run_once()
            if report.outcome == "acknowledgement_failed":
                raise RuntimeOutage("Worker acknowledgement unavailable.")
            if not stop.requested:
                recovered = pending.recover_once()
                if any(
                    item.outcome == "acknowledgement_failed"
                    for item in recovered.outcomes
                ):
                    raise RuntimeOutage("Worker acknowledgement unavailable.")
        except (ConsumerError, WorkerDatabaseError) as error:
            if error.source is not None and transient(error.source):
                raise RuntimeOutage("Worker infrastructure unavailable.") from None
            raise RuntimeLoopError("Worker infrastructure failed.") from None
        return None

    _repeat(cycle, stop, settings, lambda result: settings.wait_seconds, jitter)

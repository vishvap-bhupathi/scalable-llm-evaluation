"""One scoring child, bounded private-file IPC, and heartbeat polling in parent."""

import multiprocessing
import os
from multiprocessing.connection import wait
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from time import monotonic
from typing import Callable

from sqlalchemy.exc import SQLAlchemyError

from llm_eval.evaluation.engine import EvaluationOutcome
from llm_eval.evaluation.relevance import TokenOverlapEvaluator
from llm_eval.runtime.control import StopToken
from llm_eval.services.jobs import LifecycleConflict
from llm_eval.services.worker_jobs import WorkerClaim, WorkerJobService
from llm_eval.worker.errors import (
    ScoringCancelled,
    ScoringChildError,
    ScoringSupervisorError,
    WorkerDatabaseError,
)
from llm_eval.worker.heartbeat import HeartbeatController
from llm_eval.worker.scoring_child import INPUT_LIMIT, OUTPUT_LIMIT, score_child


class ScoringSupervisor:
    def __init__(
        self,
        jobs: WorkerJobService,
        heartbeats: HeartbeatController,
        stop: StopToken,
        *,
        poll_seconds: float = 0.1,
        drain_seconds: float = 20,
        termination_seconds: float = 2,
        clock: Callable[[], float] = monotonic,
    ):
        if heartbeats.jobs is not jobs:
            raise ValueError("heartbeat service must match scorer service")
        if (
            not 0.01 <= poll_seconds <= 0.25
            or not 0 <= drain_seconds <= 30
            or not 0.05 <= termination_seconds <= 5
        ):
            raise ValueError("invalid scoring supervision limits")
        self.jobs, self.heartbeats, self.stop = jobs, heartbeats, stop
        self.poll_seconds, self.drain_seconds = poll_seconds, drain_seconds
        self.termination_seconds, self.clock = termination_seconds, clock
        self.context = multiprocessing.get_context("spawn")
        self._active = Lock()

    def _budget(self, claim: WorkerClaim) -> tuple[float, float]:
        observed = self.clock()  # Before I/O: never extend budget by round-trip time.
        try:
            deadline, lease = self.jobs.remaining_budget(claim)
        except LifecycleConflict:
            raise ScoringCancelled("Scoring ownership is no longer valid.") from None
        except SQLAlchemyError as error:
            raise WorkerDatabaseError(
                "Scoring database inspection failed.", source=error
            ) from None
        return observed + deadline, observed + lease

    def _check(self, deadline: float, lease: float) -> None:
        now = self.clock()
        if now >= deadline or now >= lease:
            raise ScoringCancelled("Scoring time budget expired.")
        if self.stop.requested:
            requested = self.stop.requested_at
            if requested is None or now >= requested + self.drain_seconds:
                raise ScoringCancelled("Scoring shutdown drain expired.")

    def evaluate(self, claim: WorkerClaim) -> EvaluationOutcome:
        if not self._active.acquire(blocking=False):
            raise ScoringSupervisorError("A scoring child is already active.")
        try:
            return self._evaluate(claim)
        finally:
            self._active.release()

    def _evaluate(self, claim: WorkerClaim) -> EvaluationOutcome:
        deadline, lease = self._budget(claim)
        self._check(deadline, lease)
        if self.stop.requested:
            raise ScoringCancelled("Shutdown requested before scoring started.")
        request = claim.job.request.model_dump_json().encode("utf-8")
        if len(request) > INPUT_LIMIT:
            raise ScoringChildError("Scoring input exceeds its bound.")
        with TemporaryDirectory(prefix="llm-eval-score-") as directory:
            input_path, output_path = (
                Path(directory) / "input.json",
                Path(directory) / "output.json",
            )
            with input_path.open("xb") as source:
                os.chmod(input_path, 0o600)
                source.write(request)
            # Only small path strings enter spawn bootstrap; no large pickled input,
            # infrastructure objects, job identity, or ownership token crosses IPC.
            process = self.context.Process(
                target=score_child,
                args=(str(input_path), str(output_path)),
                daemon=False,
            )
            started = False
            try:
                process.start()
                started = True
                while True:
                    self._check(deadline, lease)
                    heartbeat = self.heartbeats.tick()
                    if heartbeat == "database_error":
                        raise WorkerDatabaseError(
                            "Scoring heartbeat failed.",
                            source=self.heartbeats.last_database_error,
                        )
                    if heartbeat not in {"renewed", "not_due"}:
                        raise ScoringCancelled("Scoring heartbeat ownership lost.")
                    if heartbeat == "renewed":
                        deadline, lease = self._budget(claim)
                    self._check(deadline, lease)
                    if wait([process.sentinel], timeout=self.poll_seconds):
                        process.join(timeout=self.termination_seconds)
                        self._check(deadline, lease)
                        # Fresh DB clock/ownership check before accepting any result.
                        deadline, lease = self._budget(claim)
                        self._check(deadline, lease)
                        if process.exitcode != 0:
                            raise ScoringChildError("Scoring child failed.")
                        try:
                            if output_path.is_symlink() or not output_path.is_file():
                                raise ValueError("missing output")
                            with output_path.open("rb") as result:
                                raw = result.read(OUTPUT_LIMIT + 1)
                            if len(raw) > OUTPUT_LIMIT:
                                raise ValueError("oversized output")
                            outcome = EvaluationOutcome.model_validate_json(raw)
                            if (
                                outcome.metadata.evaluator_name
                                != TokenOverlapEvaluator.name
                                or outcome.metadata.evaluator_version
                                != TokenOverlapEvaluator.version
                                or outcome.metadata.model is not None
                                or outcome.metadata.pricing_version is not None
                            ):
                                raise ValueError("wrong evaluator metadata")
                        except Exception:
                            raise ScoringChildError(
                                "Scoring child output is invalid."
                            ) from None
                        return outcome
            finally:
                try:
                    if started and process.is_alive():
                        process.terminate()
                        process.join(timeout=self.termination_seconds)
                        if process.is_alive():
                            process.kill()
                            process.join(timeout=self.termination_seconds)
                        if process.is_alive():
                            raise ScoringSupervisorError(
                                "Scoring child could not be reaped."
                            )
                    if started:
                        process.join(timeout=self.termination_seconds)
                finally:
                    if not started or not process.is_alive():
                        process.close()

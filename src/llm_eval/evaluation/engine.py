"""Synchronous internal coordination; no job lifecycle or persistence."""

from time import perf_counter
from typing import Protocol

from llm_eval.schemas.evaluation import (
    ContractModel,
    EvaluationMetadata,
    EvaluationMetric,
    EvaluationRequest,
    Measurement,
    Score,
)

from .relevance import TokenOverlapEvaluator


class RelevanceEvaluator(Protocol):
    """Small interface for a single relevance method."""

    @property
    def name(self) -> str: ...

    @property
    def version(self) -> str: ...

    def score(self, prompt: str, response: str) -> float: ...


class EvaluationOutcome(ContractModel):
    """Internal measured result, without fabricated job or provider data."""

    relevance_score: Score
    processing_latency_ms: Measurement
    metadata: EvaluationMetadata


class EvaluationEngine:
    def __init__(self, evaluator: RelevanceEvaluator | None = None) -> None:
        self._evaluator = (
            evaluator if evaluator is not None else TokenOverlapEvaluator()
        )

    def evaluate(self, request: EvaluationRequest) -> EvaluationOutcome:
        """Evaluate supported metrics; reject unsupported requests atomically."""
        if request.metrics != [EvaluationMetric.RELEVANCE]:
            raise ValueError("only relevance evaluation is currently supported")
        started = perf_counter()
        score = self._evaluator.score(request.prompt, request.response)
        elapsed_ms = (perf_counter() - started) * 1000
        return EvaluationOutcome(
            relevance_score=score,
            processing_latency_ms=elapsed_ms,
            metadata=EvaluationMetadata(
                evaluator_name=self._evaluator.name,
                evaluator_version=self._evaluator.version,
                model=getattr(self._evaluator, "model_id", None),
            ),
        )

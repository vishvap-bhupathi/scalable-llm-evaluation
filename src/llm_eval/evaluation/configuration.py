"""Resolve allowlisted selections to immutable snapshots without inference."""

from pydantic import ConfigDict

from llm_eval.evaluation.relevance import TokenOverlapEvaluator
from llm_eval.evaluation.semantic import SentenceEmbeddingEvaluator
from llm_eval.schemas.evaluation import EvaluatorSelection
from llm_eval.services.jobs import EvaluatorSpec


class EvaluatorConfiguration(EvaluatorSpec):
    """Frozen scalar-only snapshot compatible with persistence EvaluatorSpec."""

    model_config = ConfigDict(extra="forbid", frozen=True)


def resolve_evaluator(selection: EvaluatorSelection) -> EvaluatorConfiguration:
    """Resolve identity only; semantic capability remains a separate future gate."""
    selection = EvaluatorSelection(selection)
    if selection == EvaluatorSelection.JACCARD:
        return EvaluatorConfiguration(
            evaluator_name=TokenOverlapEvaluator.name,
            evaluator_version=TokenOverlapEvaluator.version,
        )
    return EvaluatorConfiguration(
        evaluator_name=SentenceEmbeddingEvaluator.name,
        evaluator_version=SentenceEmbeddingEvaluator.version,
        model=SentenceEmbeddingEvaluator.model_id,
    )

"""Baseline formula, normalization, and coordination tests."""

import pytest
from pydantic import ValidationError

from llm_eval.evaluation.engine import EvaluationEngine
from llm_eval.evaluation.relevance import token_overlap_score
from llm_eval.schemas.evaluation import EvaluationRequest


@pytest.mark.parametrize(
    ("prompt", "response", "expected"),
    [
        ("red blue", "red blue", 1.0),
        ("RED Blue", "red BLUE", 1.0),
        ("red,blue!", "red blue", 1.0),
        ("red-blue", "red_blue", 1.0),
        ("red red blue", "blue red", 1.0),
        ("red blue", "blue green", 1 / 3),
        ("red", "green", 0.0),
        ("", "", 0.0),
        ("", "red", 0.0),
        ("red", "", 0.0),
        ("!!!", "???", 0.0),
        ("red", "!!!", 0.0),
        ("   ", "red", 0.0),
        ("42 red", "42", 0.5),
        ("猫", "猫", 0.0),
    ],
)
def test_baseline_formula(prompt: str, response: str, expected: float) -> None:
    score = token_overlap_score(prompt, response)
    assert score == pytest.approx(expected)
    assert 0 <= score <= 1


def test_engine_repeated_scores_and_metadata() -> None:
    request = EvaluationRequest(
        prompt="red blue", response="blue green", metrics=["relevance"]
    )
    outcomes = [EvaluationEngine().evaluate(request) for _ in range(5)]
    assert {outcome.relevance_score for outcome in outcomes} == {1 / 3}
    for outcome in outcomes:
        assert outcome.processing_latency_ms >= 0
        assert outcome.metadata.evaluator_name == "token_overlap_jaccard"
        assert outcome.metadata.evaluator_version == "1.0.0"
        assert outcome.metadata.model is None
        assert outcome.metadata.pricing_version is None
        assert set(outcome.model_dump()) == {
            "relevance_score",
            "processing_latency_ms",
            "metadata",
        }


class RecordingEvaluator:
    name = "test_evaluator"
    version = "test_version"

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    def score(self, prompt: str, response: str) -> float:
        self.calls.append((prompt, response))
        return 0.25


@pytest.mark.parametrize("metrics", [["faithfulness"], ["relevance", "faithfulness"]])
def test_unsupported_metrics_do_not_run_evaluator(metrics: list[str]) -> None:
    evaluator = RecordingEvaluator()
    request = EvaluationRequest(
        prompt="question",
        response="answer",
        reference_context="source",
        metrics=metrics,
    )
    with pytest.raises(ValueError, match="only relevance"):
        EvaluationEngine(evaluator).evaluate(request)
    assert evaluator.calls == []


def test_engine_supports_an_alternative_evaluator() -> None:
    evaluator = RecordingEvaluator()
    request = EvaluationRequest(
        prompt="question", response="answer", metrics=["relevance"]
    )
    outcome = EvaluationEngine(evaluator).evaluate(request)
    assert evaluator.calls == [("question", "answer")]
    assert outcome.relevance_score == 0.25
    assert outcome.metadata.evaluator_name == evaluator.name
    assert outcome.metadata.evaluator_version == evaluator.version


def test_invalid_evaluator_score_is_rejected() -> None:
    class InvalidEvaluator(RecordingEvaluator):
        def score(self, prompt: str, response: str) -> float:
            return 2.0

    request = EvaluationRequest(
        prompt="question", response="answer", metrics=["relevance"]
    )
    with pytest.raises(ValidationError):
        EvaluationEngine(InvalidEvaluator()).evaluate(request)


def test_evaluator_failure_propagates_without_fabricating_result() -> None:
    class FailingEvaluator(RecordingEvaluator):
        def score(self, prompt: str, response: str) -> float:
            raise RuntimeError("evaluation failed")

    request = EvaluationRequest(
        prompt="question", response="answer", metrics=["relevance"]
    )
    with pytest.raises(RuntimeError, match="evaluation failed"):
        EvaluationEngine(FailingEvaluator()).evaluate(request)

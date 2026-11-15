"""Fast injected-vector tests: no model weights or inference dependency needed."""

import json
import runpy
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from llm_eval.evaluation import semantic
from llm_eval.evaluation.engine import EvaluationEngine
from llm_eval.schemas.evaluation import EvaluationRequest


@pytest.mark.parametrize(
    ("a", "b", "cosine", "score"),
    [
        ([1, 0], [1, 0], 1, 1),
        ([1, 0], [0, 1], 0, 0),
        ([1, 0], [-1, 0], -1, 0),
        ([1, 0], [3, 4], 0.6, 0.6),
        ([1e300, 0], [1e-300, 0], 1, 1),
    ],
)
def test_cosine_and_normalization(a, b, cosine, score) -> None:
    raw = semantic.cosine_similarity(a, b)
    assert raw == pytest.approx(cosine)
    assert semantic.normalize_cosine(raw) == pytest.approx(score)


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ([], []),
        ([1], [1, 2]),
        ([0, 0], [1, 0]),
        ([float("nan")], [1]),
        ([float("inf")], [1]),
        ([None], [1]),
        ([[1]], [1]),
    ],
)
def test_invalid_vectors(a, b) -> None:
    with pytest.raises(ValueError):
        semantic.cosine_similarity(a, b)


@pytest.mark.parametrize("value", [-1.01, 1.01, float("nan"), float("inf")])
def test_invalid_cosine(value: float) -> None:
    with pytest.raises(ValueError):
        semantic.normalize_cosine(value)


class FakeEncoder:
    def __init__(self) -> None:
        self.calls = []

    def encode(self, sentences, **kwargs):
        self.calls.append((sentences, kwargs))
        return [[1, 0], [3, 4]]


@pytest.mark.parametrize("prompt,response", [("", "x"), ("x", "  "), (None, "x")])
def test_invalid_text_does_not_load_model(monkeypatch, prompt, response) -> None:
    def unexpected():
        pytest.fail("invalid text must be rejected before model loading")

    monkeypatch.setattr(semantic, "get_model", unexpected)
    with pytest.raises(ValueError):
        semantic.SentenceEmbeddingEvaluator().score(prompt, response)


def test_engine_integration_and_default_baseline() -> None:
    encoder = FakeEncoder()
    evaluator = semantic.SentenceEmbeddingEvaluator(encoder)
    request = EvaluationRequest(prompt="red", response="blue", metrics=["relevance"])
    outcome = EvaluationEngine(evaluator).evaluate(request)
    assert outcome.relevance_score == pytest.approx(0.6)
    assert outcome.metadata.evaluator_name == "sentence_embedding_cosine_clipped"
    assert outcome.metadata.evaluator_version == "1.0.0"
    assert outcome.metadata.model == evaluator.model_id
    assert encoder.calls[0][0] == ["red", "blue"]
    assert EvaluationEngine().evaluate(request).relevance_score == 0
    assert evaluator.score("red", "blue") == pytest.approx(0.6)


def test_lazy_shared_process_cache(monkeypatch) -> None:
    monkeypatch.setattr(semantic, "_models", {})
    pid = [100]
    monkeypatch.setattr(semantic.os, "getpid", lambda: pid[0])
    calls = []

    def load():
        calls.append(1)
        return FakeEncoder()

    monkeypatch.setattr(semantic, "_load_model", load)
    first = semantic.SentenceEmbeddingEvaluator()
    second = semantic.SentenceEmbeddingEvaluator()
    assert not calls
    first.score("a", "b")
    second.score("a", "b")
    assert len(calls) == 1
    pid[0] = 101
    first.score("a", "b")
    assert len(calls) == 2


def test_loader_is_cpu_local_only_and_revision_pinned(monkeypatch) -> None:
    calls = []

    def constructor(*args, **kwargs):
        calls.append((args, kwargs))
        return FakeEncoder()

    monkeypatch.setitem(
        sys.modules,
        "sentence_transformers",
        SimpleNamespace(SentenceTransformer=constructor),
    )
    semantic._load_model()
    assert calls == [
        (
            (semantic.MODEL_NAME,),
            {
                "revision": semantic.MODEL_REVISION,
                "device": "cpu",
                "local_files_only": True,
                "trust_remote_code": False,
            },
        )
    ]


def test_loading_failure_does_not_cache_success(monkeypatch) -> None:
    monkeypatch.setattr(semantic, "_models", {})

    def fail():
        raise OSError("weights unavailable locally")

    monkeypatch.setattr(semantic, "_load_model", fail)
    with pytest.raises(OSError, match="unavailable"):
        semantic.get_model()
    assert semantic._models == {}


def test_malformed_encoder_result() -> None:
    class MalformedEncoder:
        def encode(self, sentences, **kwargs):
            return [[1, 0]]

    with pytest.raises(ValueError, match="exactly two"):
        semantic.SentenceEmbeddingEvaluator(MalformedEncoder()).score("a", "b")


def test_import_does_not_import_inference_library() -> None:
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "import sys; import llm_eval.evaluation.semantic; "
            "assert 'sentence_transformers' not in sys.modules; "
            "assert 'torch' not in sys.modules",
        ],
        check=True,
    )


def test_benchmark_comparison_with_injected_vectors(monkeypatch, capsys) -> None:
    script = Path(__file__).parents[1] / "benchmarks" / "compare_relevance.py"
    namespace = runpy.run_path(str(script))
    main = namespace["main"]
    monkeypatch.setitem(main.__globals__, "version", lambda name: "test-only")
    monkeypatch.setitem(
        main.__globals__,
        "SentenceEmbeddingEvaluator",
        lambda: semantic.SentenceEmbeddingEvaluator(FakeEncoder()),
    )
    main()
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(rows) == 5
    assert len({row["reference_category"] for row in rows}) == 5
    assert all(row["embedding"]["relevance_score"] == 0.6 for row in rows)
    assert all(0 <= row["jaccard"]["relevance_score"] <= 1 for row in rows)

"""Print exploratory comparison rows; model artifacts must already be local."""

import json
import platform
from importlib.metadata import version
from pathlib import Path

from llm_eval.evaluation.engine import EvaluationEngine
from llm_eval.evaluation.semantic import SentenceEmbeddingEvaluator
from llm_eval.schemas.evaluation import EvaluationRequest


def main() -> None:
    cases = json.loads(Path(__file__).with_name("relevance_initial.json").read_text())
    baseline = EvaluationEngine()
    semantic = EvaluationEngine(SentenceEmbeddingEvaluator())
    environment = {
        "python": platform.python_version(),
        "machine": platform.machine(),
        "sentence_transformers": version("sentence-transformers"),
        "torch": version("torch"),
        "device": "cpu",
    }
    for case in cases:
        request = EvaluationRequest(
            prompt=case["prompt"], response=case["response"], metrics=["relevance"]
        )
        print(
            json.dumps(
                {
                    **case,
                    "environment": environment,
                    "jaccard": baseline.evaluate(request).model_dump(mode="json"),
                    "embedding": semantic.evaluate(request).model_dump(mode="json"),
                }
            )
        )


if __name__ == "__main__":
    main()

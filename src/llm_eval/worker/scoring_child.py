"""Spawn target: Jaccard inputs/results only; no infrastructure imports or clients."""

import os
from pathlib import Path

INPUT_LIMIT = 2 * 1024 * 1024
OUTPUT_LIMIT = 4096


def score_child(input_name: str, output_name: str) -> None:
    # Do not make inherited service credentials available to evaluator code.
    for key in tuple(os.environ):
        if key.startswith("LLM_EVAL_") or key in {
            "PGPASSWORD",
            "DATABASE_URL",
            "REDIS_URL",
            "REDISCLI_AUTH",
        }:
            os.environ.pop(key, None)
    from llm_eval.evaluation.engine import EvaluationEngine
    from llm_eval.evaluation.relevance import TokenOverlapEvaluator
    from llm_eval.schemas.evaluation import EvaluationRequest

    try:
        with Path(input_name).open("rb") as source:
            raw = source.read(INPUT_LIMIT + 1)
        if len(raw) > INPUT_LIMIT:
            raise ValueError("oversized input")
        request = EvaluationRequest.model_validate_json(raw)
        outcome = EvaluationEngine(TokenOverlapEvaluator()).evaluate(request)
        result = outcome.model_dump_json().encode("utf-8")
        if len(result) > OUTPUT_LIMIT:
            raise ValueError("oversized output")
    except Exception:
        result = b'{"error":"scoring_failed"}'
    temporary = Path(output_name + ".tmp")
    with temporary.open("xb") as destination:
        os.chmod(temporary, 0o600)
        destination.write(result)
    temporary.replace(output_name)

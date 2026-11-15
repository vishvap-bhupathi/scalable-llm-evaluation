"""Local-only, lazy CPU sentence embeddings; importing never loads a model."""

import math
import os
from collections.abc import Sequence
from threading import Lock
from typing import Protocol

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
MODEL_REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"


class Encoder(Protocol):
    def encode(
        self, sentences: list[str], **kwargs: object
    ) -> Sequence[Sequence[float]]: ...


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    """Cosine for equal-length finite nonzero vectors; reject invalid data."""
    if len(left) == 0 or len(left) != len(right):
        raise ValueError("vectors must be nonempty and have equal dimensions")
    try:
        a = [float(value) for value in left]
        b = [float(value) for value in right]
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("vector components must be finite numbers") from exc
    if not all(math.isfinite(value) for value in a + b):
        raise ValueError("vector components must be finite numbers")
    # Scale first to avoid overflow/underflow in norms and products.
    scales = max(map(abs, a)), max(map(abs, b))
    if 0 in scales:
        raise ValueError("zero vectors have undefined cosine similarity")
    a = [value / scales[0] for value in a]
    b = [value / scales[1] for value in b]
    norm_a = math.hypot(*a)
    norm_b = math.hypot(*b)
    cosine = math.fsum((x / norm_a) * (y / norm_b) for x, y in zip(a, b))
    return min(1.0, max(-1.0, cosine))


def normalize_cosine(value: float) -> float:
    """Clip negative cosine to zero, preserving positive similarity."""
    if not math.isfinite(value) or not -1 <= value <= 1:
        raise ValueError("cosine must be finite and between -1 and 1")
    return max(0.0, value)


_models: dict[tuple[int, str], Encoder] = {}
_model_lock = Lock()


def _load_model() -> Encoder:
    # Import only on first use; weights must already exist in the local cache.
    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as exc:
        raise RuntimeError("install the semantic optional dependencies first") from exc
    return SentenceTransformer(
        MODEL_NAME,
        revision=MODEL_REVISION,
        device="cpu",
        local_files_only=True,
        trust_remote_code=False,
    )


def get_model() -> Encoder:
    """One cached model per process/revision, including across evaluator instances."""
    key = (os.getpid(), MODEL_REVISION)
    with _model_lock:
        if key not in _models:
            _models[key] = _load_model()
        return _models[key]


class SentenceEmbeddingEvaluator:
    name = "sentence_embedding_cosine_clipped"
    version = "1.0.0"
    model_id = f"{MODEL_NAME}@{MODEL_REVISION}"

    def __init__(self, encoder: Encoder | None = None) -> None:
        self._encoder = encoder

    def score(self, prompt: str, response: str) -> float:
        if not isinstance(prompt, str) or not isinstance(response, str):
            raise ValueError("inputs must be strings")
        if not prompt.strip() or not response.strip():
            raise ValueError("inputs must not be blank")
        encoder = self._encoder if self._encoder is not None else get_model()
        vectors = encoder.encode(
            [prompt, response], convert_to_numpy=True, show_progress_bar=False
        )
        if len(vectors) != 2:
            raise ValueError("encoder must return exactly two vectors")
        return normalize_cosine(cosine_similarity(vectors[0], vectors[1]))

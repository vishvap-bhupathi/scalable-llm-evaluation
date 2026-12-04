"""Versioned lexical relevance baseline; not a semantic quality measure."""

import re

TOKEN_PATTERN = re.compile(r"[a-z0-9]+")


def tokenize(text: str) -> set[str]:
    """Canonical case-folded ASCII token sets, shared with explanations."""
    return set(TOKEN_PATTERN.findall(text.casefold()))


def token_overlap_score(prompt: str, response: str) -> float:
    """Return set Jaccard overlap of casefolded ASCII alphanumeric runs.

    Punctuation and non-ASCII characters separate tokens. Repetitions are ignored.
    Either empty token set yields zero, including when both sets are empty.
    """
    prompt_tokens = tokenize(prompt)
    response_tokens = tokenize(response)
    if not prompt_tokens or not response_tokens:
        return 0.0
    return len(prompt_tokens & response_tokens) / len(prompt_tokens | response_tokens)


class TokenOverlapEvaluator:
    """Adapt the pure scoring function to the engine's evaluator interface."""

    name = "token_overlap_jaccard"
    version = "1.0.0"

    def score(self, prompt: str, response: str) -> float:
        return token_overlap_score(prompt, response)

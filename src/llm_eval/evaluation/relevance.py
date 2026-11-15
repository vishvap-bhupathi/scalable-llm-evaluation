"""Versioned lexical relevance baseline; not a semantic quality measure."""

import re


def token_overlap_score(prompt: str, response: str) -> float:
    """Return set Jaccard overlap of casefolded ASCII alphanumeric runs.

    Punctuation and non-ASCII characters separate tokens. Repetitions are ignored.
    Either empty token set yields zero, including when both sets are empty.
    """
    prompt_tokens = set(re.findall(r"[a-z0-9]+", prompt.casefold()))
    response_tokens = set(re.findall(r"[a-z0-9]+", response.casefold()))
    if not prompt_tokens or not response_tokens:
        return 0.0
    return len(prompt_tokens & response_tokens) / len(prompt_tokens | response_tokens)


class TokenOverlapEvaluator:
    """Adapt the pure scoring function to the engine's evaluator interface."""

    name = "token_overlap_jaccard"
    version = "1.0.0"

    def score(self, prompt: str, response: str) -> float:
        return token_overlap_score(prompt, response)

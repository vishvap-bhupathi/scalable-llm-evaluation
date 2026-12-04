"""Vocabulary explanations reuse the evaluator's canonical Python tokenizer."""

from pydantic import BaseModel

from llm_eval.evaluation.relevance import TOKEN_PATTERN, tokenize


class TextSegment(BaseModel):
    text: str
    shared: bool = False


class VocabularyReport(BaseModel):
    prompt_tokens: list[str]
    response_tokens: list[str]
    shared_tokens: list[str]
    union_tokens: list[str]
    shared_count: int
    total_unique_count: int
    prompt_segments: list[TextSegment]
    response_segments: list[TextSegment]


def segments(text: str, shared: set[str]) -> list[TextSegment]:
    # Map case-folded characters back to original Python character offsets.
    # JS receives text segments rather than trying to duplicate Unicode casefold
    # or confusing Python codepoint offsets with UTF-16 browser offsets.
    offsets = [index for index, char in enumerate(text) for _ in char.casefold()]
    result: list[TextSegment] = []
    cursor = 0
    for match in TOKEN_PATTERN.finditer(text.casefold()):
        start, end = offsets[match.start()], offsets[match.end() - 1] + 1
        if start > cursor:
            result.append(TextSegment(text=text[cursor:start]))
        if start >= cursor:
            result.append(TextSegment(text=text[start:end], shared=match[0] in shared))
            cursor = end
    if cursor < len(text):
        result.append(TextSegment(text=text[cursor:]))
    return result


def explain_vocabulary(prompt: str, response: str) -> VocabularyReport:
    prompt_tokens, response_tokens = tokenize(prompt), tokenize(response)
    shared, union = prompt_tokens & response_tokens, prompt_tokens | response_tokens
    return VocabularyReport(
        prompt_tokens=sorted(prompt_tokens),
        response_tokens=sorted(response_tokens),
        shared_tokens=sorted(shared),
        union_tokens=sorted(union),
        shared_count=len(shared),
        total_unique_count=len(union),
        prompt_segments=segments(prompt, shared),
        response_segments=segments(response, shared),
    )

"""Public error shape; callers must supply sanitized information."""

from llm_eval.schemas.evaluation import ContractModel, EvaluationError


class ErrorResponse(ContractModel):
    """Small envelope for future HTTP errors; does not redact arbitrary text."""

    error: EvaluationError

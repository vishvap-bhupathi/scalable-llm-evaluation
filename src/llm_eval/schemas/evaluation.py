"""Provisional asynchronous evaluation contracts; no execution is implemented."""

from datetime import UTC
from enum import StrEnum
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

type InputText = Annotated[
    str, StringConstraints(strict=True, min_length=1, max_length=32_000)
]
type ContextText = Annotated[
    str, StringConstraints(strict=True, min_length=1, max_length=128_000)
]
type Score = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]
type Measurement = Annotated[float, Field(ge=0, allow_inf_nan=False)]
type TokenCount = Annotated[int, Field(ge=0, strict=True)]
type Timestamp = Annotated[
    AwareDatetime, AfterValidator(lambda value: value.astimezone(UTC))
]


class EvaluationMetric(StrEnum):
    RELEVANCE = "relevance"
    FAITHFULNESS = "faithfulness"


class JobStatus(StrEnum):
    QUEUED = "queued"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class ContractModel(BaseModel):
    """Reject misspelled or unsupported contract fields."""

    model_config = ConfigDict(extra="forbid")


class EvaluationRequest(ContractModel):
    prompt: InputText
    response: InputText
    reference_context: ContextText | None = None
    metrics: list[EvaluationMetric] = Field(min_length=1, max_length=2)

    @field_validator("prompt", "response", "reference_context")
    @classmethod
    def reject_blank_text(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("text must not be blank")
        return value

    @model_validator(mode="after")
    def validate_metrics(self) -> Self:
        if len(set(self.metrics)) != len(self.metrics):
            raise ValueError("metrics must be unique")
        if (
            EvaluationMetric.FAITHFULNESS in self.metrics
            and self.reference_context is None
        ):
            raise ValueError("faithfulness requires reference_context")
        return self


class EvaluatorSelection(StrEnum):
    JACCARD = "jaccard"
    SENTENCE_EMBEDDING = "sentence_embedding"


class EvaluationSubmissionRequest(EvaluationRequest):
    """Planned HTTP submission; selection does not enable or execute an evaluator."""

    evaluator: EvaluatorSelection = EvaluatorSelection.JACCARD

    @field_validator("metrics")
    @classmethod
    def relevance_only(cls, value: list[EvaluationMetric]) -> list[EvaluationMetric]:
        if value != [EvaluationMetric.RELEVANCE]:
            raise ValueError("only relevance is implemented for API submissions")
        return value

    def to_evaluation_request(self) -> EvaluationRequest:
        """Remove HTTP selection before passing validated input to internal services."""
        return EvaluationRequest.model_validate(self.model_dump(exclude={"evaluator"}))


class EvaluationJobResponse(ContractModel):
    """Acknowledgement reporting persisted state, including idempotent replays."""

    job_id: UUID
    status: JobStatus
    submitted_at: Timestamp


class EvaluationError(ContractModel):
    """Public error information; never include secrets or internal tracebacks."""

    code: Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,63}$")]
    message: Annotated[str, StringConstraints(min_length=1, max_length=1000)]


class EvaluationStatusResponse(ContractModel):
    job_id: UUID
    status: JobStatus
    submitted_at: Timestamp
    started_at: Timestamp | None = None
    finished_at: Timestamp | None = None
    error: EvaluationError | None = None

    @model_validator(mode="after")
    def validate_lifecycle(self) -> Self:
        if self.started_at is not None and self.started_at < self.submitted_at:
            raise ValueError("started_at must not precede submitted_at")
        if self.finished_at is not None:
            earliest = self.started_at or self.submitted_at
            if self.finished_at < earliest:
                raise ValueError("finished_at must not precede submission or start")
        if self.status == JobStatus.QUEUED:
            if self.started_at is not None or self.finished_at is not None:
                raise ValueError("queued jobs cannot have start or finish timestamps")
        elif self.status == JobStatus.PROCESSING:
            if self.started_at is None or self.finished_at is not None:
                raise ValueError("processing jobs require only a start timestamp")
        else:
            if self.finished_at is None:
                raise ValueError("terminal jobs require finished_at")
            if self.status == JobStatus.COMPLETED and self.started_at is None:
                raise ValueError("completed jobs require started_at")
        if self.error is not None and self.status != JobStatus.FAILED:
            raise ValueError("error information is only valid for failed jobs")
        return self


class TokenUsage(ContractModel):
    """Evaluator token usage; unknown components remain null."""

    input_tokens: TokenCount | None = None
    output_tokens: TokenCount | None = None


class EvaluationMetadata(ContractModel):
    """Provenance for a future evaluator; unknown values remain null."""

    evaluator_name: str | None = None
    evaluator_version: str | None = None
    model: str | None = None
    pricing_version: str | None = None


class EvaluationResultResponse(EvaluationStatusResponse):
    """Terminal outcome, including partial measurements when available."""

    status: Literal[JobStatus.COMPLETED, JobStatus.FAILED]
    relevance_score: Score | None = None
    faithfulness_score: Score | None = None
    processing_latency_ms: Measurement | None = Field(
        default=None,
        description="Evaluator processing time only; excludes queue wait.",
    )
    token_usage: TokenUsage | None = None
    estimated_cost_usd: Measurement | None = None
    metadata: EvaluationMetadata = Field(default_factory=EvaluationMetadata)

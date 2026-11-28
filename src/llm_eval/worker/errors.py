"""Parent-only safe worker errors; no raw diagnostics in their public messages."""

from sqlalchemy.exc import SQLAlchemyError


class WorkerDatabaseError(RuntimeError):
    def __init__(self, message: str, *, source: SQLAlchemyError | None = None):
        super().__init__(message)
        self.source = source


class ScoringCancelled(RuntimeError):
    """Ownership/deadline/shutdown cancellation: do not finalize or acknowledge."""


class ScoringChildError(RuntimeError):
    """Failed or invalid scoring output; existing worker failure fencing applies."""


class ScoringSupervisorError(RuntimeError):
    """Fatal supervision/cleanup failure: stop the runtime."""

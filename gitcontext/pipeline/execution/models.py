"""Execution records. All records are immutable; changes produce new instances.

Responsibilities are kept separate:

``StageExecution``  the aggregate / current state of one stage within a pipeline
                    execution. One record per stage per execution. Each time the
                    stage starts running it receives a fresh ``current_attempt_id``
                    and ``attempt_count`` is incremented.
``StageAttempt``    one individual attempt to execute that stage, with its own
                    identity (``attempt_id``) and lifecycle. A stage may have many
                    attempts. Attempt IDs tie artifacts and events to one specific
                    run, which crash recovery relies on.

``StageAttempt`` is only a model in Phase 1. Nothing creates or persists attempt
records yet; Phase 2 will persist each attempt as an independent database record.
Until then ``StageExecution.attempt_count`` / ``current_attempt_id`` are the only
trace of attempts.

``last_error`` on the aggregate records always holds the most recent failure. It is
never cleared by a later success.
"""

from __future__ import annotations

import traceback
from dataclasses import dataclass, field
from datetime import datetime

from gitcontext.pipeline.core.definitions import PipelineType
from gitcontext.pipeline.state.states import PipelineState, StageState


@dataclass(frozen=True)
class ErrorInfo:
    """Structured error information recorded with failures."""

    error_type: str
    message: str
    retryable: bool
    details: str | None = None  # e.g. formatted traceback

    @classmethod
    def from_exception(cls, exc: BaseException, *, retryable: bool) -> ErrorInfo:
        module = type(exc).__module__
        name = type(exc).__qualname__
        error_type = name if module == "builtins" else f"{module}.{name}"
        details = "".join(traceback.format_exception(exc))
        return cls(error_type=error_type, message=str(exc), retryable=retryable, details=details)


@dataclass(frozen=True)
class PipelineExecution:
    execution_id: str
    pipeline_id: str
    pipeline_type: PipelineType
    state: PipelineState
    created_at: datetime
    updated_at: datetime
    repository_id: str | None = None
    idempotency_key: str | None = None
    current_stage: str | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    retry_count: int = 0
    last_error: ErrorInfo | None = None
    status_reason: str | None = None

    def __post_init__(self) -> None:
        if not self.execution_id or not self.pipeline_id:
            raise ValueError("execution_id and pipeline_id are required")
        if self.retry_count < 0:
            raise ValueError("retry_count must be >= 0")


@dataclass(frozen=True)
class StageExecution:
    stage_execution_id: str
    execution_id: str
    stage_name: str
    state: StageState
    created_at: datetime
    updated_at: datetime
    attempt_count: int = 0
    current_attempt_id: str | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    last_error: ErrorInfo | None = None
    status_reason: str | None = None
    input_artifact_ids: tuple[str, ...] = ()
    output_artifact_ids: tuple[str, ...] = field(default=())

    def __post_init__(self) -> None:
        if not self.stage_execution_id or not self.execution_id or not self.stage_name:
            raise ValueError("stage_execution_id, execution_id and stage_name are required")
        if self.attempt_count < 0:
            raise ValueError("attempt_count must be >= 0")
        object.__setattr__(self, "input_artifact_ids", tuple(self.input_artifact_ids))
        object.__setattr__(self, "output_artifact_ids", tuple(self.output_artifact_ids))


@dataclass(frozen=True)
class StageAttempt:
    """One individual attempt to execute a stage (its own identity and lifecycle).

    ``status`` is the attempt's own lifecycle state. Timestamps should both be
    timezone-aware or both naive; ``completed_at`` may not precede ``started_at``.
    """

    attempt_id: str
    stage_execution_id: str
    execution_id: str
    attempt_number: int
    status: StageState
    started_at: datetime
    completed_at: datetime | None = None
    error: ErrorInfo | None = None
    input_artifact_ids: tuple[str, ...] = ()
    output_artifact_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for name in ("attempt_id", "stage_execution_id", "execution_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} is required")
        if (
            isinstance(self.attempt_number, bool)
            or not isinstance(self.attempt_number, int)
            or self.attempt_number < 1
        ):
            raise ValueError("attempt_number must be a positive integer")
        if not isinstance(self.status, StageState):
            raise ValueError(f"status must be a StageState, got {self.status!r}")
        if self.completed_at is not None:
            try:
                precedes = self.completed_at < self.started_at
            except TypeError:
                raise ValueError(
                    "started_at and completed_at must both be timezone-aware or both naive"
                ) from None
            if precedes:
                raise ValueError("completed_at cannot precede started_at")
        object.__setattr__(self, "input_artifact_ids", tuple(self.input_artifact_ids))
        object.__setattr__(self, "output_artifact_ids", tuple(self.output_artifact_ids))

"""Persistence repository interface (independent of SQLite).

Conventions shared by every implementation:

Missing records
    ``get_*`` and ``update_*`` raise ``RecordNotFoundError`` when the target does not
    exist. ``find_*`` returns ``None``. ``list_*`` returns an empty list, including
    when the parent record does not exist.

Duplicates
    Creating a record whose identity already exists raises ``DuplicateRecordError``.
    A second pipeline execution with an already used ``(pipeline_id, idempotency_key)``
    raises ``IdempotencyConflictError`` from ``create_pipeline_execution``, while
    ``get_or_create_pipeline_execution`` returns the existing execution instead.

Updates
    ``update_*`` writes only the fields that may change after creation. Changing an
    immutable field (identity, parent, creation time) raises ``ImmutableFieldError``.
    Updates are last-write-wins; there is no optimistic locking yet.

Transitions
    The repository persists the records it is given. It does not validate state
    transitions; that is the StateManager's job and happens before persisting.

Companion writes
    Methods taking ``stage=`` / ``event=`` write those records in the same atomic
    transaction as the primary write. If any part fails nothing is persisted.
    ``transaction()`` composes arbitrary operations atomically.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from contextlib import AbstractContextManager

from gitcontext.pipeline.artifacts.models import ArtifactMetadata
from gitcontext.pipeline.core.definitions import PipelineDefinition
from gitcontext.pipeline.execution.models import (
    PipelineExecution,
    StageAttempt,
    StageExecution,
)
from gitcontext.pipeline.observability.models import ExecutionEvent
from gitcontext.pipeline.state.states import PipelineState


class PipelineRepository(ABC):
    # ------------------------------------------------------------ transactions
    @abstractmethod
    def transaction(self) -> AbstractContextManager[None]:
        """Atomic scope: commit on success, roll back everything on any exception.
        Scopes nest; an inner failure that is caught leaves the outer scope usable."""

    # ------------------------------------------------------ pipeline executions
    @abstractmethod
    def create_pipeline_execution(
        self, execution: PipelineExecution, *, definition: PipelineDefinition | None = None
    ) -> None:
        """Insert an execution, optionally with a snapshot of its definition.

        Raises IdempotencyConflictError if (pipeline_id, idempotency_key) is taken,
        DuplicateRecordError if the execution_id exists."""

    @abstractmethod
    def get_or_create_pipeline_execution(
        self, execution: PipelineExecution, *, definition: PipelineDefinition | None = None
    ) -> tuple[PipelineExecution, bool]:
        """Return ``(execution, created)``. If the idempotency key is already used, the
        stored execution is returned with ``created=False`` and the argument is
        discarded (not compared and not stored)."""

    @abstractmethod
    def get_pipeline_execution(self, execution_id: str) -> PipelineExecution: ...

    @abstractmethod
    def find_pipeline_execution_by_idempotency_key(
        self, pipeline_id: str, idempotency_key: str
    ) -> PipelineExecution | None: ...

    @abstractmethod
    def list_pipeline_executions(
        self, *, pipeline_id: str | None = None, state: PipelineState | None = None
    ) -> list[PipelineExecution]:
        """Ordered by creation time, then insertion order."""

    @abstractmethod
    def get_definition_snapshot(self, execution_id: str) -> PipelineDefinition | None:
        """The definition stored at creation, or None if none was stored."""

    @abstractmethod
    def update_pipeline_execution(
        self, execution: PipelineExecution, *, event: ExecutionEvent | None = None
    ) -> None: ...

    # --------------------------------------------------------- stage executions
    @abstractmethod
    def create_stage_execution(self, stage: StageExecution) -> None: ...

    @abstractmethod
    def create_stage_executions(self, stages: Sequence[StageExecution]) -> None:
        """Insert several stages atomically (all or none)."""

    @abstractmethod
    def get_stage_execution(self, stage_execution_id: str) -> StageExecution: ...

    @abstractmethod
    def list_stage_executions(self, execution_id: str) -> list[StageExecution]:
        """In creation order, which is the definition's stage order."""

    @abstractmethod
    def update_stage_execution(
        self, stage: StageExecution, *, event: ExecutionEvent | None = None
    ) -> None:
        """Update the stage and, if given, record ``event`` atomically. The event must
        reference this stage."""

    # ------------------------------------------------------------ stage attempts
    @abstractmethod
    def create_stage_attempt(
        self,
        attempt: StageAttempt,
        *,
        stage: StageExecution | None = None,
        event: ExecutionEvent | None = None,
    ) -> None:
        """Insert an attempt and, if given, update its stage aggregate and record an
        event in the same transaction. The attempt is written first, so ``stage`` may
        point ``current_attempt_id`` at it."""

    @abstractmethod
    def get_stage_attempt(self, attempt_id: str) -> StageAttempt: ...

    @abstractmethod
    def list_stage_attempts(self, stage_execution_id: str) -> list[StageAttempt]:
        """Ordered by attempt number."""

    @abstractmethod
    def update_stage_attempt(
        self,
        attempt: StageAttempt,
        *,
        stage: StageExecution | None = None,
        event: ExecutionEvent | None = None,
    ) -> None:
        """Update status, completion time, error and outputs of an attempt."""

    # ---------------------------------------------------------------- artifacts
    @abstractmethod
    def save_artifact_metadata(self, artifact: ArtifactMetadata) -> None:
        """Insert artifact metadata (never the bytes). The execution, producing stage
        and producing attempt must exist and agree with each other."""

    @abstractmethod
    def get_artifact_metadata(self, artifact_id: str) -> ArtifactMetadata: ...

    @abstractmethod
    def list_artifacts(
        self,
        execution_id: str,
        *,
        producing_stage: str | None = None,
        artifact_type: str | None = None,
    ) -> list[ArtifactMetadata]: ...

    # ------------------------------------------------------------------- events
    @abstractmethod
    def record_event(self, event: ExecutionEvent) -> None: ...

    @abstractmethod
    def list_events(
        self,
        execution_id: str,
        *,
        stage_execution_id: str | None = None,
        attempt_id: str | None = None,
    ) -> list[ExecutionEvent]:
        """Chronological: by ``occurred_at``, ties broken by insertion order."""

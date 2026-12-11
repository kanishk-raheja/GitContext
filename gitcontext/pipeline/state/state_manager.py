"""StateManager: the only place state transitions are validated and applied.

Methods are pure with respect to storage: they take a record and return a new
record (or raise). Persistence and transactions are handled by callers (Step 2+).
Clock and ID generation are injectable for deterministic tests.

Guards (beyond the transition table):
    * -> FAILED    requires ``error`` (failure information is never discarded)
    * -> PAUSED    requires a non-empty ``reason``
    * -> RETRYING  requires a *retryable* error, validated against one source only:
                     RUNNING -> RETRYING   the supplied ``error`` (the failure that
                                           triggered the retry)
                     FAILED  -> RETRYING   the *recorded* ``last_error`` exclusively.
                                           A caller cannot supply a replacement error
                                           to bypass validation; supplying one is
                                           rejected rather than silently ignored.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import datetime, timezone
from enum import Enum

from gitcontext.pipeline.core.definitions import PipelineDefinition
from gitcontext.pipeline.core.errors import InvalidStateTransition, MissingTransitionContext
from gitcontext.pipeline.execution.models import ErrorInfo, PipelineExecution, StageExecution
from gitcontext.pipeline.state.states import PipelineState, StageState
from gitcontext.pipeline.state.transitions import (
    PIPELINE_TRANSITIONS,
    STAGE_TRANSITIONS,
    TERMINAL_PIPELINE_STATES,
    TERMINAL_STAGE_STATES,
)

Clock = Callable[[], datetime]
IdFactory = Callable[[], str]


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _new_id() -> str:
    return uuid.uuid4().hex


class StateManager:
    def __init__(self, clock: Clock = _utcnow, id_factory: IdFactory = _new_id) -> None:
        self._clock = clock
        self._new_id = id_factory

    # ------------------------------------------------------------------ creation
    def new_pipeline_execution(
        self,
        definition: PipelineDefinition,
        *,
        repository_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> PipelineExecution:
        now = self._clock()
        return PipelineExecution(
            execution_id=self._new_id(),
            pipeline_id=definition.pipeline_id,
            pipeline_type=definition.pipeline_type,
            state=PipelineState.PENDING,
            created_at=now,
            updated_at=now,
            repository_id=repository_id,
            idempotency_key=idempotency_key,
        )

    def new_stage_executions(
        self, definition: PipelineDefinition, execution_id: str
    ) -> tuple[StageExecution, ...]:
        now = self._clock()
        return tuple(
            StageExecution(
                stage_execution_id=self._new_id(),
                execution_id=execution_id,
                stage_name=stage.name,
                state=StageState.PENDING,
                created_at=now,
                updated_at=now,
            )
            for stage in definition.stages
        )

    # ------------------------------------------------------------------- queries
    @staticmethod
    def allowed_pipeline_targets(state: PipelineState) -> frozenset[PipelineState]:
        return PIPELINE_TRANSITIONS[state]

    @staticmethod
    def allowed_stage_targets(state: StageState) -> frozenset[StageState]:
        return STAGE_TRANSITIONS[state]

    @staticmethod
    def is_pipeline_terminal(state: PipelineState) -> bool:
        return state in TERMINAL_PIPELINE_STATES

    @staticmethod
    def is_stage_terminal(state: StageState) -> bool:
        return state in TERMINAL_STAGE_STATES

    def can_transition_pipeline(
        self,
        execution: PipelineExecution,
        target: PipelineState,
        *,
        error: ErrorInfo | None = None,
        reason: str | None = None,
    ) -> bool:
        try:
            self._check(
                "pipeline", execution.state, target, PIPELINE_TRANSITIONS,
                execution.last_error, error, reason,
            )
        except (InvalidStateTransition, MissingTransitionContext):
            return False
        return True

    def can_transition_stage(
        self,
        stage: StageExecution,
        target: StageState,
        *,
        error: ErrorInfo | None = None,
        reason: str | None = None,
    ) -> bool:
        try:
            self._check(
                "stage", stage.state, target, STAGE_TRANSITIONS,
                stage.last_error, error, reason,
            )
        except (InvalidStateTransition, MissingTransitionContext):
            return False
        return True

    # --------------------------------------------------------------- transitions
    def transition_pipeline(
        self,
        execution: PipelineExecution,
        target: PipelineState,
        *,
        error: ErrorInfo | None = None,
        reason: str | None = None,
    ) -> PipelineExecution:
        """Validate and apply a pipeline-level transition, returning a new record."""
        self._check(
            "pipeline", execution.state, target, PIPELINE_TRANSITIONS,
            execution.last_error, error, reason,
        )
        now = self._clock()
        changes: dict = {"state": target, "updated_at": now, "status_reason": reason}
        if target is PipelineState.RUNNING and execution.started_at is None:
            changes["started_at"] = now
        if target in TERMINAL_PIPELINE_STATES:
            changes["completed_at"] = now
        elif execution.state is PipelineState.FAILED:
            changes["completed_at"] = None  # FAILED -> RETRYING reopens the execution
        if error is not None:
            changes["last_error"] = error
        if target is PipelineState.RETRYING:
            changes["retry_count"] = execution.retry_count + 1
        return replace(execution, **changes)

    def transition_stage(
        self,
        stage: StageExecution,
        target: StageState,
        *,
        error: ErrorInfo | None = None,
        reason: str | None = None,
    ) -> StageExecution:
        """Validate and apply a stage-level transition, returning a new record.

        Entering RUNNING always starts a new attempt: ``attempt_count`` is
        incremented and a fresh ``current_attempt_id`` is assigned.
        """
        self._check(
            "stage", stage.state, target, STAGE_TRANSITIONS,
            stage.last_error, error, reason,
        )
        now = self._clock()
        changes: dict = {"state": target, "updated_at": now, "status_reason": reason}
        if target is StageState.RUNNING:
            changes["attempt_count"] = stage.attempt_count + 1
            changes["current_attempt_id"] = self._new_id()
            if stage.started_at is None:
                changes["started_at"] = now
        if target in TERMINAL_STAGE_STATES:
            changes["completed_at"] = now
        elif stage.state is StageState.FAILED:
            changes["completed_at"] = None
        if error is not None:
            changes["last_error"] = error
        return replace(stage, **changes)

    # ------------------------------------------------------------------- guards
    @staticmethod
    def _check(
        entity: str,
        current: Enum,
        target: Enum,
        table: Mapping,
        last_error: ErrorInfo | None,
        error: ErrorInfo | None,
        reason: str | None,
    ) -> None:
        if target not in table[current]:
            raise InvalidStateTransition(entity, current, target)

        name = target.value
        if name == "FAILED" and error is None:
            raise MissingTransitionContext(
                f"{entity}: transition to FAILED requires error information"
            )
        if name == "PAUSED" and not (reason and reason.strip()):
            raise MissingTransitionContext(
                f"{entity}: transition to PAUSED requires a reason"
            )
        if name == "RETRYING":
            if current.value == "FAILED":
                # Validate against the recorded error only. Never trust a
                # caller-supplied error here: it could mask a non-retryable failure.
                if error is not None:
                    raise InvalidStateTransition(
                        entity, current, target,
                        reason="a replacement error cannot be supplied; retry is "
                        "validated against the recorded error",
                    )
                if last_error is None:
                    raise MissingTransitionContext(
                        f"{entity}: FAILED -> RETRYING requires a recorded error"
                    )
                effective = last_error
            else:
                if error is None:
                    raise MissingTransitionContext(
                        f"{entity}: transition to RETRYING requires error information"
                    )
                effective = error
            if not effective.retryable:
                raise InvalidStateTransition(
                    entity, current, target, reason="error is not retryable"
                )

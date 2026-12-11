"""Custom exceptions for the Pipeline Core."""

from __future__ import annotations

from enum import Enum


class PipelineError(Exception):
    """Base class for all Pipeline Core errors."""


class InvalidDefinitionError(PipelineError):
    """A pipeline or stage definition violates a structural rule."""


class InvalidStateTransition(PipelineError):
    """A requested state transition is not allowed.

    Raised both for transitions missing from the transition table and for
    transitions whose guard failed (for example retrying a non-retryable error).
    """

    def __init__(
        self,
        entity: str,
        current: Enum,
        target: Enum,
        reason: str | None = None,
    ) -> None:
        self.entity = entity
        self.current = current
        self.target = target
        self.reason = reason
        message = f"Invalid {entity} state transition: {current.value} -> {target.value}"
        if reason:
            message += f" ({reason})"
        super().__init__(message)


class MissingTransitionContext(PipelineError):
    """A transition is structurally allowed but lacks required information.

    FAILED requires error information and PAUSED requires a reason, so failure
    and intervention details are never silently discarded.
    """

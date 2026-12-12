"""Execution event record.

An event is an immutable, append-only fact about an execution (for example a state
change). ``data`` holds structured, JSON-compatible details such as duration, retry
count or error information; richer event conventions are added with the
observability work. Events are persisted by the persistence layer (Phase 2).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from gitcontext.pipeline.state.states import PipelineState, StageState

_STATE_VALUES = frozenset({s.value for s in PipelineState} | {s.value for s in StageState})


@dataclass(frozen=True)
class ExecutionEvent:
    event_id: str
    execution_id: str
    event_type: str
    occurred_at: datetime
    stage_execution_id: str | None = None
    attempt_id: str | None = None
    previous_state: str | None = None  # state value (pipeline or stage level)
    new_state: str | None = None
    data: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in ("event_id", "execution_id", "event_type"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} is required")
        if self.attempt_id is not None and self.stage_execution_id is None:
            raise ValueError("attempt_id requires stage_execution_id")
        for name in ("stage_execution_id", "attempt_id"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ValueError(f"{name} must be a non-empty string when provided")
        for name in ("previous_state", "new_state"):
            value = getattr(self, name)
            if value is not None and value not in _STATE_VALUES:
                raise ValueError(f"{name} must be a known state value, got {value!r}")

"""Central transition tables. This is the single source of truth.

Notes:
    * COMPLETED and CANCELLED have no outgoing transitions.
    * FAILED may only move to RETRYING, and only if the recorded error is
      retryable (guard enforced by StateManager).
    * RUNNING -> RETRYING requires a retryable error (guard in StateManager).
    * Resuming from PAUSED goes through RUNNING.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from gitcontext.pipeline.state.states import PipelineState, StageState


def _freeze(table: dict) -> Mapping:
    return MappingProxyType({state: frozenset(targets) for state, targets in table.items()})


PIPELINE_TRANSITIONS: Mapping[PipelineState, frozenset[PipelineState]] = _freeze(
    {
        PipelineState.PENDING: {PipelineState.RUNNING, PipelineState.CANCELLED},
        PipelineState.RUNNING: {
            PipelineState.COMPLETED,
            PipelineState.FAILED,
            PipelineState.RETRYING,
            PipelineState.PAUSED,
            PipelineState.CANCELLED,
        },
        PipelineState.RETRYING: {
            PipelineState.RUNNING,
            PipelineState.FAILED,
            PipelineState.PAUSED,
            PipelineState.CANCELLED,
        },
        PipelineState.PAUSED: {PipelineState.RUNNING, PipelineState.CANCELLED},
        PipelineState.FAILED: {PipelineState.RETRYING},
        PipelineState.COMPLETED: set(),
        PipelineState.CANCELLED: set(),
    }
)

STAGE_TRANSITIONS: Mapping[StageState, frozenset[StageState]] = _freeze(
    {
        StageState.PENDING: {StageState.RUNNING, StageState.CANCELLED},
        StageState.RUNNING: {
            StageState.COMPLETED,
            StageState.FAILED,
            StageState.RETRYING,
            StageState.PAUSED,
            StageState.CANCELLED,
        },
        StageState.RETRYING: {
            StageState.RUNNING,
            StageState.FAILED,
            StageState.PAUSED,
            StageState.CANCELLED,
        },
        StageState.PAUSED: {StageState.RUNNING, StageState.CANCELLED},
        StageState.FAILED: {StageState.RETRYING},
        StageState.COMPLETED: set(),
        StageState.CANCELLED: set(),
    }
)

# Execution has stopped making progress without outside intervention.
# FAILED is terminal but may be reopened via FAILED -> RETRYING if retryable.
TERMINAL_PIPELINE_STATES = frozenset(
    {PipelineState.COMPLETED, PipelineState.FAILED, PipelineState.CANCELLED}
)
TERMINAL_STAGE_STATES = frozenset(
    {StageState.COMPLETED, StageState.FAILED, StageState.CANCELLED}
)

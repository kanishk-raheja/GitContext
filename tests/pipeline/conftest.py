"""Shared fixtures: deterministic clock/ids, sample definition, error helpers."""

from __future__ import annotations

import itertools
from datetime import datetime, timedelta, timezone

import pytest

from gitcontext.pipeline.core.definitions import PipelineDefinition, PipelineType, StageDefinition
from gitcontext.pipeline.execution.models import ErrorInfo
from gitcontext.pipeline.state.state_manager import StateManager


class FakeClock:
    """Each call advances one second so timestamps are ordered and predictable."""

    def __init__(self) -> None:
        self._now = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        self._now += timedelta(seconds=1)
        return self._now


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def manager(clock: FakeClock) -> StateManager:
    counter = itertools.count(1)
    return StateManager(clock=clock, id_factory=lambda: f"id-{next(counter):04d}")


@pytest.fixture
def definition() -> PipelineDefinition:
    return PipelineDefinition(
        pipeline_id="demo",
        pipeline_type=PipelineType.INBOUND,
        stages=(
            StageDefinition("first"),
            StageDefinition("second"),
            StageDefinition("third", idempotent=False),
        ),
    )


@pytest.fixture
def retryable_error() -> ErrorInfo:
    return ErrorInfo("TimeoutError", "timed out", retryable=True)


@pytest.fixture
def fatal_error() -> ErrorInfo:
    return ErrorInfo("ValueError", "bad input", retryable=False)

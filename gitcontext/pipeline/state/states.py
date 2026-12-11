"""Pipeline-level and stage-level state enums.

The two enums are deliberately separate types even though they currently share
member names, so the levels can diverge and cannot be mixed up accidentally.
Values are plain strings for stable persistence.

FAILED and PAUSED are distinct:
    FAILED  the work failed (retryable or not); error information is recorded.
    PAUSED  intentional interruption, or an uncertain outcome that needs
            intervention (for example an interrupted non-idempotent stage).
"""

from __future__ import annotations

from enum import Enum


class PipelineState(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    CANCELLED = "CANCELLED"
    PAUSED = "PAUSED"


class StageState(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    CANCELLED = "CANCELLED"
    PAUSED = "PAUSED"
